import { spawn } from "node:child_process";
import { createHash, randomBytes } from "node:crypto";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { createInterface } from "node:readline";
import { once } from "node:events";

export type Side = "A" | "B";
const sides = ["A", "B"] as const;
const model = "gpt-5.4";
const secret = () => randomBytes(24).toString("hex");
const hash = (body: string) => createHash("sha256").update(body).digest("hex");

interface Account {
  side: Side;
  serviceId: string;
  subject: string;
  access: string;
  refresh: string;
  generation: number;
  fault:
    | "healthy"
    | "fail"
    | "unauthorized"
    | "revoked"
    | "mismatch"
    | "timeout";
}

function account(side: Side): Account {
  return {
    side,
    serviceId: "service_w3_" + side.toLowerCase(),
    subject: "subject-" + secret(),
    access: secret(),
    refresh: secret(),
    generation: 1,
    fault: "healthy",
  };
}

interface Attempt {
  side: Side;
  kind: "http" | "ws";
  authorized: boolean;
  clean: boolean;
  identity: boolean;
  overlay: boolean;
}
interface RequestView {
  url: string;
  headers: Headers;
}
interface Ready {
  control: string;
  gateway: string;
}
interface WireToken {
  token: {
    id: string;
    hint: string;
    service_ids: string[];
    service_scope: string;
  };
  access_token: string;
}

export interface Observation {
  side: Side;
  serviceId: string;
  kind: "refresh" | "http" | "ws";
  generation: number;
  digest: string;
  accepted: boolean;
  bearerSide?: Side;
  subjectSide?: Side;
  identity: boolean;
  clean: boolean;
  overlay: boolean;
  model?: string;
  preservesPrompt?: boolean;
  redacted?: boolean;
  previousResponseIdPresent: boolean;
  requestId?: string;
  metadataAbsent?: boolean;
}

function identity(headers: Headers, auth: boolean) {
  const version = headers.get("version");
  const ua = headers.get("user-agent") ?? "";
  return (
    headers.get("originator") === "codex-tui" &&
    /^codex-tui\/\d+\.\d+\.\d+/.test(ua) &&
    (auth
      ? version === null
      : !!version &&
        ua.startsWith("codex-tui/" + version) &&
        headers.get("oai-product-sku") === "codex")
  );
}

function clean(view: RequestView) {
  return (
    !/astrlink/i.test(view.url) &&
    Array.from(view.headers).every(
      ([k, v]) =>
        !/^x-astrlink-|^x-stainless-|^via$|^x-powered-by$/i.test(k) &&
        !/astrlink/i.test(v),
    )
  );
}

// The two inference listeners are independent. A success requires the exact
// current synthetic bearer *and* subject for this listener. Log only projections
// that contain neither raw input nor header values.
function provider(
  a: Account,
  users: Record<Side, Account>,
  observations: Observation[],
  probe: string,
  marker: string,
  attempts: Attempt[],
) {
  function receive(view: RequestView, raw: string, kind: "http" | "ws") {
    const body = JSON.parse(raw) as {
      input?: unknown;
      model?: string;
      metadata?: unknown;
      previous_response_id?: string;
    };
    const accepted =
      view.headers.get("authorization") === "Bearer " + a.access &&
      view.headers.get("chatgpt-account-id") === a.subject &&
      a.fault !== "fail" &&
      a.fault !== "unauthorized";
    const input = JSON.stringify(body.input) ?? "";
    const requestId = view.headers.get("x-request-id");
    const rest = { ...body, input: undefined };
    observations.push({
      side: a.side,
      serviceId: a.serviceId,
      kind,
      generation: a.generation,
      digest: hash(raw),
      bearerSide: sides.find(
        (side) =>
          view.headers.get("authorization") === "Bearer " + users[side].access,
      ),
      subjectSide: sides.find(
        (side) =>
          view.headers.get("chatgpt-account-id") === users[side].subject,
      ),
      accepted,
      identity: identity(view.headers, false),
      clean: clean(view) && !/astrlink/i.test(JSON.stringify(rest)),
      overlay: view.headers.get("x-probe-overlay") === "control",
      model: body.model,
      preservesPrompt: input.includes(marker),
      redacted:
        !raw.includes(probe) &&
        /sensitive=<SECRET_[a-f0-9]{16}> end/.test(input),
      previousResponseIdPresent: body.previous_response_id !== undefined,
      metadataAbsent: body.metadata === undefined,
      requestId: requestId === null ? undefined : hash(requestId),
    });
    return {
      accepted,
      response: {
        id: "resp_" + secret(),
        object: "response",
        status: "completed",
        model,
        output: [
          {
            type: "message",
            id: "msg_" + secret(),
            role: "assistant",
            status: "completed",
            content: [
              {
                type: "output_text",
                text: "accepted " + a.side,
                annotations: [],
              },
            ],
          },
        ],
      },
    };
  }
  return Bun.serve<RequestView>({
    hostname: "127.0.0.1",
    port: 0,
    async fetch(req, server) {
      const view = { url: req.url, headers: new Headers(req.headers) };
      // Count even a rejected handshake or malformed request before
      // upgrade, the first frame and body parsing.
      const ws = req.headers.get("upgrade")?.toLowerCase() === "websocket";
      attempts.push({
        side: a.side,
        kind: ws ? "ws" : "http",
        authorized:
          view.headers.get("authorization") === "Bearer " + a.access &&
          view.headers.get("chatgpt-account-id") === a.subject,
        identity: identity(view.headers, false),
        clean: clean(view),
        overlay: view.headers.get("x-probe-overlay") === "control",
      });
      if (ws) {
        if (a.fault === "fail") return new Response(null, { status: 503 });
        if (server.upgrade(req, { data: view })) return;
        return new Response(null, { status: 400 });
      }
      const { accepted, response } = receive(view, await req.text(), "http");
      if (!accepted)
        return Response.json(
          { error: { message: "controlled upstream rejection" } },
          { status: a.fault === "unauthorized" ? 401 : 503 },
        );
      const event = JSON.stringify({ type: "response.completed", response });
      return new Response(
        "event: response.completed\ndata: " + event + "\n\n",
        { headers: { "Content-Type": "text/event-stream" } },
      );
    },
    websocket: {
      message(socket, data) {
        const { accepted, response } = receive(
          socket.data,
          data.toString(),
          "ws",
        );
        socket.send(
          JSON.stringify(
            accepted
              ? { type: "response.completed", response }
              : { type: "error", error: { message: "controlled rejection" } },
          ),
        );
      },
    },
    error() {
      return new Response(null, { status: 500 });
    },
  });
}

function issuer(
  users: Record<Side, Account>,
  observations: Observation[],
  sensitive: Set<string>,
) {
  return Bun.serve({
    hostname: "127.0.0.1",
    port: 0,
    async fetch(req) {
      const form = new URLSearchParams(await req.text());
      const a = Object.values(users).find(
        (u) => form.get("refresh_token") === u.refresh,
      );
      if (
        !a ||
        req.method !== "POST" ||
        new URL(req.url).pathname !== "/oauth/token" ||
        form.get("grant_type") !== "refresh_token" ||
        form.get("client_id") !== "test-client"
      )
        return new Response(null, { status: 400 });
      const event: Observation = {
        kind: "refresh",
        previousResponseIdPresent: false,
        side: a.side,
        serviceId: a.serviceId,
        generation: a.generation,
        digest: hash(a.refresh),
        accepted: false,
        identity: identity(req.headers, true),
        clean: clean(req),
        overlay: false,
      };
      observations.push(event);
      if (a.fault === "revoked")
        return Response.json({ error: "invalid_grant" }, { status: 400 });
      if (a.fault === "timeout") {
        if (!req.signal.aborted) await once(req.signal, "abort");
        return new Response(null, { status: 408 });
      }
      const target =
        a.fault === "mismatch" ? users[a.side === "A" ? "B" : "A"] : a;
      if (target === a) {
        target.refresh = secret();
        target.access = secret();
        target.generation++;
        sensitive.add(target.refresh);
        sensitive.add(target.access);
      }
      event.accepted = true;
      event.generation = target.generation;
      // Only a synthetic claim consumed by the test TokenClient. No real OAuth.
      const claims = Buffer.from(
        JSON.stringify({ account_id: target.subject }),
      ).toString("base64url");
      return Response.json({
        access_token: target.access,
        refresh_token: target.refresh,
        id_token: "test." + claims + ".test",
        expires_in: 3600,
        token_type: "Bearer",
      });
    },
    error() {
      return new Response(null, { status: 500 });
    },
  });
}

function environment() {
  const names = [
    "PATH",
    "SYSTEMROOT",
    "WINDIR",
    "USERPROFILE",
    "HOME",
    "LOCALAPPDATA",
    "APPDATA",
    "TEMP",
    "TMP",
    "TMPDIR",
    "GOCACHE",
    "GOPATH",
    "GOMODCACHE",
    "GOROOT",
  ];
  return {
    ...Object.fromEntries(
      names.flatMap((key) =>
        process.env[key] ? [[key, process.env[key]!]] : [],
      ),
    ),
    GOPROXY: "off",
    GOWORK: "off",
    GOMAXPROCS: "2",
    GOTOOLCHAIN: "local",
    GOENV: "off",
    GOAUTH: "off",
  };
}

// Build from this checkout once per test process. Only the immutable
// executable is shared. Each launch has a private directory and fresh state.
let compilation: Promise<{ bytes: Buffer; digest: string }> | undefined;
async function compileCore() {
  const dir = await mkdtemp(join(tmpdir(), "paseo-wave3-build-"));
  const executable = join(
    dir,
    process.platform === "win32" ? "core.exe" : "core",
  );
  try {
    const child = spawn(
      "go",
      [
        "build",
        "-mod=readonly",
        "-o",
        executable,
        "./internal/testutil/testdata/wave3core",
      ],
      {
        cwd: resolve(import.meta.dir, "../../../../core"),
        env: environment(),
        windowsHide: true,
        stdio: "ignore",
      },
    );
    const [code] = await once(child, "exit");
    if (code !== 0)
      throw new Error(
        "Build the Wave 3 Go fixture with the pinned toolchain and primed module cache",
      );
    const bytes = await readFile(executable);
    return { bytes, digest: createHash("sha256").update(bytes).digest("hex") };
  } finally {
    await rm(dir, { recursive: true, force: true, maxRetries: 3 });
  }
}
async function buildCore(dir: string) {
  const { bytes, digest } = await (compilation ??= compileCore());
  const executable = join(
    dir,
    process.platform === "win32" ? "core.exe" : "core",
  );
  await writeFile(executable, bytes, { flag: "wx", mode: 0o700 });
  if (
    createHash("sha256")
      .update(await readFile(executable))
      .digest("hex") !== digest
  )
    throw new Error("Unexpected fixture binary");
  return executable;
}

async function control<T>(
  url: string,
  token: string,
  path: string,
  method = "GET",
  body?: unknown,
): Promise<T> {
  const response = await fetch(url + "/control/v1/" + path, {
    method,
    headers: {
      Authorization: "Bearer " + token,
      "Content-Type": "application/json",
    },
    ...(body === undefined ? {} : { body: JSON.stringify(body) }),
    redirect: "error",
    signal: AbortSignal.timeout(10000),
  });
  if (!response.ok)
    throw new Error("Core control " + method + " failed: " + response.status);
  if (response.status === 204) return undefined as T;
  return (await response.json()) as T;
}

export async function startWave3Core() {
  const dir = await mkdtemp(join(tmpdir(), "paseo-wave3-"));
  const operator = secret(),
    observer = secret(),
    hint = "synthetic-" + secret() + "@example.invalid";
  const marker = "user mentions AstrLink",
    probe = "sk-" + secret();
  const users = { A: account("A"), B: account("B") };
  const log: Observation[] = [];
  const sensitive = new Set([
    operator,
    observer,
    hint,
    probe,
    ...Object.values(users).flatMap((a) => [a.subject, a.refresh, a.access]),
  ]);
  const credentials = new Map([["observer", observer]]);
  const credential = async (ref: string) => {
    const value = credentials.get(ref);
    if (!value) throw new Error("Credential unavailable");
    return value;
  };
  function assertNoLeak(bytes: string | Uint8Array) {
    const text =
      typeof bytes === "string" ? bytes : Buffer.from(bytes).toString("utf8");
    if ([...sensitive].some((key) => text.includes(key)))
      throw new Error("Synthetic credential or private identifier escaped");
  }
  const attempts: Attempt[] = [];
  const a = provider(users.A, users, log, probe, marker, attempts);
  const b = provider(users.B, users, log, probe, marker, attempts);
  const issuerServer = issuer(users, log, sensitive);
  let stop = async () => {};
  let closed = false;
  async function close() {
    if (closed) return;
    closed = true;
    try {
      await stop();
    } finally {
      await Promise.all([a.stop(true), b.stop(true), issuerServer.stop(true)]);
      await rm(dir, {
        recursive: true,
        force: true,
        maxRetries: 3,
        retryDelay: 100,
      });
    }
  }
  try {
    const executable = await buildCore(dir);
    const child = spawn(executable, [], {
      cwd: dir,
      env: {
        SYSTEMROOT: process.env.SYSTEMROOT,
        TEMP: dir,
        TMP: dir,
        TMPDIR: dir,
        HOME: dir,
        USERPROFILE: dir,
      },
      windowsHide: true,
      stdio: ["pipe", "pipe", "ignore"],
    });
    const output = createInterface({
      input: child.stdout,
      crlfDelay: Infinity,
    })[Symbol.asyncIterator]();
    const exited = once(child, "close");
    stop = async () => {
      child.stdin.end();
      const limit = setTimeout(() => child.kill(), 5000);
      try {
        const [code] = await exited;
        if (code !== 0) throw new Error("Temporary Core did not stop cleanly");
      } finally {
        clearTimeout(limit);
      }
    };
    async function command<T>(message: unknown): Promise<T> {
      child.stdin.write(JSON.stringify(message) + "\n");
      const line = await output.next();
      if (line.done) throw new Error("Temporary Core exited before response");
      const result = JSON.parse(line.value);
      if (result.failed)
        throw new Error("Temporary Core failed at " + result.failed);
      return result as T;
    }
    const ready = await command<Ready>({
      operator,
      observer,
      hint,
      issuerPort: issuerServer.port,
      accounts: sides.map((side) => ({
        id: users[side].serviceId,
        subject: users[side].subject,
        access: users[side].access,
        refresh: users[side].refresh,
        port: side === "A" ? a.port : b.port,
      })),
    });
    if (
      ![ready.control, ready.gateway].every((url) =>
        /^http:\/\/127\.0\.0\.1:\d+$/.test(url),
      )
    )
      throw new Error("Core origin is not local");
    const options = {
      controlUrl: ready.control,
      gatewayUrl: ready.gateway,
      daemonHostId: "isolated-host",
      controlHostId: "isolated-host",
      controlTokenRef: "observer",
      credential,
    };
    async function issue(side: Side, serviceIds = [users[side].serviceId]) {
      const serviceId = users[side].serviceId;
      const created = await control<WireToken>(
        ready.control,
        operator,
        "access-tokens",
        "POST",
        {
          name:
            serviceIds.length > 1 ? "Shared local services" : "Local " + side,
          service_scope: "selected",
          service_ids: serviceIds,
        },
      );
      if (
        created.token.service_scope !== "selected" ||
        [...created.token.service_ids].sort().join(",") !==
          [...serviceIds].sort().join(",")
      )
        throw new Error("Wrong token scope");
      sensitive.add(created.access_token);
      sensitive.add(created.token.hint);
      credentials.set(created.token.id, created.access_token);
      return { serviceId, model, gatewayTokenRef: created.token.id };
    }
    const accounts = { A: await issue("A"), B: await issue("B") };
    async function expire(side: Side) {
      const result = await command<{ expired: boolean }>({
        expire: users[side].serviceId,
      });
      if (!result.expired)
        throw new Error("Could not expire fixture credentials");
    }
    async function refreshFault(
      side: Side,
      fault: "revoked" | "timeout" | "mismatch",
    ) {
      users[side].fault = fault;
      await expire(side);
    }
    return {
      options,
      accounts,
      async issueShared() {
        const { gatewayTokenRef } = await issue("A", [
          users.A.serviceId,
          users.B.serviceId,
        ]);
        return gatewayTokenRef;
      },
      credential,
      assertNoLeak,
      close,
      expire,
      address: ready.gateway,
      prompt: marker + " sensitive=" + probe + " end",
      async fail(side: Side) {
        users[side].fault = "fail";
      },
      async unauthorized(side: Side) {
        users[side].fault = "unauthorized";
      },
      async waitForRotation(side: Side) {
        const result = await command<{ rotated: boolean }>({
          wait: users[side].serviceId,
        });
        if (!result.rotated)
          throw new Error("No refresh receipt for selected account");
      },
      async recover(side: Side) {
        users[side].fault = "healthy";
      },
      async revoke(side: Side) {
        await refreshFault(side, "revoked");
      },
      async timeout(side: Side) {
        await refreshFault(side, "timeout");
      },
      async mismatch(side: Side) {
        await refreshFault(side, "mismatch");
      },
      async revokeGateway(side: Side) {
        await control(
          ready.control,
          operator,
          "access-tokens/" + accounts[side].gatewayTokenRef,
          "DELETE",
        );
      },
      attempts: () => structuredClone(attempts),
      async observations() {
        return structuredClone(log);
      },
      async requestRecords() {
        // Restrict the fixture's public view to the identifiers needed for
        // matching ingress decisions. Never return a body or authorization.
        const page = await control<{
          items: Array<{
            id: string;
            status: string;
            service_id: string | null;
            local_access_token_id: string | null;
            routing_decision?: { selected?: string } | null;
          }>;
          next_cursor?: string | null;
        }>(ready.control, observer, "requests");
        if (page.next_cursor)
          throw new Error("Unexpected truncated Core request history");
        return page.items.map((row) => ({
          id: row.id,
          status: row.status,
          serviceId: row.service_id,
          localAccessTokenId: row.local_access_token_id,
          selected: row.routing_decision?.selected,
        }));
      },
      async service(side: Side) {
        const result = await control<{
          id: string;
          name: string;
          models: string[];
          subscription: {
            provider: string;
            status: string;
            provider_account_id?: string;
            last_refresh_at?: string;
          };
        }>(ready.control, observer, "services/" + accounts[side].serviceId);
        return {
          serviceId: result.id,
          model: result.models[0],
          label: result.name,
          provider: result.subscription.provider,
          status: result.subscription.status,
          bindingVerified:
            result.subscription.provider_account_id === users[side].subject,
          refreshed: !!result.subscription.last_refresh_at,
        };
      },
    };
  } catch (error) {
    await close().catch(() => undefined);
    throw error;
  }
}
export type Wave3Core = Awaited<ReturnType<typeof startWave3Core>>;
