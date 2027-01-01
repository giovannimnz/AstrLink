import type { PluginServerContext } from "@getpaseo/plugin/server";
import { randomUUID, createHash } from "node:crypto";
import { once } from "node:events";
import {
  appendFileSync,
  readFileSync,
  readdirSync,
  writeFileSync,
  existsSync,
} from "node:fs";
import { createServer, type IncomingMessage } from "node:http";
import { dirname, join } from "node:path";
import { AstrLinkConnectionResolver } from "../../server/astrlink-client.js";
import { createServerEntry } from "../../index.server.js";
import { HarnessClient } from "../../server/harness-client.js";
import { OperationJournal } from "../../server/operation-journal.js";

type Connection = { baseUrl: string; headers: Record<string, string> };
type Binding = { target: string; model: string; connection: Connection };
type Options = Omit<
  ConstructorParameters<typeof AstrLinkConnectionResolver>[0],
  "credential"
>;
type Bootstrap = {
  origin: string;
  nonce: string;
  options: Options;
  targets: Array<{
    id: string;
    account: string;
    model: string;
  }>;
};

// Test adapter, loaded only in a disposable copy of the plugin. It implements
// the small Harness wire surface needed for the real provider to dispatch into
// the isolated Go Core. Only Core receives the selected gateway headers.
export default function contribute(server: PluginServerContext) {
  const root = dirname(process.env.ASTRLINK_PASEO_CONFIG!);
  const bootstrap: Bootstrap = JSON.parse(
    readFileSync(join(root, "bootstrap.json"), "utf8"),
  );
  const audit = (stage: string, fields: Record<string, unknown> = {}) =>
    appendFileSync(
      join(root, "audit.jsonl"),
      JSON.stringify({ stage, pid: process.pid, ...fields }) + "\n",
    );
  const mark = (stage: string) => audit(stage, { at: Date.now() });
  mark("fixture-start");
  const load = async () => {
    const origin = new URL(bootstrap.origin);
    if (
      origin.protocol !== "http:" ||
      origin.hostname !== "127.0.0.1" ||
      origin.origin !== bootstrap.origin
    )
      throw new Error("Nonlocal test bootstrap");
    const response = await fetch(bootstrap.origin + "/once", {
      method: "POST",
      headers: { authorization: "Bearer " + bootstrap.nonce },
      redirect: "error",
      signal: AbortSignal.timeout(5000),
    });
    if (response.status !== 200)
      throw new Error("Synthetic credential handoff refused");
    return (await response.json()) as Record<string, string>;
  };
  let secrets: Promise<Record<string, string>> | undefined;
  const astrlink = new AstrLinkConnectionResolver({
    ...bootstrap.options,
    cacheMs: 0,
    credential: async (ref) => {
      const values = await (secrets ??= load());
      if (!Object.hasOwn(values, ref))
        throw new Error("Unknown credential reference");
      return values[ref]!;
    },
  });

  // Each resolution receives a single test-session bearer. It is unrelated
  // to the account and control-plane tokens and never leaves this process.
  const bindings = new Map<string, Binding>();
  const release = () => {
    for (const { connection, target } of bindings.values()) {
      audit("release", {
        target,
        clean: !Object.hasOwn(connection.headers, "Authorization"),
      });
    }
    bindings.clear();
  };
  const game = join(root, "runtime");
  const portFile = join(game, "port");
  const processLostAck = new Set<string>();
  const run = async (req: IncomingMessage): Promise<[number, object?]> => {
    const binding = bindings.get(req.headers.authorization ?? "");
    if (!binding) return [401];
    const { target, model, connection } = binding;
    const sessionId = "test-" + target;
    const path = "/sessions/" + sessionId;
    const checkpoint = readdirSync(game).filter((name) =>
      name.startsWith(sessionId + ".receipt."),
    ).length;
    if (req.method === "GET" && req.url === path)
      return [200, { sessionId, status: "active", checkpoint }];
    if (req.method === "GET" && req.url?.startsWith(path + "/turns/")) {
      const key = req.url.slice((path + "/turns/").length);
      if (!/^[a-f0-9-]{36}$/.test(key)) return [400];
      const lost = processLostAck.has(key);
      audit(lost ? "unavailable" : "lookup", { key, target });
      if (lost) return [503];
      const file = join(game, sessionId + ".receipt." + key);
      return existsSync(file)
        ? [200, JSON.parse(readFileSync(file, "utf8"))]
        : [404];
    }
    if (req.method !== "POST" || req.url !== path + "/turns") return [404];
    const key = req.headers["idempotency-key"];
    audit("post", { target, key });
    if (
      typeof key !== "string" ||
      !/^[a-f0-9-]{36}$/.test(key) ||
      req.headers["if-match"] !== '"' + checkpoint + '"'
    )
      return [409];
    const chunks: Buffer[] = [];
    for await (const chunk of req) chunks.push(chunk);
    const body = Buffer.concat(chunks).toString("utf8");
    const { prompt } = JSON.parse(body);
    if (typeof prompt !== "string") return [400];
    // A rejected input is private to the user and cannot become a prompt or
    // a historical instruction in a different account.
    const deniedIds = join(game, "rejected-ids.json");
    const localOnly: string[] = existsSync(deniedIds)
      ? JSON.parse(readFileSync(deniedIds, "utf8"))
      : [];
    if (
      [
        "private-denied-",
        "[System Error] Prompt not admitted",
        "ACCOUNT_UNAVAILABLE",
        "account_refusal",
        ...localOnly,
      ].some((value) => prompt.includes(value))
    ) {
      audit("rejected-input-forwarded", { target });
      return [403];
    }
    if (target === "B") audit("isolated-input", { target, key });
    const bodyDigest = createHash("sha256").update(body).digest("hex");
    // Count every attempt above, including a duplicate the guard refuses.
    writeFileSync(join(game, "claim." + key), bodyDigest, { flag: "wx" });
    const selected = bootstrap.targets.find((t) => t.id === target)!;
    // Use the exact object that the provider resolved. A stale callback
    // whose authority was already cleared cannot accidentally pass this test.
    if (
      connection.headers["X-AstrLink-Service"] !== selected.account ||
      !connection.headers.Authorization?.startsWith("Bearer ")
    )
      return [401];
    const upstream = await fetch(connection.baseUrl + "/responses", {
      method: "POST",
      headers: { ...connection.headers, "Content-Type": "application/json" },
      body: JSON.stringify({
        model,
        input: [{ role: "user", content: prompt }],
        stream: false,
      }),
      signal: AbortSignal.timeout(10000),
      redirect: "error",
    });
    audit("core", { target, key, code: upstream.status });
    if (!upstream.ok) return [502];
    const result = (await upstream.json()) as {
      output?: Array<{
        type: string;
        role: string;
        content: Array<{ text: string; type: string }>;
      }>;
    };
    const text = result.output
      ?.find((item) => item.type === "message" && item.role === "assistant")
      ?.content.find((item) => item.type === "output_text")?.text;
    if (!text) return [502];
    const turnId = randomUUID();
    const ids = { turnId, idempotencyKey: key, checkpoint: checkpoint + 1 };
    const outcome = {
      ...ids,
      bodyDigest,
      status: "completed",
      cursor: 3,
      events: [
        {
          id: 1,
          eventType: "turn_started",
          data: { turnId, deviceId: "wave3-device", idempotencyKey: key },
        },
        { id: 2, eventType: "text_delta", data: { turnId, text } },
        {
          id: 3,
          eventType: "turn_completed",
          data: { turnId, finishReason: "stop" },
        },
      ],
    };
    writeFileSync(
      join(game, sessionId + ".receipt." + key),
      JSON.stringify(outcome),
      { flag: "wx" },
    );
    if (existsSync(join(game, "lose-ack"))) {
      // The upstream already replied. Hide both ACK and lookup until this
      // process exits. A new process must recover the same key via GET.
      processLostAck.add(key);
      audit("lost-ack", { target, key, turnId });
      return [502];
    }
    return [202, { ...ids, status: "in_progress" }];
  };
  const runtime = createServer((req, res) => {
    void run(req)
      .then(([status, data]) => {
        res.writeHead(status, { "content-type": "application/json" });
        res.end(JSON.stringify(data ?? {}));
      })
      .catch(() => {
        audit("adapter-error");
        res.writeHead(500).end();
      });
  });
  const bind = async () => {
    // Keep the exact endpoint in the recovery anchor. A port collision must
    // fail the test, never redirect recovery to a new endpoint.
    const prior = existsSync(portFile)
      ? Number(readFileSync(portFile, "utf8"))
      : 0;
    runtime.listen(prior, "127.0.0.1");
    await once(runtime, "listening");
    const address = runtime.address();
    if (!address || typeof address === "string")
      throw new Error("No test listener");
    if (!prior) writeFileSync(portFile, String(address.port), { flag: "wx" });
    return "http://127.0.0.1:" + address.port;
  };
  let active: Promise<string> | undefined;
  let opening: Promise<OperationJournal> | undefined;
  const mount = createServerEntry({
    astrlink,
    harness: async (scope, connection) => {
      const target = bootstrap.targets.find((t) => t.id === scope.targetId);
      if (
        !target ||
        !connection ||
        scope.workspace !== join(root, "workspace") ||
        connection.headers["X-AstrLink-Service"] !== target.account ||
        !connection.headers.Authorization?.startsWith("Bearer ") ||
        new URL(connection.baseUrl).hostname !== "127.0.0.1" ||
        connection.baseUrl !==
          new URL(bootstrap.options.gatewayUrl).origin + "/v1"
      )
        throw new Error("Unverified test binding");
      const token = randomUUID();
      const baseUrl = await (active ??= bind());
      const store = await (opening ??= OperationJournal.open(
        join(root, "operations"),
        "recover",
      ));
      audit("bind", {
        target: target.id,
        generation: scope.generation,
        agentId: scope.agentId,
        conversationId: scope.conversationId,
      });
      bindings.set("Bearer " + token, {
        target: target.id,
        model: target.model,
        connection,
      });
      const origin = {
        ...scope,
        baseUrl,
        token,
        sessionId: "test-" + target.id,
        deviceId: "wave3-device",
      };
      return {
        store,
        client: new HarnessClient(store, origin, async (grant) => {
          const approved = JSON.parse(
            readFileSync(join(root, "grant.json"), "utf8"),
          );
          return (
            grant.agentId === approved.agentId &&
            grant.targetId === approved.target &&
            grant.clientMessageId === approved.messageId
          );
        }),
      };
    },
  });
  const unmount = mount({
    ...server,
    registerProvider(provider) {
      server.registerProvider({
        ...provider,
        async connect(request) {
          const connection = await provider.connect(request);
          const turns = new Map<string, string>();
          connection.onEvent((event) => {
            if (event.type === "session.config") {
              const account = event.config.settings?.find(
                (f) => f.id === "account",
              );
              const target = bootstrap.targets.find(
                (t) => t.account === account?.value,
              );
              audit("config", {
                target: target?.id,
                gateway: !!target && !!account?.label.includes("path=gateway"),
              });
            }
            if (
              event.type === "session.ready" ||
              event.type === "request.completed" ||
              event.type === "request.failed" ||
              (event.type === "session.turn" && event.state !== "started")
            )
              release();
            if (event.type === "session.prompt_result") {
              if (event.result.type === "turn") {
                audit("admitted", { messageId: event.clientMessageId });
                turns.set(event.result.turnId, event.clientMessageId);
              } else
                audit("terminal", {
                  messageId: event.clientMessageId,
                  state: event.result.type,
                  reason:
                    event.result.type === "failed"
                      ? event.result.error.code
                      : undefined,
                });
            } else if (
              event.type === "session.turn" &&
              event.state !== "started"
            )
              audit("terminal", {
                messageId: turns.get(event.turnId),
                state: event.state,
              });
          });
          return connection;
        },
      });
    },
  });
  mark("fixture-registered");
  return () => {
    mark("cleanup-start");
    unmount();
    runtime.once("close", () => mark("runtime-closed"));
    runtime.close();
    bindings.clear();
    void opening
      ?.then((store) => store.close())
      .then(
        () => mark("journal-closed"),
        () => mark("journal-close-failed"),
      );
    mark("cleanup-return");
  };
}
