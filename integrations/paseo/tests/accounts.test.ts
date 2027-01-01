import { expect, test } from "bun:test";
import { randomUUID } from "node:crypto";
import { mkdtemp, readFile, readdir, rm, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { tmpdir } from "node:os";
import type {
  ProviderConnection,
  ProviderEvent,
  ProviderInput,
  ProviderPersistence,
} from "@getpaseo/plugin/server/provider";
import contribute, { createCompositeProvider } from "../index.server.js";
import { AstrLinkConnectionResolver } from "../server/astrlink-client.js";
import { withWorkspaceLease } from "../server/session.js";
import { HarnessClient } from "../server/harness-client.js";
import { OperationJournal } from "../server/operation-journal.js";
import { ConversationJournal } from "../server/journal.js";

test("a crash while persisting a local refusal never replays half a pair", async () => {
  const root = await mkdtemp(join(tmpdir(), "paseo-refusal-"));
  const readers: ConversationJournal[] = [];
  try {
    const binding = {
      stateDirectory: root,
      cwd: root,
      sessionId: "refusal-test",
      agentId: "agent-refusal",
    };
    const openJournal = () => {
      const reader = new ConversationJournal(binding);
      readers.push(reader);
      return reader;
    };
    const journal = openJournal();
    await journal.create("target-a");
    const file = join(
      root,
      (await readdir(root)).find((name) => name.endsWith(".json"))!,
    );
    const before = await readFile(file);
    const id = randomUUID();
    const committed = journal.refuse(id, "local only");
    const after = await readFile(file);
    const transcript = await readFile(file + "l", "utf8");
    const half = transcript.slice(0, transcript.indexOf("\n") + 1);
    // A committed manifest cannot accept truncated data, even on recovery.
    await writeFile(file + "l", half);
    await expect(openJournal().restore(0)).rejects.toThrow();
    // Without the checkpoint rename, even a complete first row is orphaned.
    await writeFile(file, before);
    const restored = openJournal();
    expect((await restored.restore(0)).events).toEqual([]);
    expect(await readFile(file + "l", "utf8")).toBe("");
    restored.refuse(id, "local only");
    const reopened = await openJournal().restore(0);
    expect(reopened.events.map((e) => e.item)).toEqual(
      committed.map((e) => e.item),
    );
    expect(reopened.events.map((e) => e.localOnly)).toEqual([
      "account_refusal",
      "account_refusal",
    ]);
    // Removing the projection guard must invalidate the record digests.
    const broken = JSON.parse(after.toString());
    delete broken.records[0].localOnly;
    await writeFile(file + "l", transcript);
    await writeFile(file, JSON.stringify(broken));
    await expect(openJournal().restore(0)).rejects.toThrow();
  } finally {
    for (const reader of readers) reader.close();
    await rm(root, { recursive: true, force: true, maxRetries: 3 });
  }
});

const target = (suffix: string) => ({
  id: "target-" + suffix,
  runtime: "harness",
  provider: "openai_codex",
  account: "svc_" + suffix,
  model: "model-shared",
  label: "Shared account",
  gateway: {
    serviceId: "svc_" + suffix,
    gatewayTokenRef: "access_token_" + suffix,
  },
  transport: { kind: "harness" },
  contextBytes: 65536,
});
const selection = (suffix: string) => ({
  ...target(suffix).gateway,
  model: target(suffix).model,
});
const native = {
  id: "native",
  label: "Native profile",
  runtime: "native",
  provider: "antigravity",
  account: "profile-a",
  nativeProfileRef: "profile-a",
  model: "native-only",
  contextBytes: 65536,
  transport: {
    kind: "jsonl",
    command: process.execPath,
    args: [
      join(import.meta.dir, "fixtures/runtime.mjs"),
      "native",
      "capture-handoff",
    ],
  },
};

async function fixture(alsoNativeAlias = false) {
  const root = await mkdtemp(join(tmpdir(), "paseo-account-"));
  const stateDirectory = join(root, "journal");
  const config = join(root, "catalog.json");
  const previous = process.env.ASTRLINK_PASEO_CONFIG;
  const canary = randomUUID();
  const key = () => "astr_" + randomUUID().replaceAll("-", "");
  const credentials: Record<string, string> = {
    control: key(),
    access_token_a: key(),
    access_token_b: key(),
  };
  const sensitive = [canary, ...Object.values(credentials)];
  const services = ["a", "b"].map((s) => ({
    id: "svc_" + s,
    models: ["model-shared"],
    kind: "codex_subscription",
    subscription: {
      provider: "openai_codex",
      status: "connected",
      account_hint: canary,
      provider_account_id: canary + "-" + s,
    },
    enabled: true,
    name: "Shared account",
    extra: canary,
  }));
  const tokens = ["a", "b"].map((s) => ({
    id: "access_token_" + s,
    service_scope: "selected",
    service_ids: ["svc_" + s],
  }));
  const reads: string[] = [];
  let denied = false;
  let badAuth = 0;
  const server = Bun.serve({
    hostname: "127.0.0.1",
    port: 0,
    fetch(request) {
      const path = new URL(request.url).pathname;
      reads.push(path);
      if (
        request.method !== "GET" ||
        request.headers.get("authorization") !== "Bearer " + credentials.control
      ) {
        badAuth++;
        return new Response(canary, { status: 401 });
      }
      if (denied) return new Response(canary, { status: 503 });
      if (path === "/control/v1/services")
        return Response.json({ items: services, next_cursor: null });
      if (path === "/control/v1/access-tokens")
        return Response.json({ items: tokens, next_cursor: null });
      const service = services.find(
        (s) => path === "/control/v1/services/" + s.id,
      );
      return service
        ? Response.json(service)
        : new Response(canary, { status: 404 });
    },
  });
  const options = {
    controlUrl: server.url.origin,
    gatewayUrl: server.url.origin,
    daemonHostId: "fixture-host",
    controlHostId: "fixture-host",
    controlTokenRef: "control",
    credential: async (ref: string) => {
      if (!Object.hasOwn(credentials, ref)) throw new Error(canary);
      return credentials[ref]!;
    },
  };
  const resolver = new AstrLinkConnectionResolver({ ...options, cacheMs: 0 });
  const store = await OperationJournal.open(join(root, "ops"), "provision");
  const events: ProviderEvent[] = [];
  const bindings: string[] = [];
  let client: ProviderConnection | undefined;
  const provider = createCompositeProvider({
    astrlink: resolver,
    historyStore: async () => store,
    nativeProfiles: new Map([
      [
        alsoNativeAlias ? "svc_b" : native.nativeProfileRef,
        {
          runtime: native.runtime,
          provider: native.provider,
          models: [native.model],
          command: native.transport.command,
          args: native.transport.args,
        },
      ],
    ]),
    harness: async (scope, connection) => {
      const suffix = scope.targetId.startsWith("target-a") ? "a" : "b";
      const valid =
        connection?.headers.Authorization ===
          "Bearer " + credentials["access_token_" + suffix] &&
        connection.headers["X-AstrLink-Service"] === "svc_" + suffix &&
        connection.baseUrl === server.url.origin + "/v1";
      bindings.push(valid ? scope.targetId : "wrong binding");
      if (!valid) throw new Error("Invalid server-side pin");
      return {
        store,
        client: new HarnessClient(store, {
          ...scope,
          deviceId: "fixture-device",
          sessionId: scope.targetId,
          baseUrl: server.url.origin,
          token: canary,
        }),
      };
    },
  });
  const write = async (
    targets: unknown[] = [target("a"), target("b")],
    defaultTargetId = "target-a",
  ) => {
    await writeFile(
      config,
      JSON.stringify({ defaultTargetId, stateDirectory, targets }),
    );
    process.env.ASTRLINK_PASEO_CONFIG = config;
  };
  await write();
  async function request(
    input: Extract<
      ProviderInput,
      { type: "session.open" | "session.configure" }
    >,
  ) {
    if (!client) throw new Error("No connection");
    const offset = events.length;
    let settle!: () => void;
    const done = new Promise<void>((resolve) => (settle = resolve));
    const stop = client.onEvent((event) => {
      if (
        (event.type === "request.completed" ||
          event.type === "request.failed") &&
        event.requestId === input.requestId
      )
        settle();
    });
    try {
      await client.send(input);
      await done;
      return events.slice(offset);
    } finally {
      stop();
    }
  }
  async function open(
    persistence?: ProviderPersistence,
    expected: "request.completed" | "request.failed" = "request.completed",
  ) {
    await client?.close();
    client = await provider.connect({
      versions: [1],
      capabilities: [
        "session.configure",
        "session.persistence",
        "prompt.message",
      ],
    });
    client.onEvent((e) => events.push(e));
    const opened = await request({
      type: "session.open",
      sessionId: "outer",
      requestId: "open",
      ...(persistence ? { persistence } : {}),
      history: "replay",
      config: {
        cwd: root,
        env: { PASEO_AGENT_ID: "account-test" },
        mcpServers: {},
        settings: {},
        persist: true,
      },
    });
    expect(opened.at(-1)?.type).toBe(expected);
  }
  const configure = (settings: Record<string, string>) =>
    request({
      type: "session.configure",
      sessionId: "outer",
      requestId: randomUUID(),
      changes: { settings },
    });
  const account = () => {
    const setting = events.findLast(
      (e) => e.type === "session.config" && e.sessionId === "outer",
    );
    const value =
      setting?.type === "session.config" &&
      setting.config.settings.find((s) => s.id === "account");
    if (!value || value.type !== "select")
      throw new Error("Missing account selection");
    return value;
  };
  const safe = (value: unknown) =>
    expect(
      sensitive.some((secret) => JSON.stringify(value).includes(secret)),
    ).toBe(false);
  async function close() {
    try {
      await client?.close();
      await store.close();
      safe(events);
      for (const file of await readdir(root, {
        recursive: true,
        withFileTypes: true,
      })) {
        if (file.isFile())
          safe(
            (await readFile(join(file.parentPath, file.name))).toString("utf8"),
          );
      }
      expect(badAuth).toBe(0);
    } finally {
      server.stop(true);
      if (previous === undefined) delete process.env.ASTRLINK_PASEO_CONFIG;
      else process.env.ASTRLINK_PASEO_CONFIG = previous;
      await rm(root, { recursive: true, force: true, maxRetries: 3 });
    }
  }
  return {
    root,
    stateDirectory,
    services,
    async nativeTurn(id: string) {
      if (!client) throw new Error("not open");
      let turn: string | undefined;
      let finish!: (e: ProviderEvent) => void;
      const terminal = new Promise<ProviderEvent>((r) => (finish = r));
      const stop = client.onEvent((e) => {
        if (!("sessionId" in e) || e.sessionId !== "outer") return;
        if (e.type === "session.prompt_result" && e.clientMessageId === id) {
          if (e.result.type === "turn") turn = e.result.turnId;
          else finish(e);
        }
        if (
          e.type === "session.turn" &&
          e.turnId === turn &&
          e.state !== "started"
        )
          finish(e);
      });
      try {
        await client.send({
          type: "session.prompt",
          sessionId: "outer",
          prompt: {
            clientMessageId: id,
            delivery: "auto",
            input: {
              type: "message",
              content: [{ type: "text", text: "must not run" }],
            },
          },
        });
        expect(await terminal).toMatchObject({
          type: "session.turn",
          state: "completed",
        });
      } finally {
        stop();
      }
    },
    async blockedPrompt(
      id = randomUUID(),
      code = "ACCOUNT_UNAVAILABLE",
      text = "must not run",
    ) {
      if (!client) throw new Error("not open");
      let finish!: (e: ProviderEvent) => void;
      const ready = new Promise<ProviderEvent>((resolve) => (finish = resolve));
      const off = client.onEvent((e) => {
        if (
          e.type === "session.prompt_result" &&
          e.clientMessageId === id &&
          e.sessionId === "outer"
        )
          finish(e);
      });
      try {
        await client.send({
          type: "session.prompt",
          sessionId: "outer",
          prompt: {
            clientMessageId: id,
            delivery: "auto",
            input: {
              type: "message",
              content: [{ type: "text", text }],
            },
          },
        });
        expect(await ready).toMatchObject({
          result: { type: "failed", error: { code } },
        });
      } finally {
        off();
      }
    },
    tokens,
    options,
    reads,
    bindings,
    snapshot: () => {
      const last = events
        .filter((e) => e.type === "session.persistence")
        .at(-1);
      if (!last) throw new Error("No committed snapshot");
      return last.persistence;
    },
    provider,
    events,
    resolver,
    credentials,
    sensitive,
    write,
    open,
    configure,
    account,
    safe,
    close,
    deny: () => {
      denied = true;
    },
  };
}

test("different services with matching labels and models select by ID, not label", async () => {
  const f = await fixture();
  try {
    expect((await f.provider.status!({})).available).toBe(true);
    await f.open();
    const original = f.account();
    expect(original.value).toBe("svc_a");
    expect(original.label).toContain("path=gateway");
    expect(original.label).toContain("svc_a");
    expect(original.options.map((o) => o.value).sort()).toEqual([
      "svc_a",
      "svc_b",
    ]);
    expect(new Set(original.options.map((o) => o.label)).size).toBe(2);
    expect((await f.configure({ account: "svc_b" })).at(-1)?.type).toBe(
      "request.completed",
    );
    expect(f.account().value).toBe("svc_b");
    expect(f.account().label).toContain("svc_b");
    expect(f.bindings).toContain("target-b");
    expect(f.bindings).not.toContain("wrong binding");
    expect(f.reads).toContain("/control/v1/services/svc_b");
    expect(f.reads).toContain("/control/v1/access-tokens");
    const invalidChanges: Record<string, string>[] = [
      { account: "svc_a", serviceId: "svc_b" },
      { endpoint: "http://127.0.0.1:1" },
      { model: "unsupported" },
    ];
    for (const change of invalidChanges) {
      expect((await f.configure(change)).at(-1)?.type).toBe("request.failed");
      expect(f.account().value).toBe("svc_b");
    }
  } finally {
    await f.close();
  }
}, 30000);

test("fresh service, model and token scope checks fence stale catalog entries before switching", async () => {
  const f = await fixture();
  try {
    await f.open();
    const blocked = async () => {
      const rows = await f.configure({ account: "svc_b" });
      expect(rows.at(-1)?.type).toBe("request.failed");
      expect(rows.some((e) => e.type === "session.persistence")).toBe(false);
      expect(f.account().value).toBe("svc_a");
      expect(f.account().label).toContain("svc_a");
      expect(f.bindings).not.toContain("target-b");
    };
    f.services[1]!.subscription.status = "needs_reauth";
    await blocked();
    f.services[1]!.subscription.status = "connected";
    const subscription = f.services[1]!.subscription;
    Object.assign(subscription, { risk: { state: "suspended" } });
    await blocked();
    Object.assign(subscription, {
      risk: { state: "cooling", paused_until: "2099-01-01T00:00:00Z" },
    });
    await blocked();
    Reflect.deleteProperty(subscription, "risk");
    f.services[1]!.models = ["other-model"];
    await blocked();
    f.services[1]!.models = ["model-shared"];
    f.tokens[1]!.service_ids = ["svc_a"];
    await blocked();
    f.tokens.pop();
    await blocked();
    f.deny();
    await blocked();
  } finally {
    await f.close();
  }
}, 30000);

test("a revoked source without pending work may be left only by explicitly selecting B", async () => {
  const f = await fixture();
  try {
    await f.open();
    f.services[0]!.subscription.status = "needs_reauth";
    f.tokens.shift();
    await expect(f.resolver.resolve(selection("a"))).rejects.toThrow();
    expect(f.account().value).toBe("svc_a");
    expect(f.bindings).not.toContain("target-b");
    const change = await f.configure({ account: "svc_b" });
    expect(change.at(-1)?.type).toBe("request.completed");
    expect(f.account().value).toBe("svc_b");
    expect(f.account().label).toContain("path=gateway");
    expect(f.bindings).toContain("target-b");
    expect(f.bindings).not.toContain("wrong binding");
  } finally {
    await f.close();
  }
}, 30000);

test("cached discovery cannot authorize an incorrect bearer or a package", async () => {
  const f = await fixture();
  try {
    await f.resolver.discover();
    let entered = 0;
    const use = () =>
      f.resolver.withConnection(selection("a"), () => {
        entered++;
      });
    Object.assign(f.tokens[0]!, { hint: "astr_…xxxxxx" });
    await expect(use()).rejects.toThrow();
    Object.assign(f.tokens[0]!, {
      hint: "astr_…" + f.credentials.access_token_a!.slice(-6),
    });
    f.services[0]!.kind = "package";
    await expect(use()).rejects.toThrow();
    expect(entered).toBe(0);
  } finally {
    await f.close();
  }
}, 15000);

test("catalog cache is isolated from mutation, abort, revoked tokens, and unsafe metadata", async () => {
  const f = await fixture();
  try {
    const resolver = new AstrLinkConnectionResolver({
      ...f.options,
      cacheMs: 60000,
    });
    f.services[0]!.models.push("Bearer " + f.sensitive[0]);
    const first = await resolver.discover();
    expect(first.map((s) => s.serviceId).sort()).toEqual(["svc_a", "svc_b"]);
    f.safe(first);
    first[0]!.models.push("injected");
    const cached = await resolver.discover();
    expect(cached[0]!.models).toEqual(["model-shared"]);
    expect(f.reads).toHaveLength(1);
    const canceled = new AbortController();
    canceled.abort();
    await expect(resolver.discover(canceled.signal)).rejects.toThrow();
    expect(f.reads).toHaveLength(1);
    let hydrated = 0;
    let previous: Record<string, string> | undefined;
    const use = () =>
      resolver.withConnection(selection("a"), (connection) => {
        expect(connection.baseUrl).toBe(f.options.gatewayUrl + "/v1");
        expect(connection.headers["X-AstrLink-Service"]).toBe("svc_a");
        expect(
          connection.headers.Authorization ===
            "Bearer " + f.credentials.access_token_a,
        ).toBe(true);
        previous = connection.headers;
        hydrated++;
      });
    await use();
    expect(previous?.Authorization === undefined).toBe(true);
    f.credentials.access_token_a = "astr_" + randomUUID().replaceAll("-", "");
    f.sensitive.push(f.credentials.access_token_a);
    await use();
    f.tokens[0]!.service_scope = "all";
    await expect(use()).rejects.toThrow();
    f.tokens[0]!.service_scope = "selected";
    f.tokens[0]!.service_ids = [];
    await expect(use()).rejects.toThrow();
    f.tokens[0]!.service_ids = ["svc_b"];
    await expect(use()).rejects.toThrow();
    expect(hydrated).toBe(2);
    expect(f.reads).not.toContain("/control/v1/services/svc_b");
    f.deny();
    const error = await resolver.resolve(selection("a")).then(
      () => "",
      (err) => String(err),
    );
    expect(error.length).toBeGreaterThan(0);
    f.safe(error);
    await expect(f.resolver.discover()).rejects.toThrow();
  } finally {
    await f.close();
  }
}, 30000);

test("cross-host localhost or untrusted listener input fails before credential lookup", async () => {
  const f = await fixture();
  try {
    let reads = 0;
    for (const override of [
      { controlHostId: "other-host" },
      { controlUrl: "http://127.0.0.1@localhost:8080" },
      { gatewayUrl: "http://127.0.0.1:8080/v1?override=1" },
      { gatewayUrl: "http://other.invalid:8080" },
    ])
      expect(
        () =>
          new AstrLinkConnectionResolver({
            ...f.options,
            ...override,
            credential: async () => {
              reads++;
              return "";
            },
          }),
      ).toThrow();
    expect(reads).toBe(0);
  } finally {
    await f.close();
  }
});

test("a native profile stays native and must match the server-owned launch binding", async () => {
  const f = await fixture();
  try {
    await f.write([native], native.id);
    await f.open();
    expect(f.account().label).toContain("path=native");
    expect(f.account().value).toBe(native.nativeProfileRef);
    expect(f.reads).toHaveLength(0);
    for (const bad of [
      { ...native, account: "svc_a" },
      {
        ...native,
        account: "unknown-native",
        nativeProfileRef: "unknown-native",
      },
      { ...native, transport: { ...native.transport, args: ["other"] } },
    ]) {
      await f.write([bad], native.id);
      expect((await f.provider.status!({})).available).toBe(false);
    }
  } finally {
    await f.close();
  }
}, 15000);

test("a live catalog cannot route to a different principal hidden behind the same service", async () => {
  const f = await fixture();
  try {
    await f.open();
    const old = f.snapshot();
    const a = f.services[0]!.subscription;
    a.provider_account_id = f.services[1]!.subscription.provider_account_id;
    expect((await f.configure({ account: "svc_a" })).at(-1)?.type).toBe(
      "request.failed",
    );
    await f.open(old, "request.failed");
    expect(f.bindings).toHaveLength(0);
  } finally {
    await f.close();
  }
}, 20000);

test("a historical account cannot be rebound while another target is active", async () => {
  const f = await fixture();
  try {
    await f.open();
    expect((await f.configure({ account: "svc_b" })).at(-1)?.type).toBe(
      "request.completed",
    );
    const saved = f.snapshot();
    f.services[0]!.subscription.provider_account_id = randomUUID();
    await f.open(saved);
    expect((await f.configure({ account: "svc_a" })).at(-1)?.type).toBe(
      "request.failed",
    );
    expect(f.account().value).toBe("svc_b");
    expect(f.bindings).not.toContain("target-a");
  } finally {
    await f.close();
  }
}, 20000);

test("a subscription with no verified principal cannot activate", async () => {
  const f = await fixture();
  try {
    await f.write([target("a")]);
    f.services[0]!.subscription.provider_account_id = "";
    expect((await f.provider.status!({})).available).toBe(false);
    expect(f.bindings).toHaveLength(0);
  } finally {
    await f.close();
  }
});

test("the same public ID on a native profile and a gateway service never changes the displayed path or model list implicitly", async () => {
  const f = await fixture(true);
  try {
    const local = { ...native, account: "svc_b", nativeProfileRef: "svc_b" };
    await f.write([local, target("b")], "target-b");
    await f.open();
    const label = () =>
      f.account().options.find((option) => option.value === "svc_b")!.label;
    expect(label()).toContain("path=gateway");
    const models = () =>
      f.events
        .filter((e) => e.type === "session.config")
        .at(-1)!
        .config.models.map((m) => m.id);
    expect(models()).toEqual(["model-shared"]);
    await f.configure({ runtime: local.runtime });
    expect(models()).toEqual([]);
    expect(f.account().label).toContain("path=gateway");
    const switched = await f.configure({
      provider: local.provider,
      model: local.model,
    });
    expect(switched.at(-1)?.type).toBe("request.completed");
    expect(label()).toContain("path=native");
    expect(models()).toEqual([local.model]);
  } finally {
    await f.close();
  }
}, 20000);

test("a cooling account is listed only after the Core deadline has elapsed", async () => {
  const f = await fixture();
  try {
    const risk = { state: "cooling", paused_until: "2099-01-01T00:00:00Z" };
    Object.assign(f.services[0]!.subscription, { risk });
    expect((await f.resolver.discover()).map((s) => s.serviceId)).toEqual([
      "svc_b",
    ]);
    risk.paused_until = "2001-01-01T00:00:00Z";
    expect((await f.resolver.resolve(selection("a"))).serviceId).toBe("svc_a");
  } finally {
    await f.close();
  }
});

test("revoking the default allows restoring an explicit B but never defaults a new conversation to B", async () => {
  const f = await fixture();
  try {
    await f.open();
    expect((await f.configure({ account: "svc_b" })).at(-1)?.type).toBe(
      "request.completed",
    );
    const saved = f.snapshot();
    f.tokens.shift();
    f.services[0]!.subscription.status = "needs_reauth";
    await f.open(saved);
    expect(f.account().value).toBe("svc_b");
    const count = f.bindings.length;
    await f.open(undefined, "request.failed");
    expect(f.bindings).toHaveLength(count);
    expect(f.bindings).not.toContain("target-a");
  } finally {
    await f.close();
  }
}, 20000);

test("a revoked active gateway reopens read-only and cannot automatically select a replacement", async () => {
  const f = await fixture();
  try {
    await f.open();
    const saved = f.snapshot();
    f.tokens.shift();
    const subscription = f.services[0]!.subscription;
    const before = subscription.provider_account_id;
    subscription.provider_account_id = randomUUID();
    await f.open(saved, "request.failed");
    subscription.provider_account_id = before;
    const pending = {
      conversationId: (saved.data as { sessionId: string }).sessionId,
      generation: 0,
      targetId: "target-a",
      clientMessageId: randomUUID(),
    };
    await withWorkspaceLease(f.stateDirectory, f.root, async (lease) =>
      lease.claim(pending),
    );
    try {
      await f.open(saved, "request.failed");
    } finally {
      await withWorkspaceLease(f.stateDirectory, f.root, async (lease) =>
        lease.clear(pending),
      );
    }
    await f.open(saved);
    await f.blockedPrompt();
    expect(f.account().value).toBe("svc_a");
    expect(f.account().label).toContain("indisponível");
    expect(f.bindings).toHaveLength(0);
    expect((await f.configure({ account: "svc_b" })).at(-1)?.type).toBe(
      "request.completed",
    );
    expect(f.account().value).toBe("svc_b");
    expect(f.bindings).toEqual(["target-b"]);
  } finally {
    await f.close();
  }
}, 20000);

test("a stale journal cannot acknowledge a refusal or switch the active service", async () => {
  const f = await fixture();
  try {
    await f.open();
    const file = join(
      f.stateDirectory,
      (await readdir(f.stateDirectory)).find((n) => n.endsWith(".json"))!,
    );
    const before = await readFile(file, "utf8");
    await writeFile(file, before + "\n");
    f.tokens.shift();
    await f.blockedPrompt(randomUUID(), "RECONCILIATION_REQUIRED");
    expect((await f.configure({ account: "svc_b" })).at(-1)?.type).toBe(
      "request.failed",
    );
    expect(f.bindings).toEqual([]);
    expect(await readFile(file + "l", "utf8")).toBe("");
    expect(await readFile(file, "utf8")).toBe(before + "\n");
  } finally {
    await f.close();
  }
}, 20000);

test("revoked access refuses the prompt by ID before a turn, then permits explicit B without importing the rejected prompt", async () => {
  const f = await fixture();
  try {
    await f.open();
    f.tokens.shift();
    const start = f.events.length;
    await f.blockedPrompt();
    const change = await f.configure({ account: "svc_b" });
    expect(change.at(-1)?.type).toBe("request.completed");
    expect(
      f.events
        .slice(start)
        .some((e) => e.type === "session.turn" || e.type === "timeline.item"),
    ).toBe(false);
    expect(f.bindings).toEqual(["target-b"]);
    await f.open(f.snapshot());
    expect(
      f.events.filter((e) => e.type === "timeline.item").map((e) => e.item),
    ).toMatchObject([
      { type: "user_message", text: "must not run" },
      { type: "assistant_message", text: "[System Error] Prompt not admitted" },
    ]);
  } finally {
    await f.close();
  }
}, 20000);

for (const changed of [false, true]) {
  test(
    "service identity survives changing model after restart, rebound=" +
      changed,
    async () => {
      const f = await fixture();
      try {
        f.services[0]!.models.push("model-alt");
        await f.write([
          target("a"),
          target("b"),
          { ...target("a"), id: "target-a-two", model: "model-alt" },
        ]);
        await f.open();
        expect((await f.configure({ account: "svc_b" })).at(-1)?.type).toBe(
          "request.completed",
        );
        if (changed)
          f.services[0]!.subscription.provider_account_id = randomUUID();
        await f.open(f.snapshot());
        const count = f.bindings.length;
        const switched = await f.configure({
          account: "svc_a",
          model: "model-alt",
        });
        expect(switched.at(-1)?.type).toBe(
          changed ? "request.failed" : "request.completed",
        );
        expect(f.account().value).toBe(changed ? "svc_b" : "svc_a");
        expect(f.bindings.includes("target-a-two")).toBe(!changed);
        expect(f.bindings).not.toContain("wrong binding");
        if (changed) expect(f.bindings).toHaveLength(count);
      } finally {
        await f.close();
      }
    },
    20000,
  );
}
for (const fault of ["missing", "wrong-hint"]) {
  test(
    "refused message cannot execute on B after restart, A credential " + fault,
    async () => {
      const f = await fixture();
      try {
        await f.open();
        if (fault === "missing") delete f.credentials.access_token_a;
        else Object.assign(f.tokens[0]!, { hint: "astr_…000000-not-a-match" });
        const message = randomUUID();
        await f.blockedPrompt(message);
        expect(f.bindings).toHaveLength(0);
        expect((await f.configure({ account: "svc_b" })).at(-1)?.type).toBe(
          "request.completed",
        );
        await f.open(f.snapshot());
        const before = f.bindings.length;
        const at = f.events.length;
        expect(f.events.filter((e) => e.type === "timeline.item")).toHaveLength(
          2,
        );
        await f.blockedPrompt(message, "DUPLICATE_MESSAGE");
        expect(f.bindings).toHaveLength(before);
        expect(
          f.events
            .slice(at)
            .some(
              (e) => e.type === "timeline.item" || e.type === "session.turn",
            ),
        ).toBe(false);
      } finally {
        await f.close();
      }
    },
    20000,
  );
}

test("default directory entry cannot gain a gateway binding from a target declaration", async () => {
  const f = await fixture();
  try {
    const registrations: ReturnType<typeof createCompositeProvider>[] = [];
    contribute({
      registerProvider: (
        provider: ReturnType<typeof createCompositeProvider>,
      ) => registrations.push(provider),
    } as unknown as Parameters<typeof contribute>[0]);
    expect(registrations).toHaveLength(1);
    const provider = registrations[0]!;
    expect((await provider.status!({})).available).toBe(false);
    await expect(
      provider.connect({ versions: [1], capabilities: ["prompt.message"] }),
    ).rejects.toThrow();
    expect(f.reads).toHaveLength(0);
    expect(f.bindings).toHaveLength(0);
  } finally {
    await f.close();
  }
});

test("read-only recovery preserves the committed transcript but excludes refused input from the next segment", async () => {
  const f = await fixture();
  try {
    await f.write([native, target("a")], native.id);
    await f.open();
    await f.nativeTurn(randomUUID());
    const items = () =>
      f.events.filter((e) => e.type === "timeline.item").map((e) => e.item);
    const original = items();
    expect(original).toHaveLength(3);
    const choose = (t: ReturnType<typeof target> | typeof native) =>
      f.configure({
        runtime: t.runtime,
        account: t.account,
        model: t.model,
        provider: t.provider,
      });
    expect((await choose(target("a"))).at(-1)?.type).toBe("request.completed");
    f.tokens.shift();
    await f.open(f.snapshot());
    expect(items()).toEqual([...original, ...original]);
    const id = randomUUID();
    const deniedText = "local-attempt-" + randomUUID();
    await f.blockedPrompt(id, "ACCOUNT_UNAVAILABLE", deniedText);
    expect((await choose(native)).at(-1)?.type).toBe("request.completed");
    await f.open(f.snapshot());
    expect(items().slice(0, -2)).toEqual([
      ...original,
      ...original,
      ...original,
    ]);
    expect(items().slice(-2)).toMatchObject([
      { type: "user_message", id, clientMessageId: id, text: deniedText },
      {
        type: "assistant_message",
        id:
          "local-refusal-" +
          new Bun.CryptoHasher("sha256").update(id).digest("hex"),
        text: "[System Error] Prompt not admitted",
      },
    ]);
    await f.blockedPrompt(id, "DUPLICATE_MESSAGE");
    const manifest = (await readdir(f.stateDirectory)).find((name) =>
      name.endsWith(".json"),
    )!;
    const recorded = await readFile(join(f.stateDirectory, manifest), "utf8");
    expect(recorded.includes(id)).toBe(false);
    expect(recorded.includes(deniedText)).toBe(false);
    await f.nativeTurn(randomUUID());
    expect(items()).toHaveLength(14);
    const received = await readFile(
      join(f.root, "native-handoff.jsonl"),
      "utf8",
    );
    expect(received).not.toContain(deniedText);
    expect(received).not.toContain("[System Error] Prompt not admitted");
    expect(received).not.toContain(id);
    const last = JSON.parse(received.trim().split("\n").at(-1)!);
    expect(last.entries).toMatchObject([
      { kind: "user", text: "must not run" },
      { kind: "tool_result", tool: "fixture-tool" },
      { kind: "assistant", text: "native: must not run; history=0" },
    ]);
    expect(items().slice(-3).at(-1)).toMatchObject({
      text: "native: must not run; history=3",
    });
  } finally {
    await f.close();
  }
}, 30000);
