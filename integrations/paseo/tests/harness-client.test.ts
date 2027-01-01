import { expect, test } from "bun:test";
import { copyFile, mkdir, mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, isAbsolute } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { OperationJournal } from "../server/operation-journal.js";
import { HarnessClient } from "../server/harness-client.js";

const scope = {
  agentId: "agent",
  workspace: "lab",
  conversationId: "chat",
  targetId: "harness",
  generation: 1,
};
const intent = { ...scope, clientMessageId: "one", body: "hello" };
const fixture = process.env.PASEO_HARNESS_FIXTURE;
type Operation = Awaited<ReturnType<OperationJournal["get"]>>;
function receipt(op: Operation) {
  const outcome = op.outcome!;
  return {
    key: op.key,
    bodyDigest: op.bodyDigest,
    turnId: outcome.turnId,
    eventIds: outcome.events.map((e) => e.id),
  };
}

test("deny default, forged permit, scope drift and failed CAS without retry", async () => {
  const dir = await mkdtemp(join(tmpdir(), "paseo-cas-"));
  const journal = await OperationJournal.open(dir, "provision");
  let calls = 0,
    posts = 0;
  const server = Bun.serve({
    hostname: "127.0.0.1",
    port: 0,
    fetch(r) {
      calls++;
      if (r.method === "POST") {
        posts++;
        return Response.json({ code: "CHECKPOINT_MISMATCH" }, { status: 412 });
      }
      return Response.json({
        sessionId: "session",
        status: "active",
        checkpoint: 0,
      });
    },
  });
  try {
    const pin = {
      ...scope,
      baseUrl: server.url.origin,
      sessionId: "session",
      deviceId: "fixture",
      token: "local-fixture",
    };
    const blocked = new HarnessClient(journal, pin);
    await expect(blocked.submit(intent)).rejects.toThrow("authority missing");
    const op = await journal.reserve(intent);
    await expect(journal.claimDispatch(op.key, {})).rejects.toThrow(
      "not verified",
    );
    const allowed = new HarnessClient(journal, pin, async () => true);
    for (const key of [
      "agentId",
      "workspace",
      "targetId",
      "generation",
      "conversationId",
    ] as const) {
      await expect(
        allowed.submit({ ...intent, [key]: "other" }),
      ).rejects.toThrow("scope mismatch");
    }
    expect(calls).toBe(0);
    const denied = new HarnessClient(journal, pin, async () => false);
    await expect(denied.submit(intent)).rejects.toThrow("authority denied");
    expect(posts).toBe(0);
    const result = await Promise.allSettled([
      allowed.submit(intent),
      allowed.submit(intent),
    ]);
    expect(result.filter((r) => r.status === "fulfilled")).toHaveLength(1);
    expect((await journal.get(op.key)).status).toBe("uncertain");
    await expect(allowed.submit(intent)).rejects.toThrow("reconcile");
    await expect(
      allowed.reconcile(op.key, async () => {
        throw new Error("must not apply");
      }),
    ).rejects.toThrow("terminal unavailable");
    expect(posts).toBe(1);
  } finally {
    server.stop(true);
    await journal.close();
    await rm(dir, { recursive: true, force: true });
  }
});

async function startGateway(state: string) {
  if (!fixture || !isAbsolute(fixture))
    throw new Error("Supply the absolute local Harness fixture path");
  const proc = Bun.spawn([process.execPath, fixture, state], {
    stdout: "pipe",
    stderr: "ignore",
    windowsHide: true,
    timeout: 150000,
  });
  const reader = proc.stdout.getReader();
  const done = async () => {
    proc.kill("SIGKILL");
    await proc.exited;
  };
  try {
    let line = "";
    const decoder = new TextDecoder();
    while (!line.includes("\n")) {
      const chunk = await reader.read();
      if (chunk.done || line.length > 8192)
        throw new Error("Local fixture did not provide bootstrap metadata");
      line += decoder.decode(chunk.value, { stream: true });
    }
    const meta = JSON.parse(line.split("\n")[0]) as {
      sessionId: string;
      baseUrl: string;
      token: string;
      otherToken: string;
    };
    if (
      new URL(meta.baseUrl).hostname !== "127.0.0.1" ||
      meta.sessionId !== "paseo-local-tracer"
    )
      throw new Error("Unexpected fixture");
    const pin = {
      ...scope,
      sessionId: meta.sessionId,
      baseUrl: meta.baseUrl,
      token: meta.token,
      deviceId: "local-paseo-tracer",
    };
    const request = (url: string, method = "GET") =>
      fetch(pin.baseUrl + url, {
        method,
        headers: { authorization: "Bearer " + pin.token },
        redirect: "error",
        signal: AbortSignal.timeout(5000),
      });
    const counts = async () =>
      (await (await request("/_fixture/receipts")).json()) as {
        dispatches: number;
        effects: number;
      };
    return { pin, done, counts, request, otherToken: meta.otherToken };
  } catch (error) {
    await done();
    throw error;
  } finally {
    reader.releaseLock();
  }
}

async function waitFor(condition: () => Promise<boolean>) {
  const end = Date.now() + 15000;
  do {
    if (await condition()) return;
    await Bun.sleep(50);
  } while (Date.now() < end);
  throw new Error("Fixture state unresolved");
}

test.skipIf(!fixture)(
  "real Harness: dropped ACK, independent ledger, client and gateway restart, no duplicate POST",
  async () => {
    const dir = await mkdtemp(join(tmpdir(), "paseo-live-gateway-"));
    const state = join(dir, "remote"),
      db = join(dir, "client");
    let gateway = await startGateway(state);
    let journal = await OperationJournal.open(db, "provision");
    let posts = 0;
    const requests: string[] = [];
    const relay = Bun.serve({
      hostname: "127.0.0.1",
      port: 0,
      async fetch(r) {
        const path = new URL(r.url).pathname;
        requests.push(r.method + " " + path);
        if (r.method === "POST") posts++;
        const headers = new Headers(r.headers);
        headers.delete("host");
        headers.delete("content-length");
        const response = await fetch(gateway.pin.baseUrl + path, {
          method: r.method,
          headers,
          ...(r.method === "POST" ? { body: await r.text() } : {}),
          redirect: "error",
          signal: AbortSignal.timeout(5000),
        });
        // Consume only the first POST acknowledgement, after Harness reserved the turn.
        if (r.method === "POST" && posts === 1 && response.status === 202) {
          await response.arrayBuffer();
          return new Response(null, { status: 502 });
        }
        return response;
      },
    });
    const client = () =>
      new HarnessClient(
        journal,
        { ...gateway.pin, baseUrl: relay.url.origin },
        async (grant) =>
          grant.agentId === scope.agentId &&
          grant.deviceId === "local-paseo-tracer" &&
          grant.sessionId === "paseo-local-tracer",
      );
    const reopen = async () => {
      await journal.close();
      journal = await OperationJournal.open(db, "recover");
    };
    const lookup = async (key: string) =>
      (await (
        await gateway.request(
          "/sessions/" + gateway.pin.sessionId + "/turns/" + key,
        )
      ).json()) as { status: string };
    let crash = true;
    const timeline = join(dir, "timeline.sqlite");
    const applyOnce = async (op: Operation) => {
      const db = new DatabaseSync(timeline);
      try {
        db.exec(
          "CREATE TABLE IF NOT EXISTS timeline(operation TEXT,event TEXT,data TEXT,PRIMARY KEY(operation,event))",
        );
        for (const event of op.outcome!.events)
          db.prepare("INSERT OR IGNORE INTO timeline VALUES(?,?,?)").run(
            op.key,
            event.id,
            JSON.stringify(event),
          );
        if (crash) {
          crash = false;
          throw new Error("application ACK lost");
        }
        return receipt(op);
      } finally {
        db.close();
      }
    };
    try {
      // First dispatch comes from a separate process. Keep its fixture token on
      // the inherited input pipe. Exit without closing the journal after lost ACK.
      await journal.close();
      const child = Bun.spawn(
        [
          process.execPath,
          "-e",
          `
     import {OperationJournal} from "../server/operation-journal.ts";
     import {HarnessClient} from "../server/harness-client.ts";
     const {db,origin,intent}=JSON.parse(await Bun.stdin.text());
     const store=await OperationJournal.open(db,"recover");
     const client=new HarnessClient(store,origin,async grant=>grant.deviceId==="local-paseo-tracer"&&grant.sessionId==="paseo-local-tracer"&&grant.clientMessageId==="one");
     const op=await client.submit(intent);
     process.exit(op.status==="uncertain"?0:1);
  `,
        ],
        {
          cwd: import.meta.dir,
          windowsHide: true,
          stdin: "pipe",
          stdout: "ignore",
          stderr: "ignore",
          timeout: 25000,
        },
      );
      child.stdin.write(
        JSON.stringify({
          db,
          origin: { ...gateway.pin, baseUrl: relay.url.origin },
          intent,
        }),
      );
      await child.stdin.end();
      expect(await child.exited).toBe(0);
      await reopen();
      const ack = await journal.reserve(intent);
      expect(ack.status).toBe("uncertain");
      await waitFor(async () => (await lookup(ack.key)).status === "completed");
      await reopen();
      await expect(client().submit(intent)).rejects.toThrow("use reconcile");
      await expect(client().reconcile(ack.key, applyOnce)).rejects.toThrow(
        "application ACK lost",
      );
      expect((await journal.get(ack.key)).status).toBe("pending_apply");
      await reopen();
      const applied = await client().reconcile(ack.key, applyOnce);
      expect(applied.status).toBe("applied");
      expect(
        applied.outcome?.events.some((e) => e.eventType === "text_delta"),
      ).toBe(true);
      const local = new DatabaseSync(timeline);
      try {
        expect(
          local.prepare("SELECT count(*) AS n FROM timeline").get()?.n,
        ).toBe(applied.outcome!.events.length);
      } finally {
        local.close();
      }
      expect(
        (
          await client().reconcile(ack.key, async () => {
            throw new Error("must not reapply");
          })
        ).status,
      ).toBe("applied");
      expect(await gateway.counts()).toEqual({ dispatches: 1, effects: 0 });
      expect(requests).toEqual([
        "GET /sessions/paseo-local-tracer",
        "POST /sessions/paseo-local-tracer/turns",
        "GET /sessions/paseo-local-tracer/turns/" + ack.key,
      ]);
      const other = new HarnessClient(
        journal,
        { ...gateway.pin, token: gateway.otherToken },
        async () => true,
      );
      await expect(
        other.submit({ ...intent, clientMessageId: "other" }),
      ).rejects.toThrow("session unavailable");
      const fresh = await client().submit({
        ...intent,
        clientMessageId: "new-id",
      });
      expect(fresh.status).toBe("dispatched");
      await waitFor(
        async () => (await lookup(fresh.key)).status === "completed",
      );
      expect((await client().reconcile(fresh.key, applyOnce)).status).toBe(
        "applied",
      );
      const restored = await OperationJournal.open(
        join(dir, "empty"),
        "provision",
      );
      try {
        await expect(
          new HarnessClient(restored, gateway.pin, async () => true).submit(
            intent,
          ),
        ).rejects.toThrow("checkpoint gap");
      } finally {
        await restored.close();
      }
      const fail = {
        ...intent,
        clientMessageId: "failure",
        body: "fixture-fail-after-effect",
      };
      const effect = await client().submit(fail);
      expect(effect.status).toBe("dispatched");
      await waitFor(async () => (await gateway.counts()).effects === 1);
      expect((await gateway.request("/_fixture/release", "POST")).status).toBe(
        204,
      );
      await waitFor(
        async () => (await lookup(effect.key)).status === "uncertain",
      );
      await expect(client().reconcile(effect.key, applyOnce)).rejects.toThrow(
        "terminal unavailable",
      );
      await expect(
        client().submit({ ...intent, clientMessageId: "blocked" }),
      ).rejects.toThrow("RECONCILIATION_REQUIRED");
      await gateway.done();
      gateway = await startGateway(state);
      await reopen();
      await expect(client().reconcile(effect.key, applyOnce)).rejects.toThrow(
        "terminal unavailable",
      );
      await expect(client().submit(fail)).rejects.toThrow("use reconcile");
      await expect(
        client().submit({ ...intent, clientMessageId: "paused" }),
      ).rejects.toThrow("session unavailable");
      expect((await journal.get(effect.key)).status).toBe("uncertain");
      expect(posts).toBe(3);
      expect(await gateway.counts()).toEqual({ dispatches: 3, effects: 1 });
    } finally {
      relay.stop(true);
      await gateway.done();
      await journal.close();
      await rm(dir, { recursive: true, force: true, maxRetries: 3 });
    }
  },
  120000,
);
import { createCompositeProvider } from "../server/provider.js";
import { readFile, writeFile } from "node:fs/promises";
import { createHash } from "node:crypto";
import type {
  ProviderEvent,
  ProviderPersistence,
  ProviderConnection,
} from "@getpaseo/plugin/server/provider";

test.skipIf(!fixture)(
  "product provider records a verified reply once after loss of ACK and a failed tool effect",
  async () => {
    const dir = await mkdtemp(join(tmpdir(), "paseo-product-"));
    const gateway = await startGateway(join(dir, "gateway"));
    const db = join(dir, "journal");
    const stateDirectory = join(dir, "conversation");
    let store = await OperationJournal.open(db, "provision");
    const previous = process.env.ASTRLINK_PASEO_CONFIG;
    const config = join(dir, "config.json");
    await writeFile(
      config,
      JSON.stringify({
        stateDirectory,
        defaultTargetId: "harness",
        targets: [
          {
            id: "harness",
            label: "Harness",
            model: "fixture",
            runtime: "harness",
            provider: "fixture",
            account: "fixture",
            contextBytes: 65536,
            transport: { kind: "harness" },
          },
        ],
      }),
    );
    process.env.ASTRLINK_PASEO_CONFIG = config;
    const counts = { posts: 0, lookups: 0 };
    const lookupKeys: string[] = [];
    let priorKey = "",
      nextKey = "",
      approvalCount = 0,
      checkedBeforeDispatch = 0;
    const relay = Bun.serve({
      hostname: "127.0.0.1",
      port: 0,
      async fetch(r) {
        const path = new URL(r.url).pathname;
        const headers = new Headers(r.headers);
        headers.delete("host");
        headers.delete("content-length");
        if (r.method !== "POST") {
          if (path.includes("/turns/")) {
            counts.lookups++;
            lookupKeys.push(path.split("/").at(-1)!);
          }
          return fetch(gateway.pin.baseUrl + path, {
            headers,
            redirect: "error",
          });
        }
        const key = headers.get("Idempotency-Key")!;
        const intent = await store.get(key);
        const body = await r.text();
        if (
          intent.status !== "dispatched" ||
          intent.bodyDigest !==
            createHash("sha256").update(body).digest("hex") ||
          headers.get("If-Match") !==
            JSON.stringify(String(intent.anchor?.checkpoint))
        )
          return new Response(null, { status: 409 });
        checkedBeforeDispatch++;
        counts.posts++;
        const answer = await fetch(gateway.pin.baseUrl + path, {
          method: "POST",
          body,
          headers,
          redirect: "error",
        });
        if (answer.status !== 202) return answer;
        if (counts.posts === 1) {
          await answer.arrayBuffer();
          await waitFor(async () => (await gateway.counts()).effects === 1);
          await gateway.request("/_fixture/release", "POST");
          await waitFor(
            async () =>
              (
                (await (await gateway.request(path + "/" + key)).json()) as {
                  status: string;
                }
              ).status === "uncertain",
          );
          return new Response(null, { status: 502 });
        }
        await waitFor(
          async () =>
            (
              (await (await gateway.request(path + "/" + key)).json()) as {
                status: string;
              }
            ).status === "completed",
        );
        return answer;
      },
    });
    let connection: ProviderConnection | undefined;
    let persistence: ProviderPersistence | undefined;
    let session = "";
    const emitted: ProviderEvent[] = [];
    let resolveEvent: ((event: ProviderEvent) => void) | undefined;
    let durable = "";
    const connect = async (transportId: string, enabled = true) => {
      session = transportId;
      connection = await createCompositeProvider({
        harness: enabled
          ? async (pinned) => {
              if (!durable) durable = pinned.conversationId;
              if (
                pinned.conversationId !== durable ||
                pinned.workspace !== dir ||
                pinned.agentId !== "agent" ||
                pinned.targetId !== "harness"
              )
                throw new Error("origin");
              const client = new HarnessClient(
                store,
                { ...gateway.pin, ...pinned, baseUrl: relay.url.origin },
                async (grant) => {
                  if (grant.clientMessageId === "prior") priorKey = grant.key;
                  if (grant.clientMessageId === "next") nextKey = grant.key;
                  return (
                    grant.sessionId === gateway.pin.sessionId &&
                    (grant.clientMessageId === "prior" ||
                      grant.clientMessageId === "next")
                  );
                },
                async (audit) => {
                  approvalCount++;
                  return (
                    audit.previousKey === priorKey &&
                    audit.nextKey === nextKey &&
                    audit.nextClientMessageId === "next" &&
                    audit.checkpoint === 1
                  );
                },
              );
              return { store, client };
            }
          : undefined,
      }).connect({
        versions: [1],
        capabilities: [
          "prompt.message",
          "session.configure",
          "session.persistence",
        ],
      });
      connection.onEvent((event) => {
        emitted.push(event);
        if (event.type === "session.persistence")
          persistence = event.persistence;
        if (
          event.type === "session.ready" ||
          event.type === "request.failed" ||
          (event.type === "session.turn" && event.state !== "started")
        )
          resolveEvent?.(event);
      });
      const opened = new Promise<ProviderEvent>((resolve) => {
        resolveEvent = resolve;
      });
      await connection.send({
        type: "session.open",
        requestId: "open-" + session,
        sessionId: session,
        config: {
          cwd: dir,
          env: { PASEO_AGENT_ID: "agent" },
          mcpServers: {},
          settings: {},
          persist: true,
        },
        ...(persistence ? { persistence } : {}),
        history: "replay",
      });
      expect((await opened).type).toBe("session.ready");
    };
    const prompt = async (clientMessageId: string, text: string) => {
      const result = new Promise<ProviderEvent>((resolve) => {
        resolveEvent = resolve;
      });
      await connection!.send({
        type: "session.prompt",
        sessionId: session,
        prompt: {
          clientMessageId,
          delivery: "auto",
          input: { type: "message", content: [{ type: "text", text }] },
        },
      });
      const event = await result;
      return event.type === "session.turn" ? event.state : "other";
    };
    const restart = async (id: string) => {
      expect(persistence).toBeDefined();
      await connection!.close();
      await store.close();
      store = await OperationJournal.open(db, "recover");
      await connect(id);
    };
    try {
      await connect("unauthorized", false);
      await expect(prompt("prior", "fixture-fail-after-effect")).resolves.toBe(
        "failed",
      );
      expect(counts.posts).toBe(0);
      await connection!.close();
      persistence = undefined;
      await connect("initial");
      expect(await prompt("prior", "fixture-fail-after-effect")).toBe("failed");
      expect((await store.get(priorKey)).status).toBe("uncertain");
      expect(await gateway.counts()).toEqual({ dispatches: 1, effects: 1 });
      await restart("resumed");
      expect(await prompt("prior", "fixture-fail-after-effect")).toBe("failed");
      expect(await prompt("prior", "different")).toBe("failed");
      expect(counts.posts).toBe(1);
      expect(await prompt("next", "explicit next")).toBe("completed");
      const applied = await store.get(nextKey);
      expect(applied.status).toBe("applied");
      expect(applied.appliedEventIds).toEqual(
        applied.outcome?.events.map((e) => e.id),
      );
      expect((await store.get(priorKey)).status).toBe("uncertain");
      const base = join(
        stateDirectory,
        createHash("sha256").update(durable).digest("hex"),
      );
      const before = await readFile(base + ".jsonl", "utf8");
      const items = before
        .trimEnd()
        .split("\n")
        .map((line) => JSON.parse(line));
      expect(items).toHaveLength(2);
      expect(items[0].item.clientMessageId).toBe("next");
      expect(items[1].item).toMatchObject({
        type: "assistant_message",
        id: "harness." + nextKey,
        text: "harness-fixture: explicit next",
      });
      expect(items.every((row) => row.sessionId === durable)).toBe(true);
      expect(JSON.parse(await readFile(base + ".json", "utf8")).count).toBe(2);
      await restart("replay");
      expect(await prompt("next", "explicit next")).toBe("completed");
      expect(await readFile(base + ".jsonl", "utf8")).toBe(before);
      expect(
        emitted.filter(
          (e) => e.type === "timeline.item" && e.sessionId === "replay",
        ),
      ).toHaveLength(2);
      expect(approvalCount).toBe(1);
      expect(checkedBeforeDispatch).toBe(2);
      // Prior key: initial lookup, reopen, retry and independent authorization.
      expect(lookupKeys).toEqual([
        priorKey,
        priorKey,
        priorKey,
        priorKey,
        nextKey,
      ]);
      expect(counts).toEqual({ posts: 2, lookups: 5 });
      expect(await gateway.counts()).toEqual({ dispatches: 2, effects: 1 });
      await writeFile(base + ".jsonl", before + "partial");
      expect(await prompt("next", "explicit next")).toBe("failed");
      expect(await readFile(base + ".jsonl", "utf8")).toBe(before + "partial");
      expect(counts.posts).toBe(2);
    } finally {
      if (previous === undefined) delete process.env.ASTRLINK_PASEO_CONFIG;
      else process.env.ASTRLINK_PASEO_CONFIG = previous;
      await connection?.close();
      relay.stop(true);
      await gateway.done();
      await store.close();
      await rm(dir, { recursive: true, force: true, maxRetries: 3 });
    }
  },
  120000,
);
test.skipIf(!fixture)(
  "native held 202: abort after tool_call, GET before and after gateway restart, one effect",
  async () => {
    const dir = await mkdtemp(join(tmpdir(), "paseo-native-ack-"));
    const remote = join(dir, "remote");
    let gateway = await startGateway(remote);
    const db = join(dir, "db");
    let store = await OperationJournal.open(db, "provision");
    let posts = 0,
      bodyAccepted = false,
      aborted = false,
      observedTool = false;
    const relay = Bun.serve({
      hostname: "127.0.0.1",
      port: 0,
      idleTimeout: 30,
      async fetch(r) {
        const path = new URL(r.url).pathname;
        const headers = new Headers(r.headers);
        headers.delete("host");
        headers.delete("content-length");
        if (r.method !== "POST")
          return fetch(gateway.pin.baseUrl + path, {
            headers,
            redirect: "error",
          });
        posts++;
        // The timing flag exists exclusively in the fixture, not the adapter.
        headers.set("X-Fixture-Hold-Ack", "1");
        const key = headers.get("Idempotency-Key");
        const abort = new AbortController();
        const held = fetch(gateway.pin.baseUrl + path, {
          method: "POST",
          headers,
          body: await r.text(),
          signal: abort.signal,
          redirect: "error",
        }).then(
          async (res) => {
            bodyAccepted = true;
            await res.body?.cancel();
          },
          (e) => {
            aborted = e.name === "AbortError";
          },
        );
        try {
          await waitFor(async () => {
            const read = await gateway.request(path + "/" + key);
            if (read.status !== 200) return false;
            const info = (await read.json()) as {
              status: string;
              events: { eventType: string }[];
            };
            return (
              info.status === "in_progress" &&
              info.events.some((e) => e.eventType === "tool_call")
            );
          });
          observedTool = true;
        } finally {
          abort.abort();
          await held;
        }
        return new Response(null, { status: 502 });
      },
    });
    const bind = () =>
      new HarnessClient(
        store,
        { ...gateway.pin, workspace: dir, baseUrl: relay.url.origin },
        async (authorization) => authorization.clientMessageId === "held",
      );
    try {
      const request = {
        ...intent,
        workspace: dir,
        body: "fixture-complete-after-effect",
        clientMessageId: "held",
      };
      const local = await bind().submit(request);
      expect(local.status).toBe("uncertain");
      await waitFor(async () => observedTool && aborted);
      expect(bodyAccepted).toBe(false);
      expect(await gateway.counts()).toEqual({ dispatches: 1, effects: 1 });
      expect((await gateway.request("/_fixture/release", "POST")).status).toBe(
        204,
      );
      const path = "/sessions/" + gateway.pin.sessionId + "/turns/" + local.key;
      const read = async () =>
        (await (await gateway.request(path)).json()) as {
          status: string;
          turnId: string;
          bodyDigest: string;
          events: unknown[];
        };
      await waitFor(async () => (await read()).status === "completed");
      const before = await read();
      expect(before.bodyDigest).toBe(local.bodyDigest);
      await store.close();
      await gateway.done();
      gateway = await startGateway(remote);
      store = await OperationJournal.open(db, "recover");
      expect(await read()).toEqual(before);
      // Restore a committed empty session. Exercise a real provider process
      // twice on an isolated crash snapshot, then on the intact original.
      await store.close();
      const shadow = join(dir, "crash-db");
      await mkdir(shadow);
      await copyFile(
        join(db, "operations.sqlite"),
        join(shadow, "operations.sqlite"),
      );
      const restore = async (
        database: string,
        mode: "crash" | "blocked" | "apply" | "reopen" | "unverified",
      ) => {
        const stateDirectory = database + "-conversation";
        const base = join(
          stateDirectory,
          createHash("sha256").update(request.conversationId).digest("hex"),
        );
        const config = join(stateDirectory, "config.json");
        if (mode === "crash" || mode === "unverified") {
          await mkdir(stateDirectory);
          await writeFile(
            config,
            JSON.stringify({
              stateDirectory,
              defaultTargetId: request.targetId,
              targets: [
                {
                  id: request.targetId,
                  label: "Harness",
                  model: "fixture",
                  runtime: "harness",
                  provider: "fixture",
                  account: "fixture",
                  contextBytes: 65536,
                  transport: { kind: "harness" },
                },
              ],
            }),
          );
          await writeFile(
            base + ".json",
            JSON.stringify({
              version: 1,
              sessionId: request.conversationId,
              agentId: request.agentId,
              cwd: dir,
              generation: request.generation,
              targetId: request.targetId,
              count: 0,
            }),
          );
          await writeFile(base + ".jsonl", "");
        }
        const child = Bun.spawn(
          [
            process.execPath,
            "-e",
            `
          import {OperationJournal} from "../server/operation-journal.ts";
          import {HarnessClient} from "../server/harness-client.ts";
          import {createCompositeProvider} from "../server/provider.ts";
          const {database,config,dir,mode,request,pin,key,turnId,bodyDigest,portable}=JSON.parse(await Bun.stdin.text());
          process.env.ASTRLINK_PASEO_CONFIG=config;
          const store=await OperationJournal.open(database,"recover");
          const connection=await createCompositeProvider({harness:async origin=>({
            store,client:new HarnessClient(store,{...pin,...origin}),
            verifyEffect:async proof=>{
              if(mode==="unverified"||proof.key!==key||proof.turnId!==turnId||proof.bodyDigest!==bodyDigest||
                proof.name!=="fixture-write"||proof.toolCallId!=="fixture-write")return false;
              const res=await fetch(pin.baseUrl+"/_fixture/receipts",{headers:{authorization:"Bearer "+pin.token},redirect:"error",signal:AbortSignal.timeout(5000)});
              const counts=await res.json();
              const valid=counts.effects===1&&counts.dispatches===1;
              return valid&&portable?{verified:true,portableText:"Effect verified by the server"}:valid;
            }
          })}).connect({versions:[1],capabilities:["prompt.message","session.configure","session.persistence"]});
          let finish;
          const result=new Promise(resolve=>{finish=resolve});
          connection.onEvent(e=>{
            if(e.type==="timeline.item"&&e.item.type==="tool_call"&&mode==="crash")process.exit(92);
            if(e.type==="request.failed")process.exit(93);
            if(e.type==="session.turn"&&e.state!=="started")finish(e.state);
          });
          const sessionId="client-"+mode;
          await connection.send({type:"session.open",requestId:"open",sessionId,config:{cwd:dir,env:{PASEO_AGENT_ID:request.agentId},mcpServers:{},settings:{},persist:true},history:"replay",persistence:{version:1,data:{sessionId:request.conversationId,generation:request.generation}}});
          await connection.send({type:"session.prompt",sessionId,prompt:{clientMessageId:request.clientMessageId,delivery:"auto",input:{type:"message",content:[{type:"text",text:request.body}]}}});
          const state=await result;
          await connection.close();await store.close();
          process.exit(state==="completed"?0:91);
        `,
          ],
          {
            cwd: import.meta.dir,
            windowsHide: true,
            stdin: "pipe",
            stdout: "ignore",
            stderr: "ignore",
            timeout: 45000,
          },
        );
        child.stdin.write(
          JSON.stringify({
            database,
            config,
            dir,
            mode,
            request,
            pin: { ...gateway.pin, baseUrl: relay.url.origin },
            key: local.key,
            turnId: before.turnId,
            bodyDigest: local.bodyDigest,
            portable: database === db,
          }),
        );
        await child.stdin.end();
        const exit = await child.exited;
        expect(exit).toBe(
          mode === "crash"
            ? 92
            : mode === "blocked" || mode === "unverified"
              ? 91
              : 0,
        );
        const raw = await readFile(base + ".jsonl", "utf8");
        const items = raw
          .trimEnd()
          .split("\n")
          .filter(Boolean)
          .map((line) => JSON.parse(line).item);
        expect(JSON.parse(await readFile(base + ".json", "utf8")).count).toBe(
          items.length,
        );
        return { raw, items, base };
      };
      const crash = await restore(shadow, "crash");
      expect(crash.items).toHaveLength(2);
      expect(crash.items.map((item: { type: string }) => item.type)).toEqual([
        "user_message",
        "tool_call",
      ]);
      const interruptedStore = await OperationJournal.open(shadow, "recover");
      try {
        const interrupted = await interruptedStore.get(local.key);
        expect(interrupted.status).toBe("pending_apply");
        expect(interrupted.appliedEventIds).toBeUndefined();
        expect(interrupted.outcome?.turnId).toBe(before.turnId);
        expect(interrupted.outcome?.bodyDigest).toBe(local.bodyDigest);
      } finally {
        await interruptedStore.close();
      }
      expect(await gateway.counts()).toEqual({ dispatches: 1, effects: 1 });
      const competing = new DatabaseSync(crash.base + ".harness.sqlite");
      try {
        competing.exec("BEGIN IMMEDIATE");
        expect((await restore(shadow, "blocked")).raw).toBe(crash.raw);
      } finally {
        competing.close();
      }
      const repaired = await restore(shadow, "apply");
      expect(repaired.items).toHaveLength(3);
      expect(repaired.items.slice(0, 2)).toEqual(crash.items);
      expect(repaired.items[2]).toMatchObject({
        type: "assistant_message",
        id: "harness." + local.key,
      });
      expect(await gateway.counts()).toEqual({ dispatches: 1, effects: 1 });
      const recoveredRaw = (await restore(shadow, "reopen")).raw;
      expect(recoveredRaw.startsWith(crash.raw)).toBe(true);
      expect((await restore(shadow, "reopen")).raw).toBe(recoveredRaw);
      const resumed = await OperationJournal.open(shadow, "recover");
      expect((await resumed.get(local.key)).status).toBe("applied");
      await resumed.close();
      expect((await restore(db, "unverified")).items).toHaveLength(0);
      const installed = await restore(db, "apply");
      expect(installed.items).toHaveLength(3);
      expect(installed.items[1]).toMatchObject({
        type: "tool_call",
        name: "fixture-write",
        callId: "fixture-write",
        status: "completed",
      });
      expect(installed.items[2]).toMatchObject({
        type: "assistant_message",
        text: "harness-fixture: fixture-complete-after-effect",
      });
      expect((await restore(db, "reopen")).raw).toBe(installed.raw);
      expect(installed.items[1].detail.text).toBe(
        repaired.items[1].detail.text,
      );
      const proofMarker = async (base: string) =>
        JSON.parse(await readFile(base + ".json", "utf8")).records[1];
      const receipt = await proofMarker(repaired.base);
      const result = await proofMarker(installed.base);
      expect(receipt.toolEvidence).toBe("receipt_only");
      expect(result.toolEvidence).toBe("portable_result");
      expect(receipt.digest).not.toBe(result.digest);
      store = await OperationJournal.open(db, "recover");
      const recovered = await store.get(local.key);
      expect(recovered.status).toBe("applied");
      expect(recovered.outcome?.turnId).toBe(before.turnId);
      expect(
        recovered.outcome?.events.some((e) => e.eventType === "tool_call"),
      ).toBe(true);
      expect(recovered.outcome?.events.at(-1)?.eventType).toBe(
        "turn_completed",
      );
      await expect(bind().submit(request)).rejects.toThrow("use reconcile");
      expect(posts).toBe(1);
      expect(await gateway.counts()).toEqual({ dispatches: 1, effects: 1 });
    } finally {
      relay.stop(true);
      await gateway.done();
      await store.close();
      await rm(dir, { recursive: true, force: true, maxRetries: 3 });
    }
  },
  240000,
);
