import { expect, test } from "bun:test";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { isAbsolute, join } from "node:path";
import { HarnessClient } from "../server/harness-client.js";
import { OperationJournal } from "../server/operation-journal.js";

const fixture = process.env.PASEO_HARNESS_FIXTURE;
type Operation = Awaited<ReturnType<OperationJournal["get"]>>;
type Bootstrap = {
  baseUrl: string;
  sessionId: string;
  token: string;
  otherToken: string;
};

async function bootstrap(
  stdout: ReadableStream<Uint8Array>,
): Promise<Bootstrap> {
  const reader = stdout.getReader();
  const decoder = new TextDecoder();
  let line = "";
  try {
    while (!line.includes("\n")) {
      const chunk = await reader.read();
      if (chunk.done || line.length > 8192)
        throw new Error("Missing fixture metadata");
      line += decoder.decode(chunk.value, { stream: true });
    }
    const meta: Bootstrap = JSON.parse(line.split("\n")[0]);
    if (
      !/^http:\/\/127\.0\.0\.1:\d+$/.test(meta.baseUrl) ||
      meta.sessionId !== "paseo-local-tracer" ||
      !meta.token ||
      !meta.otherToken ||
      meta.token === meta.otherToken
    )
      throw new Error("Invalid fixture binding");
    return meta;
  } finally {
    reader.releaseLock();
  }
}

test.skipIf(!fixture)(
  "device rotation after a lost ACK recovers one Harness effect under the same identity",
  async () => {
    if (!fixture || !isAbsolute(fixture))
      throw new Error("Expected an absolute fixture path");
    const root = await mkdtemp(join(tmpdir(), "paseo-rotation-"));
    const db = join(root, "client");
    const proc = Bun.spawn(
      [process.execPath, fixture, join(root, "remote"), "--device-rotation"],
      {
        stdout: "pipe",
        stderr: "ignore",
        windowsHide: true,
        timeout: 60000,
        env: {
          PATH: process.env.PATH,
          SystemRoot: process.env.SystemRoot,
          TEMP: root,
          HOME: root,
          USERPROFILE: root,
        },
      },
    );
    let relay: ReturnType<typeof Bun.serve> | undefined;
    let store: OperationJournal | undefined;
    try {
      const {
        baseUrl,
        token: first,
        otherToken,
        sessionId,
      } = await bootstrap(proc.stdout);
      const deviceId = "local-paseo-tracer";
      const scope = {
        agentId: "agent",
        conversationId: "conversation",
        targetId: "harness",
        workspace: root,
        generation: 1,
      };
      const intent = {
        ...scope,
        body: "fixture-complete-after-effect",
        clientMessageId: "message-1",
      };
      const session = "/sessions/" + sessionId;
      const request = (token: string, path: string, method = "GET") =>
        fetch(baseUrl + path, {
          method,
          headers: { authorization: "Bearer " + token },
          signal: AbortSignal.timeout(5000),
          redirect: "error",
        });
      const counts = async (token: string) => {
        const res = await request(token, "/_fixture/receipts");
        if (!res.ok) throw new Error("Missing independent receipts");
        return res.json() as Promise<{ dispatches: number; effects: number }>;
      };
      const once = { dispatches: 1, effects: 1 };
      const calls: string[] = [];
      let dropped = false;
      let turnId = "";
      // Suppress the 202 only after the runtime fsyncs its independent effect.
      relay = Bun.serve({
        hostname: "127.0.0.1",
        port: 0,
        async fetch(req) {
          const path = new URL(req.url).pathname;
          calls.push(req.method + " " + path);
          const headers = new Headers(req.headers);
          headers.delete("host");
          headers.delete("content-length");
          const res = await fetch(baseUrl + path, {
            method: req.method,
            headers,
            redirect: "error",
            signal: AbortSignal.timeout(5000),
            ...(req.method === "POST" ? { body: await req.text() } : {}),
          });
          if (req.method !== "POST" || res.status !== 202) return res;
          turnId = ((await res.json()) as { turnId: string }).turnId;
          const deadline = Date.now() + 8000;
          while (Date.now() < deadline) {
            if ((await counts(first)).effects === 1) {
              dropped = true;
              break;
            }
            await Bun.sleep(25);
          }
          return new Response(null, { status: 502 });
        },
      });
      const pin = { ...scope, deviceId, sessionId, baseUrl: relay.url.origin };
      store = await OperationJournal.open(db, "provision");
      const initial = new HarnessClient(
        store,
        { ...pin, token: first },
        async (grant) =>
          grant.clientMessageId === intent.clientMessageId &&
          grant.checkpoint === 0,
      );
      const op = await initial.submit(intent, { recoverOnOpen: true });
      expect(dropped).toBe(true);
      expect(turnId).toBeTruthy();
      expect(op.status).toBe("uncertain");
      expect(op.external).toBeUndefined();
      expect(await counts(first)).toEqual(once);
      const lookup = session + "/turns/" + op.key;
      const rotate = await request(first, "/_fixture/rotate", "POST");
      expect(rotate.status).toBe(200);
      const replacement = (await rotate.json()) as {
        deviceId: string;
        sessionId: string;
        token: string;
      };
      expect(replacement.deviceId).toBe(deviceId);
      expect(replacement.sessionId).toBe(sessionId);
      const renewed: string = replacement.token;
      expect(
        typeof renewed === "string" &&
          !!renewed &&
          renewed !== first &&
          renewed !== otherToken,
      ).toBe(true);
      expect((await request(first, lookup)).status).toBe(403);
      expect((await request(otherToken, lookup)).status).toBe(404);
      expect((await request(renewed, "/_fixture/release", "POST")).status).toBe(
        204,
      );

      await store.close();
      store = await OperationJournal.open(db, "recover");
      const applied: string[] = [];
      const apply = async (record: Operation) => {
        const outcome = record.outcome!;
        expect(outcome.turnId).toBe(turnId);
        expect(outcome.status).toBe("completed");
        expect(outcome.checkpoint).toBe(1);
        expect(
          outcome.events.filter((e) => e.eventType === "tool_call"),
        ).toHaveLength(1);
        expect(
          outcome.events.filter((e) => e.eventType === "text_delta"),
        ).toMatchObject([
          { data: { text: "harness-fixture: " + intent.body } },
        ]);
        applied.push(record.key);
        return {
          key: record.key,
          turnId: outcome.turnId,
          bodyDigest: record.bodyDigest,
          eventIds: outcome.events.map((e) => e.id),
        };
      };
      const wrong = new HarnessClient(store, {
        ...pin,
        deviceId: "other-fixture-device",
        token: otherToken,
      });
      await expect(wrong.reconcile(op.key, apply)).rejects.toThrow(
        "invalid recovery scope",
      );
      for (const token of [first, otherToken]) {
        const denied = new HarnessClient(store, { ...pin, token });
        await expect(denied.reconcile(op.key, apply)).rejects.toThrow(
          "terminal unavailable",
        );
      }
      expect(applied).toHaveLength(0);
      expect((await store.get(op.key)).status).toBe("uncertain");
      const client = new HarnessClient(
        store,
        { ...pin, token: renewed },
        async () => true,
      );
      const start = calls.length;
      const result = await client.reconcile(op.key, apply);
      expect(calls.slice(start)).toEqual(["GET " + lookup]);
      expect(result.status).toBe("applied");
      expect(result.scope).toEqual(op.scope);
      expect(result.generation).toBe(op.generation);
      expect(result.anchor).toEqual(op.anchor);
      expect(result.bodyDigest).toBe(op.bodyDigest);
      expect(result.deviceId).toBe(deviceId);
      expect(result.pendingBody).toBeUndefined();
      await expect(client.submit(intent)).rejects.toThrow("use reconcile");
      await expect(
        client.submit({ ...intent, body: "different" }),
      ).rejects.toThrow("IDEMPOTENCY_CONFLICT");
      await client.reconcile(op.key, apply);
      expect(applied).toEqual([op.key]);
      expect(calls.filter((c) => c.startsWith("POST "))).toEqual([
        "POST " + session + "/turns",
      ]);
      expect(await counts(renewed)).toEqual(once);
      await store.close();
      store = undefined;
      const disk = await readFile(join(db, "operations.sqlite"));
      expect(
        [first, otherToken, renewed].some((value) => disk.includes(value)),
      ).toBe(false);
    } finally {
      relay?.stop(true);
      if (proc.exitCode === null) proc.kill();
      await proc.exited;
      await store?.close();
      await rm(root, { recursive: true, force: true, maxRetries: 3 });
    }
  },
  75000,
);
