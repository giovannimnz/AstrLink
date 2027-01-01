import { expect, test } from "bun:test";
import { createHash, randomUUID } from "node:crypto";
import {
  mkdir,
  mkdtemp,
  readFile,
  rm,
  symlink,
  unlink,
  writeFile,
} from "node:fs/promises";
import { DatabaseSync } from "node:sqlite";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type {
  ProviderEvent,
  ProviderPersistence,
} from "@getpaseo/plugin/server/provider";
import { HarnessClient } from "../server/harness-client.js";
import { OperationJournal } from "../server/operation-journal.js";
import { createCompositeProvider } from "../server/provider.js";
import { CompositeSession, withWorkspaceLease } from "../server/session.js";

test("opening the same conversation after ACK loss recovers by GET without a second prompt", async () => {
  const root = await mkdtemp(join(tmpdir(), "resume-harness-"));
  const workspace = join(root, "workspace");
  const stateDirectory = join(root, "transcript");
  const db = join(root, "journal");
  const config = join(root, "targets.json");
  const previous = process.env.ASTRLINK_PASEO_CONFIG;
  const agentId = "agent-1";
  const deviceId = "device-1";
  const sessionId = "gateway-1";
  const messageId = randomUUID();
  const turnId = randomUUID();
  const token = randomUUID();
  const text = "Recover this message";
  const reply = "Recovered";
  const body = JSON.stringify({ prompt: text });
  const bodyDigest = createHash("sha256").update(body).digest("hex");
  const session = "/sessions/" + sessionId;
  let key = "";
  let posts = 0;
  let unavailable = 0;
  let recovered = 0;
  let online = false;
  const gateway = Bun.serve({
    hostname: "127.0.0.1",
    port: 0,
    async fetch(req) {
      const path = new URL(req.url).pathname;
      if (req.headers.get("authorization") !== "Bearer " + token)
        return new Response(null, { status: 401 });
      if (req.method === "GET" && path === session)
        return Response.json({
          sessionId,
          status: "active",
          checkpoint: key ? 1 : 0,
        });
      if (req.method === "POST") {
        posts++;
        if (
          key ||
          path !== session + "/turns" ||
          req.headers.get("if-match") !== '"0"' ||
          (await req.text()) !== body
        )
          return new Response(null, { status: 409 });
        key = req.headers.get("idempotency-key") ?? "";
        return new Response(null, { status: 502 });
      }
      if (req.method !== "GET" || !key || path !== session + "/turns/" + key)
        return new Response(null, { status: 404 });
      if (!online) {
        unavailable++;
        return new Response(null, { status: 503 });
      }
      recovered++;
      return Response.json({
        turnId,
        status: "completed",
        idempotencyKey: key,
        bodyDigest,
        checkpoint: 1,
        cursor: 3,
        events: [
          {
            id: 1,
            eventType: "turn_started",
            data: { turnId, deviceId, idempotencyKey: key },
          },
          { id: 2, eventType: "text_delta", data: { turnId, text: reply } },
          {
            id: 3,
            eventType: "turn_completed",
            data: { turnId, finishReason: "stop" },
          },
        ],
      });
    },
  });
  let persistence: ProviderPersistence | undefined;
  const visit = async (transport: string, first: boolean) => {
    const events: ProviderEvent[] = [];
    const store = await OperationJournal.open(
      db,
      first ? "provision" : "recover",
    );
    try {
      const connection = await createCompositeProvider({
        harness: async (scope) => ({
          store,
          client: new HarnessClient(
            store,
            {
              ...scope,
              sessionId,
              deviceId,
              token,
              baseUrl: gateway.url.origin,
            },
            async (grant) =>
              first &&
              grant.agentId === agentId &&
              grant.workspace === workspace &&
              grant.targetId === "harness" &&
              grant.generation === 0 &&
              grant.clientMessageId === messageId &&
              grant.bodyDigest === bodyDigest &&
              grant.checkpoint === 0,
          ),
        }),
      }).connect({
        versions: [1],
        capabilities: [
          "prompt.message",
          "session.configure",
          "session.persistence",
        ],
      });
      try {
        let ready!: () => void;
        let finished!: () => void;
        const opened = new Promise<void>((resolve) => {
          ready = resolve;
        });
        const terminal = new Promise<void>((resolve) => {
          finished = resolve;
        });
        connection.onEvent((event) => {
          events.push(event);
          if (event.type === "session.persistence")
            persistence = event.persistence;
          if (event.type === "session.ready" || event.type === "request.failed")
            ready();
          if (event.type === "session.turn" && event.state !== "started")
            finished();
        });
        await connection.send({
          type: "session.open",
          requestId: "open-" + transport,
          sessionId: transport,
          config: {
            cwd: workspace,
            env: { PASEO_AGENT_ID: agentId },
            mcpServers: {},
            settings: {},
            persist: true,
          },
          ...(persistence ? { persistence } : {}),
          history: "replay",
        });
        await opened;
        expect(events.some((e) => e.type === "session.ready")).toBe(true);
        if (first) {
          await connection.send({
            type: "session.prompt",
            sessionId: transport,
            prompt: {
              clientMessageId: messageId,
              delivery: "auto",
              input: { type: "message", content: [{ type: "text", text }] },
            },
          });
          await terminal;
          expect(events.at(-1)).toMatchObject({
            type: "session.turn",
            state: "failed",
          });
        }
        if (!online || transport === "replayed") {
          const configured = new Promise<ProviderEvent>((resolve) => {
            connection.onEvent((event) => {
              if (
                (event.type === "request.completed" ||
                  event.type === "request.failed") &&
                event.requestId === "switch"
              )
                resolve(event);
            });
          });
          await connection.send({
            type: "session.configure",
            requestId: "switch",
            sessionId: transport,
            changes: { settings: { runtime: "other" } },
          });
          expect((await configured).type).toBe(
            online ? "request.completed" : "request.failed",
          );
          expect(persistence?.data).toMatchObject({
            generation: online ? 1 : 0,
          });
        }
      } finally {
        await connection.close();
      }
      const items = events.filter((e) => e.type === "timeline.item");
      expect(items.every((e) => e.sessionId === transport)).toBe(true);
      return {
        items: items.map((e) => e.item),
        operation: await store.get(key),
      };
    } finally {
      await store.close();
    }
  };
  try {
    await mkdir(workspace);
    await writeFile(
      config,
      JSON.stringify({
        stateDirectory,
        defaultTargetId: "harness",
        targets: [
          {
            id: "harness",
            runtime: "gateway",
            provider: "fixture",
            model: "local",
            account: "test",
            label: "Harness",
            contextBytes: 65536,
            transport: { kind: "harness" },
          },
          {
            id: "other",
            runtime: "other",
            provider: "fixture",
            model: "local",
            account: "test",
            label: "Other",
            contextBytes: 65536,
            transport: {
              kind: "jsonl",
              command: process.execPath,
              args: [join(import.meta.dir, "fixtures/runtime.mjs"), "other"],
            },
          },
        ],
      }),
    );
    process.env.ASTRLINK_PASEO_CONFIG = config;
    const initial = await visit("initial", true);
    expect(persistence).toBeDefined();
    expect(initial.operation.status).toBe("uncertain");
    expect(initial.operation.pendingBody).toBe(text);
    expect(initial.operation.external).toBeUndefined();
    expect(unavailable).toBe(1);
    expect(posts).toBe(1);
    const offline = await visit("offline", false);
    expect(offline.operation.status).toBe("uncertain");
    expect(offline.items).toHaveLength(0);
    expect(posts).toBe(1);
    online = true;
    const resumed = await visit("resumed", false);
    expect(recovered).toBe(1);
    expect(resumed.operation.scope).toEqual(initial.operation.scope);
    expect(resumed.operation.status).toBe("applied");
    expect(resumed.operation.pendingBody).toBeUndefined();
    expect(resumed.operation.outcome).toMatchObject({
      turnId,
      cursor: "3",
      bodyDigest,
    });
    expect(resumed.operation.appliedEventIds).toEqual(["1", "2", "3"]);
    expect(resumed.items).toEqual([
      { type: "user_message", id: messageId, clientMessageId: messageId, text },
      { type: "assistant_message", id: "harness." + key, text: reply },
    ]);
    const file = join(
      stateDirectory,
      createHash("sha256")
        .update(initial.operation.scope.conversationId)
        .digest("hex") + ".jsonl",
    );
    const log = await readFile(file, "utf8");
    expect(log.trimEnd().split("\n")).toHaveLength(2);
    const replay = await visit("replayed", false);
    expect(replay.items).toEqual(resumed.items);
    expect(await readFile(file, "utf8")).toBe(log);
    expect(posts).toBe(1);
  } finally {
    gateway.stop(true);
    if (previous === undefined) delete process.env.ASTRLINK_PASEO_CONFIG;
    else process.env.ASTRLINK_PASEO_CONFIG = previous;
    await rm(root, { recursive: true, force: true, maxRetries: 3 });
  }
}, 30000);

const sha = (value: string) => createHash("sha256").update(value).digest("hex");

function completedGateway() {
  const sessionId = "gateway-test";
  const deviceId = "device-test";
  const token = randomUUID();
  const path = "/sessions/" + sessionId;
  const posts: string[] = [];
  const lookups: string[] = [];
  const server = Bun.serve({
    hostname: "127.0.0.1",
    port: 0,
    async fetch(req) {
      const url = new URL(req.url);
      if (req.headers.get("authorization") !== "Bearer " + token)
        return new Response(null, { status: 401 });
      if (req.method === "GET" && url.pathname === path)
        return Response.json({
          sessionId,
          status: "active",
          checkpoint: posts.length,
        });
      if (req.method === "POST") {
        const key = req.headers.get("idempotency-key") ?? "";
        posts.push(key);
        if (
          url.pathname !== path + "/turns" ||
          req.headers.get("if-match") !== '"' + (posts.length - 1) + '"' ||
          (await req.text()) !== JSON.stringify({ prompt: "same body" })
        )
          return new Response(null, { status: 409 });
        return Response.json(
          {
            status: "in_progress",
            turnId: "turn-" + posts.length,
            idempotencyKey: key,
            checkpoint: posts.length,
          },
          { status: 202 },
        );
      }
      const key = posts.at(-1);
      if (!key || url.pathname !== path + "/turns/" + key)
        return new Response(null, { status: 404 });
      lookups.push(key);
      const turnId = "turn-" + posts.length;
      return Response.json({
        turnId,
        status: "completed",
        idempotencyKey: key,
        checkpoint: posts.length,
        cursor: 3,
        bodyDigest: sha(JSON.stringify({ prompt: "same body" })),
        events: [
          {
            id: 1,
            eventType: "turn_started",
            data: { turnId, deviceId, idempotencyKey: key },
          },
          {
            id: 2,
            eventType: "text_delta",
            data: { turnId, text: "reply-" + posts.length },
          },
          {
            id: 3,
            eventType: "turn_completed",
            data: { turnId, finishReason: "stop" },
          },
        ],
      });
    },
  });
  return {
    posts,
    lookups,
    origin: { sessionId, deviceId, token, baseUrl: server.url.origin },
    stop: () => server.stop(true),
  };
}

// Inject faults at committed boundaries on one session instance. Each visit
// closes the real SQLite connection and opens a new one, without a daemon.
for (const fault of ["after markApplied", "after user item"] as const) {
  test(
    "workspace recovery " +
      fault +
      " requires a bound receipt before any new turn",
    async () => {
      const root = await mkdtemp(join(tmpdir(), "harness-lease-"));
      const cwd = join(root, "workspace");
      const alias = join(root, "alias");
      const stateDirectory = join(root, "transcript");
      const db = join(root, "journal");
      const filename = join(db, "operations.sqlite");
      const gateway = completedGateway();
      const messageId = randomUUID();
      const distinctId = randomUUID();
      const authorized: string[] = [];
      let faultReached = false;
      let launches = 0;
      const request = (session: CompositeSession, id: string) =>
        session.prompt({
          clientMessageId: id,
          delivery: "auto",
          input: {
            type: "message",
            content: [{ type: "text", text: "same body" }],
          },
        });
      const pending = (path = cwd) =>
        withWorkspaceLease(stateDirectory, path, async (lease) =>
          lease.pending(),
        );
      type Visit = {
        session: CompositeSession;
        events: ProviderEvent[];
        store: () => Promise<OperationJournal>;
      };
      const visit = async (
        path: string,
        inject: boolean,
        work: (v: Visit) => Promise<void>,
      ) => {
        const events: ProviderEvent[] = [];
        let journal: OperationJournal | undefined;
        const store = async () =>
          (journal ??= await OperationJournal.open(db, "recover"));
        const common = {
          provider: "fixture",
          account: "test",
          model: "local",
          contextBytes: 65536,
        };
        const session = new CompositeSession(
          randomUUID(),
          {
            cwd: path,
            env: { PASEO_AGENT_ID: "agent" },
            settings: {},
            mcpServers: {},
            persist: true,
          },
          {
            stateDirectory,
            defaultTargetId: "harness",
            targets: [
              {
                ...common,
                id: "harness",
                runtime: "gateway",
                label: "Harness",
                transport: { kind: "harness" },
              },
              {
                ...common,
                id: "other",
                runtime: "other",
                label: "Other",
                transport: {
                  kind: "jsonl",
                  command: process.execPath,
                  args: [],
                },
              },
            ],
          },
          (e) => {
            events.push(e);
            if (
              inject &&
              fault === "after user item" &&
              e.type === "timeline.item" &&
              e.item.type === "user_message"
            ) {
              faultReached = true;
              throw new Error("Interrupted after the first committed item");
            }
          },
          () => {
            launches++;
            throw new Error("Unexpected destination startup");
          },
          async (scope) => {
            const current = await store();
            return {
              store: current,
              client: new HarnessClient(
                current,
                { ...scope, ...gateway.origin },
                async (grant) => {
                  authorized.push(grant.clientMessageId);
                  return (
                    grant.clientMessageId === messageId ||
                    grant.clientMessageId === distinctId
                  );
                },
              ),
            };
          },
        );
        try {
          if (inject && fault === "after markApplied") {
            const current = await store();
            const commit = current.markApplied.bind(current);
            current.markApplied = async (...args) => {
              await commit(...args);
              faultReached = true;
              throw new Error("Interrupted before workspace release");
            };
          }
          await work({ session, events, store });
        } finally {
          await session.close();
          await journal?.close();
        }
      };
      try {
        await mkdir(cwd);
        await symlink(cwd, alias, "junction");
        await (await OperationJournal.open(db, "provision")).close();
        const before = await readFile(filename);
        let persistence!: ProviderPersistence;
        await visit(cwd, true, async ({ session, events, store }) => {
          await session.open(undefined, "replay", "initial");
          persistence = events.find(
            (e) => e.type === "session.persistence",
          )!.persistence;
          await request(session, messageId);
          expect(faultReached).toBe(true);
          expect(
            events.filter((e) => e.type === "session.turn").at(-1)?.state,
          ).toBe("failed");
          const record = await (await store()).get(gateway.posts[0]!);
          expect(record.status).toBe(
            fault === "after markApplied" ? "applied" : "pending_apply",
          );
          expect(record.appliedEventIds).toEqual(
            fault === "after markApplied" ? ["1", "2", "3"] : undefined,
          );
        });
        const key = gateway.posts[0]!;
        const held = await pending();
        expect(held).toMatchObject({
          clientMessageId: messageId,
          reservation: {
            key,
            clientMessageId: messageId,
            bodyDigest: sha(JSON.stringify({ prompt: "same body" })),
          },
        });
        const log = join(stateDirectory, sha(held!.conversationId) + ".jsonl");
        const prefix = await readFile(log, "utf8");
        const user = {
          type: "user_message" as const,
          id: messageId,
          clientMessageId: messageId,
          text: "same body",
        };
        const answer = {
          type: "assistant_message" as const,
          id: "harness." + key,
          text: "reply-1",
        };
        expect(
          prefix
            .trimEnd()
            .split("\n")
            .map((line) => JSON.parse(line).item),
        ).toEqual(fault === "after markApplied" ? [user, answer] : [user]);
        const intact = await readFile(filename);
        const rejectRestore = async () => {
          await visit(cwd, false, async ({ session, events }) => {
            await expect(
              session.open(persistence, "replay", "restore"),
            ).rejects.toThrow("RECONCILIATION_REQUIRED");
            expect(
              events.some(
                (e) => e.type === "session.ready" || e.type === "timeline.item",
              ),
            ).toBe(false);
          });
          expect(await pending()).toEqual(held);
          expect(await readFile(log, "utf8")).toBe(prefix);
          // A fresh conversation using a junction to this workspace may open
          // for reading but cannot route around the first conversation's claim.
          await visit(alias, false, async ({ session, events }) => {
            await session.open(undefined, "replay", "contender");
            await request(session, distinctId);
            expect(
              events.filter((e) => e.type === "session.turn").at(-1)?.state,
            ).toBe("failed");
            await expect(
              session.configure({ settings: { runtime: "other" } }, "switch"),
            ).rejects.toThrow("Pending workspace effect");
            expect(session.version).toBe(0);
          });
          expect(await pending(alias)).toEqual(held);
          expect(launches).toBe(0);
          expect(authorized).toEqual([messageId]);
          expect(gateway.posts).toEqual([key]);
          expect(gateway.lookups).toEqual([key]);
        };
        if (fault === "after user item") {
          // Preserve the transcript, independent reservation and gateway.
          // Lose only the operations database, then restore its old empty image.
          await unlink(filename);
          await rejectRestore();
          await writeFile(filename, before, { flag: "wx", mode: 0o600 });
          await rejectRestore();
        } else {
          const corrupt = new DatabaseSync(filename);
          try {
            const result = corrupt
              .prepare(
                "UPDATE operations SET record=json_set(record,'$.appliedEventIds',json('[\"1\",\"2\"]')) WHERE operation_key=?",
              )
              .run(key);
            expect(Number(result.changes)).toBe(1);
          } finally {
            corrupt.close();
          }
          await rejectRestore();
        }
        await writeFile(filename, intact);
        await visit(cwd, false, async ({ session, events, store }) => {
          await session.open(persistence, "replay", "recovered");
          expect(
            events.filter((e) => e.type === "timeline.item").map((e) => e.item),
          ).toEqual([user, answer]);
          expect(events.filter((e) => e.type === "session.ready")).toHaveLength(
            1,
          );
          const recovered = await readFile(log, "utf8");
          expect(recovered.startsWith(prefix)).toBe(true);
          if (fault === "after markApplied") expect(recovered).toBe(prefix);
          const receipt = await (await store()).get(key);
          expect(receipt.status).toBe("applied");
          expect(receipt.appliedEventIds).toEqual(["1", "2", "3"]);
          expect(receipt.pendingBody).toBeUndefined();
          expect(await pending(alias)).toBeUndefined();
          await request(session, messageId);
          expect(
            events.filter((e) => e.type === "session.turn").at(-1)?.state,
          ).toBe("completed");
          expect(await readFile(log, "utf8")).toBe(recovered);
          expect(authorized).toEqual([messageId]);
          expect(gateway.posts).toEqual([key]);
          expect(gateway.lookups).toEqual([key]);
          await request(session, distinctId);
          expect(
            events.filter((e) => e.type === "session.turn").at(-1)?.state,
          ).toBe("completed");
          expect(authorized).toEqual([messageId, distinctId]);
          expect(gateway.posts).toHaveLength(2);
          expect(gateway.posts[1]).not.toBe(key);
          expect(gateway.lookups).toEqual(gateway.posts);
          expect(
            events.filter((e) => e.type === "timeline.item").map((e) => e.item),
          ).toEqual([
            user,
            answer,
            { ...user, id: distinctId, clientMessageId: distinctId },
            { ...answer, id: "harness." + gateway.posts[1], text: "reply-2" },
          ]);
          expect(await pending()).toBeUndefined();
        });
      } finally {
        gateway.stop();
        await rm(root, { recursive: true, force: true, maxRetries: 3 });
      }
    },
    30000,
  );
}
