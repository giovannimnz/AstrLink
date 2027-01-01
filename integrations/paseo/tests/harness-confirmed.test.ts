import { expect, test } from "bun:test";
import {
  copyFile,
  cp,
  mkdir,
  mkdtemp,
  readFile,
  rm,
  unlink,
  writeFile,
} from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { createHash, randomUUID } from "node:crypto";
import { DatabaseSync } from "node:sqlite";
import { OperationJournal } from "../server/operation-journal.js";
import { BOOT_BUDGET_MS, isolatedHost, within } from "./support/host.js";

async function waitFor(
  check: () => boolean | Promise<boolean>,
  label: string,
  timeout = 35000,
) {
  const end = Date.now() + timeout;
  do {
    if (await check()) return;
    await Bun.sleep(100);
  } while (Date.now() < end);
  throw new Error(label + " deadline");
}

test("Paseo 0.14: held 202 after effect, same agent resumes real Harness provider via GET once", async () => {
  const fixture = process.env.ASTRLINK_HARNESS_FIXTURE;
  if (!fixture || !process.env.ASTRLINK_ISOLATED_PASEO_RESOURCES)
    throw new Error("Configure isolated Paseo and local Harness fixture");
  const state = await mkdtemp(join(tmpdir(), "confirmed-"));
  console.info("Confirmed tracer directory", state);
  const entry = join(state, "targets.json");
  const root = resolve(import.meta.dir, "..");
  const plugin = await mkdtemp(join(root, ".confirmed-plugin-"));
  const stateDirectory = join(state, "conversation");
  const workspace = join(state, "workspace");
  await mkdir(workspace);
  const dir = join(state, "operations");
  const game = join(state, "gateway");
  const messageId = randomUUID();
  const text = "fixture-complete-after-effect";
  const body = JSON.stringify({ prompt: text });
  const digest = createHash("sha256").update(body).digest("hex");
  await cp(join(root, "server"), join(plugin, "server"), { recursive: true });
  for (const f of ["package.json", "paseo-plugin.json"])
    await copyFile(join(root, f), join(plugin, f));
  const contribution = await readFile(
    join(import.meta.dir, "support/harness-confirmed.ts"),
    "utf8",
  );
  await writeFile(
    join(plugin, "index.server.ts"),
    contribution.replaceAll('"../../server/', '"./server/'),
  );
  await writeFile(
    entry,
    JSON.stringify({
      stateDirectory,
      defaultTargetId: "harness",
      targets: [
        {
          id: "harness",
          label: "Harness",
          runtime: "gateway",
          provider: "fixture",
          account: "test",
          model: "local",
          contextBytes: 65536,
          transport: { kind: "harness" },
        },
      ],
    }),
  );
  const provision = await OperationJournal.open(dir, "provision");
  await provision.close();
  const host = await isolatedHost(entry, plugin);
  let phase = "initial";
  let key = "",
    turnId = "",
    agentId = "",
    durable = "";
  let posts = 0,
    aborted = false,
    sawAck = false,
    observedTool = false,
    firstUnavailable = 0,
    resumedLookups = 0,
    receiptChecks = 0,
    preclaimed = false;
  let proxy: ReturnType<typeof Bun.serve> | undefined;
  const processGateway = Bun.spawn([process.execPath, fixture, game], {
    stdout: "pipe",
    stderr: "ignore",
    windowsHide: true,
    env: {
      PATH: process.env.PATH,
      SystemRoot: process.env.SystemRoot,
      TEMP: state,
      TMP: state,
      HOME: state,
      USERPROFILE: state,
    },
  });
  const ledger = () => {
    const db = new DatabaseSync(join(dir, "operations.sqlite"), {
      readOnly: true,
    });
    try {
      const row = db
        .prepare("SELECT record FROM operations WHERE operation_key=?")
        .get(key);
      if (typeof row?.record !== "string") throw new Error("Missing claim");
      return JSON.parse(row.record);
    } finally {
      db.close();
    }
  };
  const report = async (stage: string, additional: object = {}) => {
    const stages = await readFile(join(state, "resolver.jsonl"), "utf8")
      .then((s) =>
        s
          .trim()
          .split("\n")
          .map((line) => JSON.parse(line).stage),
      )
      .catch(() => []);
    await writeFile(
      join(state, "proof.json"),
      JSON.stringify(
        {
          stage,
          phase,
          posts,
          observedTool,
          aborted,
          sawAck,
          firstUnavailable,
          resumedLookups,
          receiptChecks,
          preclaimed,
          stages,
          ...additional,
        },
        null,
        2,
      ),
    );
    console.info("Confirmed tracer", stage, phase, posts, resumedLookups);
  };
  try {
    const output = processGateway.stdout.getReader();
    let line = "";
    const decoder = new TextDecoder();
    while (!line.includes("\n")) {
      const chunk = await within(output.read(), "gateway bootstrap", 45000);
      if (chunk.done || line.length > 8192)
        throw new Error("Invalid fixture metadata");
      line += decoder.decode(chunk.value, { stream: true });
    }
    output.releaseLock();
    const { baseUrl, token, sessionId } = JSON.parse(line.split("\n")[0]) as {
      baseUrl: string;
      token: string;
      sessionId: string;
    };
    if (
      new URL(baseUrl).hostname !== "127.0.0.1" ||
      sessionId !== "paseo-local-tracer"
    )
      throw new Error("Untrusted fixture");
    const path = "/sessions/" + sessionId;
    const call = (url: string, method = "GET") =>
      fetch(baseUrl + url, {
        method,
        headers: { authorization: "Bearer " + token },
        redirect: "error",
        signal: AbortSignal.timeout(15000),
      });
    const totals = async () =>
      (await (await call("/_fixture/receipts")).json()) as {
        dispatches: number;
        effects: number;
      };
    const lookup = async () => {
      const res = await call(path + "/turns/" + key);
      if (res.status !== 200) return;
      return (await res.json()) as {
        turnId: string;
        status: string;
        bodyDigest: string;
        idempotencyKey: string;
        events: Array<{ eventType: string; data: { turnId: string } }>;
        cursor: number;
      };
    };
    proxy = Bun.serve({
      hostname: "127.0.0.1",
      port: 0,
      idleTimeout: 45,
      async fetch(req) {
        const url = new URL(req.url).pathname;
        if (req.headers.get("authorization") !== "Bearer " + token)
          return new Response(null, { status: 401 });
        if (req.method === "GET") {
          if (url === path + "/turns/" + key && key) {
            // Make the first process explicitly unable to reconcile. The reopened
            // daemon must do its own authenticated GET using the persisted key.
            if (phase === "initial") {
              firstUnavailable++;
              return new Response(null, { status: 503 });
            }
            if (req.headers.get("X-Fixture-Evidence") === "1") receiptChecks++;
            else resumedLookups++;
          } else if (url !== path && url !== "/_fixture/receipts")
            return new Response(null, { status: 404 });
          return call(url);
        }
        if (req.method !== "POST" || url !== path + "/turns")
          return new Response(null, { status: 403 });
        posts++;
        if (
          phase !== "initial" ||
          posts !== 1 ||
          (await req.text()) !== body ||
          req.headers.get("if-match") !== '"0"'
        )
          return new Response(null, { status: 409 });
        key = req.headers.get("idempotency-key") ?? "";
        const op = ledger();
        if (
          op.status !== "dispatched" ||
          op.bodyDigest !== digest ||
          op.pendingBody !== text ||
          op.scope.clientMessageId !== messageId ||
          op.scope.agentId !== agentId ||
          op.anchor.sessionId !== sessionId ||
          op.anchor.checkpoint !== 0
        )
          return new Response(null, { status: 409 });
        durable = op.scope.conversationId;
        preclaimed = true;
        const abort = new AbortController();
        const held = fetch(baseUrl + url, {
          method: "POST",
          headers: {
            authorization: "Bearer " + token,
            "Idempotency-Key": key,
            "If-Match": '"0"',
            "Content-Type": "application/json",
            "X-Fixture-Hold-Ack": "1",
          },
          body,
          redirect: "error",
          signal: abort.signal,
        }).then(
          async (result) => {
            sawAck = true;
            await result.body?.cancel();
          },
          (err) => {
            aborted = err.name === "AbortError";
          },
        );
        try {
          await waitFor(
            async () => {
              const remote = await lookup();
              if (
                !remote ||
                remote.idempotencyKey !== key ||
                remote.bodyDigest !== digest ||
                remote.status !== "in_progress" ||
                !remote.events.some(
                  (e) =>
                    e.eventType === "tool_call" &&
                    e.data.turnId === remote.turnId,
                )
              )
                return false;
              turnId = remote.turnId;
              return true;
            },
            "tool_call before ACK",
            8500,
          );
          observedTool = true;
        } finally {
          abort.abort();
          await held;
        }
        return new Response(null, { status: 502 });
      },
    });
    const running = async () => {
      const client = await host.start();
      await waitFor(
        async () =>
          (await client.listPlugins()).some(
            (p) => p.id === "astrlink-composite" && p.status === "running",
          ),
        "plugin running",
      );
      return client;
    };
    const client = await running();
    await report("ready");
    const agent = await client.createAgent({
      provider: "astrlink-composite",
      cwd: workspace,
      title: "Confirmed Harness tool effect",
    });
    agentId = agent.id;
    await writeFile(
      join(state, "binding.json"),
      JSON.stringify({ agentId, messageId, proxy: proxy.url.origin }),
      { flag: "wx" },
    );
    await client.sendMessage(agentId, text, { messageId });
    await waitFor(() => aborted && observedTool, "interrupted 202");
    expect(sawAck).toBe(false);
    expect(preclaimed).toBe(true);
    expect(await totals()).toEqual({ dispatches: 1, effects: 1 });
    expect((await call("/_fixture/release", "POST")).status).toBe(204);
    await waitFor(
      async () => (await lookup())?.status === "completed",
      "gateway completed",
    );
    await waitFor(
      () => firstUnavailable > 0 && ledger().status === "uncertain",
      "durable uncertainty",
    );
    await report("lost-ack");
    await within(host.stop(), "stop first daemon", 80000);
    phase = "resume";
    const restartAt = performance.now();
    const next = await running();
    expect((await next.fetchAgent(agentId))?.agent.id).toBe(agentId);
    await report("reopened");
    async function repeat() {
      try {
        await next.sendMessage(agentId, text, { messageId });
      } catch (error) {
        if (
          !/duplicate|already exists|reconciliation required/i.test(
            String(error),
          )
        )
          throw error;
      }
    }
    // The host may have acknowledged the message before the provider lost
    // the gateway ACK. Demand recovery before any duplicate send is attempted.
    const remaining = Math.floor(
      BOOT_BUDGET_MS - (performance.now() - restartAt),
    );
    if (remaining <= 0) throw new Error("No startup budget for restoration");
    const cold = await next.fetchAgentTimeline(agentId, {
      direction: "tail",
      wholeTurns: false,
      limit: 1,
      timeout: remaining,
    });
    expect(cold.agentId).toBe(agentId);
    expect(cold.entries.map((entry) => entry.item)).toMatchObject([
      { type: "assistant_message", text: "harness-fixture: " + text },
    ]);
    await waitFor(
      () => resumedLookups > 0 && ledger().status === "applied",
      "provider GET and durable application",
      50000,
    );
    await next.waitForFinish(agentId, 40000);
    const op = ledger();
    expect(op.pendingBody).toBeUndefined();
    expect(op.outcome.turnId).toBe(turnId);
    expect(op.outcome.bodyDigest).toBe(digest);
    expect(op.appliedEventIds).toEqual(
      op.outcome.events.map((event: { id: string }) => event.id),
    );
    const base = join(
      stateDirectory,
      createHash("sha256").update(durable).digest("hex"),
    );
    const log = await readFile(base + ".jsonl", "utf8");
    const items = log
      .trimEnd()
      .split("\n")
      .map((l) => JSON.parse(l).item);
    expect(JSON.parse(await readFile(base + ".json", "utf8")).count).toBe(3);
    expect(items.map((item) => item.type)).toEqual([
      "user_message",
      "tool_call",
      "assistant_message",
    ]);
    expect(items[0].clientMessageId).toBe(messageId);
    expect(items[1]).toMatchObject({
      name: "fixture-write",
      status: "completed",
    });
    expect(items[2]).toMatchObject({
      id: "harness." + key,
      text: "harness-fixture: " + text,
    });
    const opened = (await readFile(join(state, "resolver.jsonl"), "utf8"))
      .trimEnd()
      .split("\n")
      .map((line) => JSON.parse(line))
      .filter((row) => row.stage === "store-open");
    expect(new Set(opened.map((row) => row.pid)).size).toBe(2);
    expect(receiptChecks).toBeGreaterThan(0);
    expect(resumedLookups).toBe(1);
    const beforeReplay = await next.fetchAgentTimeline(agentId, {
      timeout: 10000,
    });
    expect(beforeReplay.agentId).toBe(agentId);
    expect(beforeReplay.entries.map((entry) => entry.item.type)).toEqual([
      "user_message",
      "tool_call",
      "assistant_message",
    ]);
    await report("applied");
    await repeat();
    await next.waitForFinish(agentId, 40000);
    const timeline = await next.fetchAgentTimeline(agentId, { timeout: 10000 });
    expect(timeline.agentId).toBe(agentId);
    const projected = timeline.entries.map((entry) => entry.item);
    expect(timeline.entries.map((e) => e.timestamp)).toEqual(
      beforeReplay.entries.map((e) => e.timestamp),
    );
    expect(projected).toEqual(beforeReplay.entries.map((entry) => entry.item));
    expect(projected).toHaveLength(3);
    expect(projected).toMatchObject([
      { type: "user_message", clientMessageId: messageId, text },
      { type: "tool_call", name: "fixture-write", status: "completed" },
      { type: "assistant_message", text: "harness-fixture: " + text },
    ]);
    const users = timeline.entries.filter(
      (e) =>
        e.item.type === "user_message" && e.item.clientMessageId === messageId,
    ).length;
    const replies = timeline.entries.filter(
      (e) =>
        e.item.type === "assistant_message" &&
        e.item.text === "harness-fixture: " + text,
    ).length;
    const effects = timeline.entries.filter(
      (e) => e.item.type === "tool_call",
    ).length;
    await report("timeline", { users, replies, effects });
    expect({ users, replies, effects }).toEqual({
      users: 1,
      replies: 1,
      effects: 1,
    });
    expect(await readFile(base + ".jsonl", "utf8")).toBe(log);
    expect(posts).toBe(1);
    const receipt = await totals();
    expect(receipt).toEqual({ dispatches: 1, effects: 1 });
    await report("verified", {
      users,
      replies,
      effects,
      receipt,
      agentStable: true,
      turnStable: true,
      distinctPluginPids: new Set(opened.map((row) => row.pid)).size,
      coldBeforeRetry: true,
      pendingBodyCleared: op.pendingBody === undefined,
      replayUnchanged: true,
      operation: op.status,
    });
  } catch (error) {
    await report("failed", {
      category: error instanceof Error ? error.name : "unknown",
      operation: key ? ledger().status : "not-claimed",
    });
    console.error(
      "Isolated plugin error categories",
      host
        .diagnostics()
        .match(
          /ERR_[A-Z_]+|Cannot find module|SyntaxError|TypeError|SQLITE_\w+|bootstrap failed|denied|unavailable/g,
        )
        ?.slice(-10),
    );
    throw error;
  } finally {
    proxy?.stop(true);
    if (processGateway.exitCode === null) processGateway.kill();
    await processGateway.exited;
    await unlink(join(game, "fixture-token")).catch(() => {});
    await host.stop();
    await rm(plugin, { force: true, recursive: true, maxRetries: 3 });
  }
}, 640000);
