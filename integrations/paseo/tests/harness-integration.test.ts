import { test, expect } from "bun:test";
import {
  mkdtemp,
  writeFile,
  readFile,
  unlink,
  copyFile,
  cp,
  rm,
  rename,
} from "node:fs/promises";
import { join, resolve } from "node:path";
import { tmpdir } from "node:os";
import { randomUUID, createHash } from "node:crypto";
import { isolatedHost, within } from "./support/host.js";

test("isolated Paseo daemon and JSONL fixture recover a missing Harness ACK across restart without a second effect", async () => {
  const entry = process.env.ASTRLINK_HARNESS_FIXTURE;
  if (!entry || !process.env.ASTRLINK_ISOLATED_PASEO_RESOURCES)
    throw new Error("Configure both isolated fixtures");
  const state = await mkdtemp(join(tmpdir(), "harness-"));
  const output = join(state, "proof.json");
  const config = join(state, "targets.json");
  const root = resolve(import.meta.dir, "..");
  const plugin = await mkdtemp(join(root, ".confirmed-plugin-"));
  for (const file of ["package.json", "paseo-plugin.json"])
    await copyFile(join(root, file), join(plugin, file));
  await cp(join(root, "server"), join(plugin, "server"), { recursive: true });
  const contribution = await readFile(
    join(import.meta.dir, "support/harness-jsonl.ts"),
    "utf8",
  );
  await writeFile(
    join(plugin, "index.server.ts"),
    contribution.replaceAll('"../../server/', '"./server/'),
  );
  const host = await isolatedHost(config, plugin);
  const persistDecision = async (
    name: string,
    decision: Record<string, unknown>,
  ) => {
    const path = join(state, name + ".json");
    const file = await import("node:fs/promises").then((fs) =>
      fs.open(path + ".tmp", "wx", 0o600),
    );
    try {
      await file.writeFile(JSON.stringify(decision));
      await file.sync();
    } finally {
      await file.close();
    }
    await rename(path + ".tmp", path);
  };
  const proc = Bun.spawn([process.execPath, entry, state], {
    stdout: "pipe",
    stderr: "ignore",
    windowsHide: true,
    env: {
      PATH: process.env.PATH,
      SystemRoot: process.env.SystemRoot,
      TEMP: process.env.TEMP,
      HOME: state,
      USERPROFILE: state,
    },
  });
  let proxy: ReturnType<typeof Bun.serve> | undefined;
  let endHold!: () => void;
  const hold = new Promise<void>((done) => {
    endHold = done;
  });
  const posts: string[] = [];
  let withheld = false;
  try {
    const reader = proc.stdout.getReader();
    let line = "";
    const decoder = new TextDecoder();
    while (!line.includes("\n")) {
      const { done, value } = await within(
        reader.read(),
        "gateway startup",
        30000,
      );
      if (done) throw new Error("Harness not running");
      line += decoder.decode(value, { stream: true });
    }
    reader.releaseLock();
    const { baseUrl, token, sessionId } = JSON.parse(line.split("\n")[0]) as {
      baseUrl: string;
      token: string;
      sessionId: string;
    };
    expect(new URL(baseUrl).hostname).toBe("127.0.0.1");
    expect(sessionId).toBe("paseo-local-tracer");
    const gateway = (path: string, init: RequestInit = {}) =>
      fetch(baseUrl + path, {
        ...init,
        headers: { authorization: "Bearer " + token, ...init.headers },
        redirect: "error",
        signal: AbortSignal.timeout(15000),
      });
    const path = "/sessions/" + sessionId;
    const first: string = randomUUID(),
      second: string = randomUUID(),
      third: string = randomUUID();
    const text = "fixture-fail-after-effect";
    const receipts = async () => (await gateway("/_fixture/receipts")).json();
    const release = async () =>
      expect(
        (await gateway("/_fixture/release", { method: "POST" })).status,
      ).toBe(204);
    async function evidence(name: string) {
      const file = join(state, name + ".json");
      const deadline = Date.now() + 50000;
      while (!(await Bun.file(file).exists())) {
        if (Date.now() > deadline) throw new Error("Missing " + name);
        await Bun.sleep(75);
      }
      const body = await readFile(file, "utf8");
      if (!body.length) throw new Error("Empty proof file " + name);
      console.info("Observed proof:", name);
      return JSON.parse(body);
    }
    proxy = Bun.serve({
      hostname: "127.0.0.1",
      port: 0,
      idleTimeout: 45,
      async fetch(req) {
        const key = req.headers.get("Idempotency-Key");
        if (
          req.method !== "POST" ||
          new URL(req.url).pathname !== "/turns" ||
          !key ||
          req.headers.get("authorization") !== "Bearer " + token ||
          ![first, second, third].includes(key)
        )
          return new Response(null, { status: 403 });
        posts.push(key);
        if (
          posts.length > 3 ||
          [first, second, third][posts.length - 1] !== key
        )
          return new Response(null, { status: 409 });
        const ack = await gateway(path + "/turns", {
          method: "POST",
          headers: {
            "Idempotency-Key": key,
            "If-Match": req.headers.get("If-Match") ?? "",
            "content-type": "application/json",
          },
          body: await req.text(),
        });
        if (key !== first) return ack;
        withheld = ack.status === 202;
        await ack.body?.cancel();
        await hold;
        return new Response(null, { status: 502 });
      },
    });
    const target = {
      id: "harness",
      runtime: "gateway",
      provider: "fixture",
      model: "local",
      account: "test",
      label: "Local fixture",
      contextBytes: 65536,
      transport: {
        kind: "jsonl",
        recoverOnOpen: true,
        command: process.execPath,
        args: [
          join(import.meta.dir, "fixtures/harness-runtime.mjs"),
          state,
          baseUrl,
          "http://127.0.0.1:" + proxy.port,
        ],
      },
    };
    await writeFile(
      config,
      JSON.stringify({
        stateDirectory: join(state, "provider"),
        defaultTargetId: "harness",
        targets: [target],
      }),
    );
    const client = await host.start();
    console.info("Harness tracer: isolated host ready");
    const plugin = (await client.listPlugins()).find(
      (p) => p.id === "astrlink-composite",
    );
    expect(plugin).toMatchObject({
      id: "astrlink-composite",
      status: "running",
    });
    const agent = await client.createAgent({
      provider: "astrlink-composite",
      cwd: state,
      title: "Harness replay test",
    });
    await client.sendMessage(agent.id, text, { messageId: first });
    const effect = await evidence("effect-1");
    expect((await evidence("intent-1")).key).toBe(first);
    const limit = Date.now() + 10000;
    while (!withheld && Date.now() < limit) await Bun.sleep(50);
    expect(withheld).toBe(true);
    expect(await receipts()).toEqual({ dispatches: 1, effects: 1 });
    console.info("Harness tracer: first effect, withheld ACK, receipts 1/1");
    await release();
    await within(host.stop(), "first host stop", 75000);
    endHold();
    console.info("Harness tracer: lost ACK after effect, first host stopped");
    const next = await host.start();
    expect((await next.fetchAgent(agent.id))?.agent.id).toBe(agent.id);
    const replay = await next.fetchAgentTimeline(agent.id);
    expect(replay.agentId).toBe(agent.id);
    expect(
      replay.entries.flatMap((e) =>
        e.item.type === "user_message" ? [e.item.clientMessageId] : [],
      ),
    ).toEqual([first]);
    try {
      await next.sendMessage(agent.id, text, { messageId: first });
    } catch (error) {
      if (
        !/duplicate|already exists|reconciliation required/i.test(String(error))
      )
        throw error;
    }
    await next.waitForFinish(agent.id, 30000);
    expect(posts).toEqual([first]);
    expect(await receipts()).toEqual({ dispatches: 1, effects: 1 });
    const send = next.sendMessage(agent.id, text, { messageId: second });
    void send.catch(() => {});
    const prior = await evidence("recovered");
    expect(prior).toMatchObject({
      key: first,
      status: "uncertain",
      turnId: effect.turnId,
      checkpoint: 1,
    });
    expect(prior.cursor).toBeGreaterThan(effect.id);
    expect(posts).toEqual([first]);
    expect(await receipts()).toEqual({ dispatches: 1, effects: 1 });
    console.info(
      "Harness tracer: recovered via GET + SSE, one dispatch, one effect",
    );
    // An explicit test-only decision to allow a distinct operation despite an uncertain outcome.
    const bodyDigest = createHash("sha256")
      .update(JSON.stringify({ prompt: text }))
      .digest("hex");
    await persistDecision("allow-new", {
      previousKey: first,
      previousTurn: prior.turnId,
      previousDigest: bodyDigest,
      nextKey: second,
      nextDigest: bodyDigest,
    });
    await send;
    const accepted = await evidence("accepted-2");
    expect(accepted.key).toBe(second);
    expect(accepted.turnId).not.toBe(prior.turnId);
    await release();
    expect(await evidence("failed-2")).toMatchObject({
      key: second,
      turnId: accepted.turnId,
      status: "uncertain",
    });
    expect(posts).toEqual([first, second]);
    expect(await receipts()).toEqual({ dispatches: 2, effects: 2 });
    await persistDecision("allow-third", {
      previousKey: second,
      previousTurn: accepted.turnId,
      nextKey: third,
      nextText: "final-success",
    });
    await next.waitForFinish(agent.id, 30000);
    await next.sendMessage(agent.id, "final-success", { messageId: third });
    await next.waitForFinish(agent.id, 30000);
    const success = await evidence("success");
    expect(success.key).toBe(third);
    expect(success.turnId).not.toBe(accepted.turnId);
    expect(posts).toEqual([first, second, third]);
    const totals = await receipts();
    expect(totals).toEqual({ dispatches: 3, effects: 2 });
    const final = await next.fetchAgentTimeline(agent.id);
    expect(final.agentId).toBe(agent.id);
    expect(
      final.entries.flatMap((e) =>
        e.item.type === "user_message" ? [e.item.clientMessageId] : [],
      ),
    ).toEqual([first, second, third]);
    const replies = final.entries.filter(
      (e) =>
        e.item.type === "assistant_message" &&
        e.item.text === "harness-fixture: final-success",
    );
    expect(replies).toHaveLength(1);
    const messages = final.entries.filter(
      (e) =>
        e.item.type === "user_message" || e.item.type === "assistant_message",
    );
    const ids = messages.flatMap((e) =>
      "messageId" in e.item && e.item.messageId ? [e.item.messageId] : [],
    );
    expect(new Set(ids).size).toBe(ids.length);
    // Host turnIds are distinct from gateway turnIds. Compare host associations only if exported.
    const last = messages.find(
      (e) => e.item.type === "user_message" && e.item.clientMessageId === third,
    );
    if (last && "turnId" in last && last.turnId && "turnId" in replies[0])
      expect(replies[0].turnId).toBe(last.turnId);
    expect(new Set([prior.turnId, accepted.turnId, success.turnId]).size).toBe(
      3,
    );
    await writeFile(
      output,
      JSON.stringify({
        agentId: agent.id,
        sessionId,
        fixture: true,
        withheld,
        prior,
        accepted,
        success,
        posts,
        totals,
      }),
    );
    console.info("Harness tracer proof", output);
  } finally {
    endHold();
    proxy?.stop(true);
    proc.kill();
    await proc.exited;
    await unlink(join(state, "fixture-token")).catch(() => {});
    await host.stop();
    await rm(plugin, { recursive: true, force: true, maxRetries: 3 });
  }
}, 580000);
