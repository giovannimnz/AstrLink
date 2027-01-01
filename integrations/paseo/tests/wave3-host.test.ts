import { expect, test } from "bun:test";
import { randomUUID, createHash } from "node:crypto";
import {
  copyFile,
  cp,
  mkdir,
  mkdtemp,
  readFile,
  readdir,
  rm,
  unlink,
  writeFile,
} from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { OperationJournal } from "../server/operation-journal.js";
import { BOOT_BUDGET_MS, isolatedHost, within } from "./support/host.js";
import { startWave3Core } from "./support/wave3-core.js";

type Core = Awaited<ReturnType<typeof startWave3Core>>;
type Side = "A" | "B";
type Audit = {
  pid: number;
  stage: string;
  target?: string;
  key?: string;
  messageId?: string;
  code?: number;
  state?: string;
  turnId?: string;
  agentId?: string;
  generation?: number;
  conversationId?: string;
  clean?: boolean;
  gateway?: boolean;
  reason?: string;
};

async function inspectTree(path: string, core: Core): Promise<number> {
  let count = 0;
  for (const entry of await readdir(path, { withFileTypes: true })) {
    const name = join(path, entry.name);
    if (entry.isDirectory()) count += await inspectTree(name, core);
    else if (entry.isFile()) {
      await core.assertNoLeak(await readFile(name));
      count++;
    }
  }
  return count;
}

async function receipts(root: string): Promise<Audit[]> {
  const data = await readFile(join(root, "audit.jsonl"), "utf8");
  if (!data.trim()) return [];
  return data
    .trimEnd()
    .split("\n")
    .map((line) => JSON.parse(line));
}

async function until(check: () => Promise<boolean>, phase: string) {
  const until = performance.now() + 30000;
  do {
    if (await check()) return;
    await Bun.sleep(80);
  } while (performance.now() < until);
  throw new Error("Wave 3 deadline: " + phase);
}

function operations(root: string) {
  const db = new DatabaseSync(join(root, "operations/operations.sqlite"), {
    readOnly: true,
  });
  try {
    return db
      .prepare("SELECT record FROM operations")
      .all()
      .map(({ record }) => {
        if (typeof record !== "string") throw new Error("Missing operation");
        const op = JSON.parse(record);
        return {
          messageId: op.scope.clientMessageId,
          key: op.key,
          status: op.status,
          targetId: op.scope.targetId,
          turnId: op.outcome?.turnId,
          bodyCleared: op.pendingBody === undefined,
        };
      });
  } finally {
    db.close();
  }
}

async function provision(root: string, plugin: string, core: Core) {
  const src = resolve(import.meta.dir, "..");
  await cp(join(src, "server"), join(plugin, "server"), { recursive: true });
  for (const file of ["package.json", "paseo-plugin.json"])
    await copyFile(join(src, file), join(plugin, file));
  const entry = await readFile(
    join(import.meta.dir, "fixtures/wave3-server.ts"),
    "utf8",
  );
  // The 0.14 loader permits server modules only below server/ or shared/.
  // Relocate the unmodified factory body, adjusting its relative imports.
  const factory = await readFile(join(src, "index.server.ts"), "utf8");
  await writeFile(
    join(plugin, "server", "trusted-entry.ts"),
    factory.replaceAll('"./server/', '"./'),
  );
  await writeFile(
    join(plugin, "index.server.ts"),
    entry
      .replaceAll('"../../server/', '"./server/')
      .replaceAll('"../../index.server.js"', '"./server/trusted-entry.js"'),
  );
  for (const d of ["workspace", "runtime"]) await mkdir(join(root, d));
  await writeFile(join(root, "audit.jsonl"), "", { flag: "wx" });
  const journal = await OperationJournal.open(
    join(root, "operations"),
    "provision",
  );
  await journal.close();
  const targets = (["A", "B"] as const).map((id) => {
    const { serviceId, model, gatewayTokenRef } = core.accounts[id];
    return {
      id,
      account: String(serviceId),
      label: "Identical fixture label",
      runtime: "harness",
      provider: "openai_codex",
      model,
      contextBytes: 65536,
      gateway: { serviceId, gatewayTokenRef },
      transport: { kind: "harness" },
    };
  });
  expect(targets[0]!.account).not.toBe(targets[1]!.account);
  expect(targets[0]!.model).toBe(targets[1]!.model);
  const config = join(root, "targets.json");
  await writeFile(
    config,
    JSON.stringify({
      stateDirectory: join(root, "conversation"),
      defaultTargetId: "A",
      targets,
    }),
  );
  const host = await isolatedHost(
    config,
    plugin,
    join(root, "host-lifecycle.jsonl"),
  );
  // The bootstrap is a single-use loopback rendezvous with this test process.
  // The daemon receives synthetic server credentials in memory, never as
  // arguments, env, target values, workspace files or persisted journal data.
  async function start() {
    const nonce = randomUUID();
    let used = false;
    const { credential, ...options } = core.options;
    const boot = Bun.serve({
      hostname: "127.0.0.1",
      port: 0,
      async fetch(req) {
        if (
          used ||
          new URL(req.url).pathname !== "/once" ||
          req.method !== "POST" ||
          req.headers.get("authorization") !== "Bearer " + nonce
        )
          return new Response(null, { status: 403 });
        used = true;
        const refs = [
          options.controlTokenRef,
          ...targets.map((t) => t.gateway.gatewayTokenRef),
        ];
        const pairs = await Promise.all(
          refs.map(async (ref) => [ref, await credential(ref)]),
        );
        return Response.json(Object.fromEntries(pairs));
      },
    });
    const descriptor = join(root, "bootstrap.json");
    await writeFile(
      descriptor,
      JSON.stringify({ origin: boot.url.origin, nonce, options, targets }),
      { flag: "wx", mode: 0o600 },
    );
    try {
      const client = await host.start();
      let leak = false;
      let unreadable = false;
      const samples = { messages: 0, events: 0, timelines: 0 };
      let closed = false;
      const scan = (value: unknown) => {
        let bytes: string;
        try {
          bytes = JSON.stringify(value);
        } catch {
          unreadable = true;
          return;
        }
        try {
          core.assertNoLeak(bytes);
        } catch {
          leak = true;
        }
      };
      // 0.14's event projection excludes RPC responses. Inspect every
      // decoded message, including the actual timeline readback each boot.
      const unsubscribe = client.subscribeRawMessages((message) => {
        samples.messages++;
        if (message.type === "fetch_agent_timeline_response")
          samples.timelines++;
        scan(message);
      });
      const stopEvents = client.subscribe((event) => {
        samples.events++;
        scan(event);
      });
      return {
        client,
        loaded: () => used,
        close: async () => {
          if (closed) return samples;
          closed = true;
          unsubscribe();
          stopEvents();
          boot.stop(true);
          await unlink(descriptor);
          console.info("Wave 3 message coverage", JSON.stringify(samples));
          if (leak) throw new Error("Sensitive canary in daemon output");
          if (unreadable) throw new Error("Unreadable daemon output");
          if (!samples.messages || !samples.timelines)
            throw new Error("No timeline readback on the daemon wire");
          return samples;
        },
      };
    } catch (error) {
      boot.stop(true);
      await unlink(descriptor);
      await core.assertNoLeak(String(error));
      throw error;
    }
  }
  return { host, start };
}

test(
  "Wave 3 local daemon: refresh A, recover its lost ACK before replay, refuse revoked A and select B explicitly",
  async () => {
    const root = await mkdtemp(join(tmpdir(), "wave3-host-"));
    const core = await startWave3Core();
    const plugin = await mkdtemp(
      join(resolve(import.meta.dir, ".."), ".wave3-plugin-"),
    );
    console.info("Wave 3 isolated proof", root);
    type Start = Awaited<
      ReturnType<Awaited<ReturnType<typeof provision>>["start"]>
    >;
    let session: Start | undefined;
    let host: Awaited<ReturnType<typeof isolatedHost>> | undefined;
    let phase = "provision";
    const history: Record<string, number | boolean> = {};
    const report = async (fields: object) =>
      writeFile(
        join(root, "proof.json"),
        JSON.stringify({ phase, history, ...fields }, null, 2),
      );
    try {
      const setup = await provision(root, plugin, core);
      host = setup.host;
      const first = randomUUID(),
        refreshed = randomUUID(),
        revoked = randomUUID(),
        selected = randomUUID(),
        continued = randomUUID();
      const prompt = "Check account continuity: user mentions AstrLink";
      const refusedText = "private-denied-" + randomUUID();
      const localError = "[System Error] Prompt not admitted";
      const continuation = "Continue after restart: user mentions AstrLink";
      const textFor = (messageId: string) =>
        messageId === revoked
          ? refusedText
          : messageId === continued
            ? continuation
            : prompt;
      const a = core.accounts.A.serviceId,
        b = core.accounts.B.serviceId;
      const rows = async () => await core.observations();
      const traffic = async () =>
        (await rows())
          .filter((row) => row.kind === "http" || row.kind === "ws")
          .map((row) => ({
            serviceId: row.serviceId,
            side: row.side,
            generation: row.generation,
            accepted: row.accepted,
            clean: row.clean,
            identity: row.identity,
            bearerSide: row.bearerSide,
            subjectSide: row.subjectSide,
            preservesPrompt: row.preservesPrompt,
            previousResponseIdPresent: row.previousResponseIdPresent,
          }));
      const checkRoutes = async (sequence: Side[]) => {
        const calls = await traffic();
        expect(calls.map((c) => c.side)).toEqual(sequence);
        expect(calls.map((c) => c.serviceId)).toEqual(
          sequence.map((side) => core.accounts[side].serviceId),
        );
        expect(
          calls.every(
            (c) => c.accepted && c.clean && c.identity && c.preservesPrompt,
          ),
        ).toBe(true);
        expect(calls.map((c) => c.bearerSide)).toEqual(sequence);
        expect(calls.map((c) => c.subjectSide)).toEqual(sequence);
        expect(
          calls
            .filter((c) => c.side === "B")
            .some((c) => c.previousResponseIdPresent),
        ).toBe(false);
        const log = await receipts(root);
        expect(
          log.filter((e) => e.stage === "post").map((e) => e.target),
        ).toEqual(sequence);
        expect(
          log.filter((e) => e.stage === "core").map((e) => [e.target, e.code]),
        ).toEqual(sequence.map((s) => [s, 200]));
        expect(log.some((e) => e.stage === "adapter-error")).toBe(false);
        expect(log.some((e) => e.stage === "rejected-input-forwarded")).toBe(
          false,
        );
        const releases = log.filter((e) => e.stage === "release");
        expect(releases.length).toBe(
          log.filter((e) => e.stage === "bind").length,
        );
        expect(releases.every((e) => e.clean)).toBe(true);
        return calls;
      };
      phase = "start-A";
      session = await setup.start();
      const client = session.client;
      const agent = await client.createAgent({
        provider: "astrlink-composite",
        cwd: join(root, "workspace"),
        title: "Local accounts",
      });
      const id = agent.id;
      const timeline = async (c: typeof client) => {
        const data = await c.fetchAgentTimeline(id, { timeout: 10000 });
        await core.assertNoLeak(JSON.stringify(data));
        expect(data.agentId).toBe(id);
        return data.entries.map(({ item, timestamp }) => ({ item, timestamp }));
      };
      const snapshot = async (c: typeof client, count: number) => {
        const files = (await readdir(join(root, "conversation"))).filter(
          (name) => name.endsWith(".jsonl"),
        );
        expect(files).toHaveLength(1);
        const file = join(root, "conversation", files[0]!);
        const bytes = await readFile(file);
        core.assertNoLeak(bytes);
        expect(bytes.toString("utf8").trimEnd().split("\n").length).toBe(count);
        const live = await c.fetchAgentTimeline(id, { timeout: 10000 });
        core.assertNoLeak(JSON.stringify(live));
        if (!live.endCursor) throw new Error("No pre-restart timeline cursor");
        expect(live.agentId).toBe(id);
        return { file, bytes, cursor: live.endCursor };
      };
      const restore = async (
        c: typeof client,
        started: number,
        side: Side,
        prior: Awaited<ReturnType<typeof snapshot>>,
      ) => {
        const reopened = await c.fetchAgent(id);
        core.assertNoLeak(JSON.stringify(reopened));
        expect(reopened?.agent.id).toBe(id);
        // Reading the registry alone does not load the provider in Paseo 0.14.
        // The cold read must finish before the first retry of any message.
        const remaining = Math.floor(
          BOOT_BUDGET_MS - (performance.now() - started),
        );
        if (remaining <= 0) throw new Error("No cold restore budget");
        const tail = await c.fetchAgentTimeline(id, {
          direction: "tail",
          limit: 1,
          wholeTurns: false,
          timeout: remaining,
        });
        core.assertNoLeak(JSON.stringify(tail));
        expect(tail.agentId).toBe(id);
        expect(tail.entries.map((e) => e.item)).toMatchObject([
          { type: "assistant_message", text: "accepted " + side },
        ]);
        const visible = await timeline(c);
        if (side === "B") {
          history.afterRestore = visible.length;
          history.refusalRestored = visible.some(
            (e) =>
              e.item.type === "user_message" &&
              e.item.clientMessageId === revoked,
          );
        }
        // Live host timestamps are assigned by Paseo. On restore it uses
        // the provider's timestamps. Check those against the durable bytes.
        const bytes = await readFile(prior.file);
        core.assertNoLeak(bytes);
        expect(bytes.subarray(0, prior.bytes.length).equals(prior.bytes)).toBe(
          true,
        );
        const disk = bytes
          .toString("utf8")
          .trimEnd()
          .split("\n")
          .map((line) => JSON.parse(line));
        expect(visible.map((e) => e.timestamp)).toEqual(
          disk.map((e) => e.timestamp),
        );
        expect(tail.entries[0]!.timestamp).toBe(disk.at(-1).timestamp);
        expect(tail.entries[0]!.item).toEqual(visible.at(-1)!.item);
        const stale = await c.fetchAgentTimeline(id, {
          direction: "after",
          cursor: prior.cursor,
          timeout: 10000,
        });
        core.assertNoLeak(JSON.stringify(stale));
        expect(stale.agentId).toBe(id);
        expect(stale.staleCursor).toBe(true);
        expect(stale.reset).toBe(true);
        expect(
          stale.entries.map(({ item, timestamp }) => ({ item, timestamp })),
        ).toEqual(visible);
        return visible;
      };
      const send = async (
        c: typeof client,
        messageId: string,
        target: Side,
        expected: "completed" | "failed",
      ) => {
        await writeFile(
          join(root, "grant.json"),
          JSON.stringify({ agentId: id, messageId, target }),
        );
        try {
          await c.sendMessage(id, textFor(messageId), { messageId });
        } catch (error) {
          core.assertNoLeak(String(error));
          if (
            messageId !== revoked ||
            !/Prompt not admitted|ACCOUNT_UNAVAILABLE/i.test(String(error))
          )
            throw error;
        }
        const terminal = async () =>
          (await receipts(root)).filter(
            (e) => e.stage === "terminal" && e.messageId === messageId,
          );
        await until(
          async () => (await terminal()).length > 0,
          phase + " terminal",
        );
        expect((await terminal()).map((e) => e.state)).toEqual([expected]);
        if (expected === "completed") await c.waitForFinish(id, 10000);
      };
      const replay = async (c: typeof client, messageId: string) => {
        // Keep the authorization for this exact ID live. The oracle must not
        // succeed merely because a retry was disabled by the test fixture.
        const before = await timeline(c);
        const log = await receipts(root);
        const requests = await traffic();
        try {
          await c.sendMessage(id, textFor(messageId), { messageId });
        } catch (error) {
          core.assertNoLeak(String(error));
          if (
            !/duplicate|already exists/i.test(String(error)) &&
            !(
              messageId === revoked &&
              /Prompt not admitted|ACCOUNT_UNAVAILABLE/i.test(String(error))
            )
          )
            throw error;
        }
        await c.waitForFinish(id, 10000);
        expect(await timeline(c)).toEqual(before);
        expect(await traffic()).toEqual(requests);
        expect(
          (await receipts(root)).filter((e) => e.stage === "post"),
        ).toEqual(log.filter((e) => e.stage === "post"));
      };
      phase = "first-A";
      await send(client, first, "A", "completed");
      expect(session.loaded()).toBe(true);
      const initial = await checkRoutes(["A"]);
      const before = await timeline(client);
      expect(before).toHaveLength(2);
      expect(before.map((e) => e.item)).toMatchObject([
        { type: "user_message", clientMessageId: first, text: prompt },
        { type: "assistant_message", text: "accepted A" },
      ]);
      await replay(client, first);

      phase = "refresh-A";
      const refreshBase = (await rows()).filter(
        (r) => r.kind === "refresh",
      ).length;
      await core.expire("A");
      const marker = join(root, "runtime/lose-ack");
      await writeFile(marker, "once", { flag: "wx" });
      await send(client, refreshed, "A", "failed");
      const updated = await checkRoutes(["A", "A"]);
      expect(updated[1]!.generation).toBeGreaterThan(initial[0]!.generation);
      const refresh = (await rows())
        .filter((r) => r.kind === "refresh")
        .slice(refreshBase);
      expect(refresh.map((r) => r.serviceId)).toEqual([a]);
      expect(
        refresh[0]!.accepted && refresh[0]!.clean && refresh[0]!.identity,
      ).toBe(true);
      expect(refresh[0]!.generation).toBe(updated[1]!.generation);
      const lost = (await receipts(root)).filter((e) => e.stage === "lost-ack");
      expect(lost).toHaveLength(1);
      const key = lost[0]!.key;
      expect(
        (await receipts(root))
          .filter((e) => e.stage === "unavailable")
          .map((e) => e.key),
      ).toEqual([key]);
      expect(operations(root).find((e) => e.key === key)).toMatchObject({
        messageId: refreshed,
        status: "uncertain",
        targetId: "A",
      });
      const initialJournal = await snapshot(client, 2);
      const firstEvents = await session.close();
      session = undefined;
      await within(host.stop(), "Wave 3 first shutdown", 75000);
      await core.assertNoLeak(host.diagnostics());
      await unlink(marker);

      phase = "cold-lookup";
      const started = performance.now();
      session = await setup.start();
      const resumed = session.client;
      const cold = await restore(resumed, started, "A", initialJournal);
      expect(session.loaded()).toBe(true);
      expect(cold).toHaveLength(4);
      expect(cold.slice(0, 2).map((e) => e.item)).toEqual(
        before.map((e) => e.item),
      );
      expect(cold.slice(2).map((e) => e.item)).toMatchObject([
        { type: "user_message", clientMessageId: refreshed, text: prompt },
        { type: "assistant_message", text: "accepted A" },
      ]);
      const lookups = (await receipts(root)).filter(
        (e) => e.stage === "lookup" && e.key === key,
      );
      expect(lookups).toHaveLength(1);
      expect(lookups[0]!.pid).not.toBe(lost[0]!.pid);
      expect(operations(root).find((e) => e.key === key)).toMatchObject({
        messageId: refreshed,
        turnId: lost[0]!.turnId,
        status: "applied",
        bodyCleared: true,
      });
      await checkRoutes(["A", "A"]);
      await replay(resumed, refreshed);

      phase = "revoke-A";
      await core.revokeGateway("A");
      const settled = await readFile(initialJournal.file);
      await send(resumed, revoked, "A", "failed");
      const refused = (await receipts(root)).filter(
        (e) => e.messageId === revoked,
      );
      expect(refused).toHaveLength(1);
      expect(refused[0]).toMatchObject({
        stage: "terminal",
        state: "failed",
        reason: "ACCOUNT_UNAVAILABLE",
      });
      // Paseo 0.14 reserves the delivery before calling the provider. A
      // rejected start leaves it pending. Bind both its key and its body.
      const digest = (value: unknown) =>
        createHash("sha256").update(JSON.stringify(value)).digest("hex");
      const pendingFile = join(
        host.home,
        "agent-requests",
        digest(["send", id, revoked]) + ".json",
      );
      const pending = await readFile(pendingFile);
      core.assertNoLeak(pending);
      expect(JSON.parse(pending.toString("utf8"))).toStrictEqual({
        state: "pending",
        agentId: id,
        fingerprint: digest({
          activeTurnBehavior: "interrupt",
          prompt: refusedText,
        }),
      });
      // Refusal is local conversation history. It is neither an operation
      // reservation nor input for a handoff to a different account.
      const deniedBytes = await readFile(initialJournal.file);
      core.assertNoLeak(deniedBytes);
      expect(deniedBytes.subarray(0, settled.length).equals(settled)).toBe(
        true,
      );
      const committed = deniedBytes
        .toString("utf8")
        .trimEnd()
        .split("\n")
        .map((line) => JSON.parse(line).item);
      expect(committed).toHaveLength(6);
      expect(committed[4]).toMatchObject({
        type: "user_message",
        clientMessageId: revoked,
        text: refusedText,
      });
      expect(committed[4].messageId ?? committed[4].id).toBe(revoked);
      expect(committed[5]).toMatchObject({
        type: "assistant_message",
        text: localError,
      });
      const noticeId =
        "local-refusal-" +
        createHash("sha256").update(revoked, "utf8").digest("hex");
      expect(committed[5].id).toBe(noticeId);
      expect(committed[5].messageId ?? noticeId).toBe(noticeId);
      expect(new Set(committed.map((item) => item.id)).size).toBe(6);
      const checkLocalPair = async (count: number) => {
        const file = initialJournal.file.replace(/\.jsonl$/, ".json");
        const bytes = await readFile(file);
        core.assertNoLeak(bytes);
        const manifest = JSON.parse(bytes.toString("utf8"));
        expect(manifest.count).toBe(count);
        expect(
          manifest.records.map(
            (r: { localOnly?: string }) => r.localOnly ?? null,
          ),
        ).toEqual(
          Array.from({ length: count }, (_, i) =>
            i === 4 || i === 5 ? "account_refusal" : null,
          ),
        );
      };
      await checkLocalPair(6);
      await writeFile(
        join(root, "runtime/rejected-ids.json"),
        JSON.stringify([revoked, noticeId]),
        { flag: "wx" },
      );
      const afterRefusal = await timeline(resumed);
      history.afterRefusal = afterRefusal.length;
      history.refusalVisible = afterRefusal.some(
        (e) =>
          e.item.type === "user_message" && e.item.clientMessageId === revoked,
      );
      expect(afterRefusal.slice(0, 4)).toEqual(cold);
      expect(afterRefusal).toHaveLength(6);
      expect(afterRefusal[4]!.item).toStrictEqual({
        type: "user_message",
        messageId: revoked,
        clientMessageId: revoked,
        text: refusedText,
      });
      const liveError = afterRefusal[5]!.item;
      expect(liveError).toStrictEqual({
        type: "assistant_message",
        text: localError,
      });
      expect(Object.hasOwn(liveError, "messageId")).toBe(false);
      history.liveErrorWithoutId = true;
      await checkRoutes(["A", "A"]);
      expect(
        (await receipts(root)).some(
          (e) => e.stage === "bind" && e.target === "B",
        ),
      ).toBe(false);
      expect(operations(root).some((op) => op.messageId === revoked)).toBe(
        false,
      );

      phase = "explicit-B";
      await resumed.setAgentFeature(id, "account", String(b));
      await send(resumed, selected, "B", "completed");
      await checkRoutes(["A", "A", "B"]);
      const final = await timeline(resumed);
      history.beforeRestart = final.length;
      expect(final.slice(0, afterRefusal.length)).toEqual(afterRefusal);
      expect(final).toHaveLength(8);
      expect(final.slice(-2).map((e) => e.item)).toMatchObject([
        { type: "user_message", clientMessageId: selected, text: prompt },
        { type: "assistant_message", text: "accepted B" },
      ]);
      await replay(resumed, selected);
      await writeFile(
        join(root, "grant.json"),
        JSON.stringify({ agentId: id, messageId: first, target: "B" }),
      );
      await replay(resumed, first);
      const switchedJournal = await snapshot(resumed, 8);
      await checkLocalPair(8);
      expect(
        switchedJournal.bytes
          .subarray(0, deniedBytes.length)
          .equals(deniedBytes),
      ).toBe(true);
      expect(switchedJournal.file).toBe(initialJournal.file);
      const secondEvents = await session.close();
      session = undefined;
      await within(host.stop(), "Wave 3 second shutdown", 75000);
      await core.assertNoLeak(host.diagnostics());
      // The control plane still denies the configured default A. Rebinding a
      // conversation that already selected B must not require opening A.
      phase = "cold-B-with-revoked-default";
      const thirdStart = performance.now();
      session = await setup.start();
      const afterSwitch = session.client;
      const restoredB = await restore(
        afterSwitch,
        thirdStart,
        "B",
        switchedJournal,
      );
      // 0.14 generates a System Error without an ID on rejection. Mapping
      // restored provider history adds exactly the persisted ID to that row.
      const expectedVisible = final.map(({ item }, index) =>
        index === 5 ? { ...item, messageId: noticeId } : item,
      );
      expect(restoredB).toHaveLength(8);
      expect(restoredB.map((e) => e.item)).toStrictEqual(expectedVisible);
      await checkLocalPair(8);
      expect(session.loaded()).toBe(true);
      await checkRoutes(["A", "A", "B"]);
      for (const messageId of [first, refreshed, selected]) {
        await writeFile(
          join(root, "grant.json"),
          JSON.stringify({ agentId: id, messageId, target: "B" }),
        );
        await replay(afterSwitch, messageId);
      }
      phase = "host-refusal-retry";
      await writeFile(
        join(root, "grant.json"),
        JSON.stringify({ agentId: id, messageId: revoked, target: "B" }),
      );
      expect((await readFile(pendingFile)).equals(pending)).toBe(true);
      const rejections: Array<{ accepted: boolean; error: unknown }> = [];
      const stop = afterSwitch.subscribeRawMessages((event) => {
        if (
          event.type === "send_agent_message_response" &&
          event.payload.agentId === id
        ) {
          rejections.push({
            accepted: event.payload.accepted,
            error: event.payload.error,
          });
        }
      });
      try {
        await expect(
          afterSwitch.sendMessage(id, refusedText, { messageId: revoked }),
        ).rejects.toThrow(/^agent_request_outcome_unknown$/);
      } finally {
        stop();
      }
      expect(rejections).toStrictEqual([
        { accepted: false, error: "agent_request_outcome_unknown" },
      ]);
      expect((await readFile(pendingFile)).equals(pending)).toBe(true);
      expect(
        (await receipts(root)).filter((e) => e.messageId === revoked),
      ).toStrictEqual(refused);
      expect(await timeline(afterSwitch)).toStrictEqual(restoredB);
      await checkRoutes(["A", "A", "B"]);
      expect(
        (await readFile(switchedJournal.file)).equals(switchedJournal.bytes),
      ).toBe(true);
      phase = "continue-B-after-restore";
      await send(afterSwitch, continued, "B", "completed");
      await checkRoutes(["A", "A", "B", "B"]);
      const latest = await timeline(afterSwitch);
      expect(latest).toHaveLength(10);
      expect(latest.slice(0, 8)).toStrictEqual(restoredB);
      expect(latest.slice(8).map((e) => e.item)).toMatchObject([
        {
          type: "user_message",
          clientMessageId: continued,
          text: continuation,
        },
        { type: "assistant_message", text: "accepted B" },
      ]);
      await replay(afterSwitch, continued);
      const latestJournal = await snapshot(afterSwitch, 10);
      await checkLocalPair(10);
      expect(latestJournal.file).toBe(switchedJournal.file);
      expect(
        latestJournal.bytes
          .subarray(0, switchedJournal.bytes.length)
          .equals(switchedJournal.bytes),
      ).toBe(true);
      history.afterContinuation = latest.length;
      expect(
        operations(root)
          .map((e) => e.messageId)
          .sort(),
      ).toEqual([first, refreshed, selected, continued].sort());
      expect(
        operations(root).every((e) => e.status === "applied" && e.bodyCleared),
      ).toBe(true);
      const log = await receipts(root);
      expect(log.filter((e) => e.stage === "isolated-input")).toHaveLength(2);
      expect(
        log.some((e) => e.stage === "admitted" && e.messageId === revoked),
      ).toBe(false);
      const binds = log.filter((e) => e.stage === "bind");
      const published = log.filter((e) => e.stage === "config");
      expect(published[0]?.target).toBe("A");
      expect(published.at(-1)?.target).toBe("B");
      expect(published.every((e) => e.gateway)).toBe(true);
      expect(new Set(binds.map((e) => e.agentId))).toEqual(new Set([id]));
      expect(new Set(binds.map((e) => e.conversationId)).size).toBe(1);
      expect(new Set(binds.map((e) => e.pid)).size).toBe(3);
      expect(new Set(binds.map((e) => e.target + ":" + e.generation))).toEqual(
        new Set(["A:0", "B:1"]),
      );
      const thirdEvents = await session.close();
      session = undefined;
      await within(host.stop(), "Wave 3 third shutdown", 75000);
      await core.assertNoLeak(host.diagnostics());
      const boots = (await readFile(join(root, "host-lifecycle.jsonl"), "utf8"))
        .trimEnd()
        .split("\n")
        .map((line) => JSON.parse(line));
      expect(
        new Set(
          boots.filter((row) => row.stage === "spawn").map((row) => row.pid),
        ).size,
      ).toBe(3);
      for (const boot of [1, 2, 3]) {
        const cycle = boots.filter((row) => row.boot === boot);
        expect(cycle.map((row) => row.stage)).toEqual([
          "before-start",
          "spawn",
          "ready",
          "stop-request",
          "exit",
          "close",
          "released",
        ]);
        expect(cycle[2].owner).toBeGreaterThan(0);
        expect(cycle[4].pid).toBe(cycle[1].pid);
        expect(cycle[5].pid).toBe(cycle[1].pid);
        expect(cycle[5].at - cycle[3].at).toBeLessThan(75000);
      }
      const startup = (
        await readFile(join(root, "host-lifecycle.jsonl.startup"), "utf8")
      )
        .trimEnd()
        .split("\n")
        .map((line) => JSON.parse(line));
      for (const boot of [1, 2, 3]) {
        const stages = startup.filter((row) => row.boot === boot);
        const connected = stages.find((row) => row.stage === "connected");
        expect(connected.attempts).toBeGreaterThan(connected.unavailable);
        expect(stages.map((row) => row.stage)).toEqual(
          connected.unavailable > 0
            ? ["health", "first-503", "connected", "provider-ready"]
            : ["health", "connected", "provider-ready"],
        );
      }
      expect(
        (await receipts(root)).some(
          (row) => row.stage === "journal-close-failed",
        ),
      ).toBe(false);
      phase = "core-receipts";
      const records = await core.requestRecords();
      core.assertNoLeak(JSON.stringify(records));
      expect(records).toHaveLength(4);
      expect(new Set(records.map((r) => r.id)).size).toBe(4);
      for (const side of ["A", "B"] as const) {
        const account = core.accounts[side];
        const selectedRecords = records.filter(
          (r) => r.serviceId === account.serviceId,
        );
        expect(selectedRecords).toHaveLength(2);
        expect(
          selectedRecords.every(
            (r) =>
              r.status === "succeeded" &&
              r.selected === "client_pin" &&
              r.localAccessTokenId === account.gatewayTokenRef,
          ),
        ).toBe(true);
      }
      phase = "privacy";
      const scanned =
        (await inspectTree(root, core)) + (await inspectTree(host.home, core));
      expect(scanned).toBeGreaterThan(0);
      await checkRoutes(["A", "A", "B", "B"]);
      expect(
        (await rows())
          .filter((row) => row.kind === "refresh")
          .map((row) => row.side),
      ).toEqual(["A"]);
      phase = "verified";
      await report({
        agentStable: true,
        boots: 3,
        restoredWithRevokedDefault: true,
        staleCursorResets: 2,
        timestampsMatchJournal: true,
        items: latest.length,
        rejectedPairKeptLocal: true,
        refusedRetryBlockedByPendingHostReceipt: true,
        refreshCount: refresh.length,
        coreReceipts: records.length,
        beforeRetryLookup: true,
        replayUnchanged: true,
        revokedFallback: false,
        routes: await traffic(),
        eventSamples: [firstEvents, secondEvents, thirdEvents],
        clearedAuthorities: log.filter((e) => e.stage === "release").length,
        scanned,
      });
      console.info(
        "Wave 3 verified same conversation across restart, A refresh, denied A, explicit B",
      );
    } catch (error) {
      await report({ result: "failed" });
      await core.assertNoLeak(String(error));
      throw error;
    } finally {
      try {
        await session?.close();
      } finally {
        try {
          await host?.stop();
        } finally {
          try {
            await core.close();
          } finally {
            await rm(plugin, { recursive: true, force: true, maxRetries: 3 });
          }
        }
      }
    }
  },
  3 * (BOOT_BUDGET_MS + 75000) + 70000,
);
