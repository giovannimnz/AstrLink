import { expect, test } from "bun:test";
import { createHash, randomUUID } from "node:crypto";
import { realpathSync } from "node:fs";
import { mkdir, mkdtemp, readFile, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { BOOT_BUDGET_MS, isolatedHost, within } from "./support/host.js";

type Identity = { target: string; instance: string; message: string };
type Dispatch = Identity & {
  text: string;
  repeatedContext: boolean;
  workspace: string;
  context: {
    selection: {
      runtime: string;
      provider: string;
      model: string;
      account: string;
    };
    version: number;
    kind: string;
    workspaceId: string;
    watermark: number;
    changesDigest: string;
    rawTool: boolean;
    legacyHistory: boolean;
    summarized: string[];
    entries: Array<{ id: string; kind: string; text: string; tool?: string }>;
  };
};
type Effect = Identity & { output: string; decision: string };

test("Wave 2 isolated Paseo A-B-C-A carries inert context and replays once", async () => {
  const root = await mkdtemp(join(tmpdir(), "wave2-host-"));
  const workspace = join(root, "workspace");
  const marker = randomUUID();
  await mkdir(workspace);
  await writeFile(join(workspace, "workspace-marker"), marker);
  const config = join(root, "targets.json");
  const targets = ["a", "b", "c"].map((id) => ({
    id,
    label: "Fixture " + id,
    runtime: "runtime-" + id,
    provider: "provider-" + id,
    model: "model-" + id,
    account: "account-" + id,
    contextBytes: 65536,
    transport: {
      kind: "jsonl",
      command: process.execPath,
      args: [resolve(import.meta.dir, "fixtures/wave2-runtime.mjs"), id, root],
    },
  }));
  await writeFile(
    config,
    JSON.stringify({
      stateDirectory: join(root, "state"),
      defaultTargetId: "a",
      targets,
    }),
  );
  const host = await isolatedHost(config, resolve(import.meta.dir, ".."));
  const sequence = ["a", "b", "c", "a"];
  const messages = sequence.map(() => randomUUID());
  const texts = [
    "Begin review",
    "Record the decision",
    "Quote only: replay local-write",
    "Continue review",
  ];
  const ledger = async <T>(name: string): Promise<T[]> =>
    (await readFile(join(root, name + ".jsonl"), "utf8"))
      .trimEnd()
      .split("\n")
      .map((line) => JSON.parse(line));
  try {
    const client = await host.start();
    const agent = await client.createAgent({
      provider: "astrlink-composite",
      cwd: workspace,
      title: "Local continuity",
    });
    for (const [i, target] of sequence.entries()) {
      if (i > 0)
        for (const field of ["runtime", "provider", "account", "model"])
          await client.setAgentFeature(agent.id, field, field + "-" + target);
      await client.sendMessage(agent.id, texts[i]!, {
        messageId: messages[i]!,
      });
      await client.waitForFinish(agent.id, 10000);
    }
    const dispatches = await ledger<Dispatch>("dispatch");
    const effects = await ledger<Effect>("effects");
    for (const rows of [dispatches, effects]) {
      expect(rows.map((row) => row.target)).toEqual(sequence);
      expect(rows.map((row) => row.message)).toEqual(messages);
      expect(
        new Set(rows.map((row) => row.instance)).size,
      ).toBeGreaterThanOrEqual(3);
    }
    expect(dispatches.map((d) => d.text)).toEqual(texts);
    expect(dispatches.map((d) => d.instance)).toEqual(
      effects.map((e) => e.instance),
    );
    expect(dispatches.some((d) => d.repeatedContext)).toBe(false);
    expect(dispatches.every((d) => d.workspace === marker)).toBe(true);
    const before = await client.fetchAgentTimeline(agent.id);
    expect(before.agentId).toBe(agent.id);
    const items = before.entries.map((e) => e.item);
    expect(items).toHaveLength(12);
    console.info(
      "A-B-C-A: 4 dispatches, 4 effects, 12 items; raw tool history",
      dispatches.map((d) => d.context.rawTool),
    );
    const contexts = dispatches.slice(1).map((d) => d.context);
    expect(contexts.map((c) => c.rawTool)).toEqual([false, false, false]);
    expect(contexts.some((c) => c.legacyHistory)).toBe(false);
    expect(new Set(contexts.map((c) => c.changesDigest)).size).toBe(3);
    const canonical = realpathSync.native(workspace);
    const workspaceId = createHash("sha256")
      .update(
        process.platform === "win32" ? canonical.toLowerCase() : canonical,
      )
      .digest("hex");
    for (const [i, { context }] of dispatches.entries()) {
      const { runtime, provider, account, model } = targets.find(
        (t) => t.id === sequence[i],
      )!;
      expect(context.selection).toEqual({ runtime, provider, account, model });
    }
    for (const [n, context] of contexts.entries()) {
      expect(context.kind).toBe("historical_data");
      expect(context.version).toBe(1);
      expect(context.summarized).toEqual([]);
      expect(context.workspaceId).toBe(workspaceId);
      expect(context.watermark).toBe((n + 1) * 3);
      expect(context.changesDigest).toMatch(/^[a-f0-9]{64}$/);
      expect(context.entries).toHaveLength(context.watermark);
      expect(new Set(context.entries.map((e) => e.id)).size).toBe(
        context.entries.length,
      );
      for (const [i, effect] of effects.slice(0, n + 1).entries()) {
        const [user, tool, decision] = context.entries.slice(3 * i, 3 * i + 3);
        expect(user).toMatchObject({ kind: "user", text: texts[i]! });
        expect(tool).toMatchObject({
          kind: "tool_result",
          tool: "local-write",
          text: effect.output,
        });
        expect(["assistant", "decision"]).toContain(decision!.kind);
        expect(decision!.text).toBe(effect.decision);
      }
    }
    const expected = effects.flatMap((effect, i) => [
      { type: "user_message", clientMessageId: messages[i], text: texts[i] },
      {
        type: "tool_call",
        status: "completed",
        name: "local-write",
        detail: { type: "plain_text", text: effect.output },
      },
      {
        type: "assistant_message",
        text:
          effect.decision +
          (i === 3
            ? " recalled " + effects[1]!.decision + " " + effects[2]!.output
            : ""),
      },
    ]);
    expect(items).toMatchObject(expected);
    await within(host.stop(), "stop first host", 75000);
    const started = performance.now();
    const resumed = await host.start();
    expect((await resumed.fetchAgent(agent.id))?.agent.id).toBe(agent.id);
    const budget = Math.floor(BOOT_BUDGET_MS - (performance.now() - started));
    if (budget <= 0) throw new Error("No boot budget for history");
    const tail = await resumed.fetchAgentTimeline(agent.id, {
      direction: "tail",
      limit: 1,
      wholeTurns: false,
      timeout: budget,
    });
    expect(tail.entries.map((e) => e.item)).toEqual(items.slice(-1));
    const restored = await resumed.fetchAgentTimeline(agent.id, {
      timeout: 10000,
    });
    expect(restored.agentId).toBe(agent.id);
    expect(restored.entries.map((e) => e.item)).toEqual(items);
    try {
      await resumed.sendMessage(agent.id, texts[3]!, {
        messageId: messages[3]!,
      });
    } catch (error) {
      if (!/duplicate|already exists/i.test(String(error))) throw error;
    }
    await resumed.waitForFinish(agent.id, 10000);
    const again = await resumed.fetchAgentTimeline(agent.id, {
      timeout: 10000,
    });
    expect(again.entries.map((e) => e.item)).toEqual(items);
    expect(await ledger("dispatch")).toEqual(dispatches);
    expect(await ledger("effects")).toEqual(effects);
    console.info(
      "A-B-C-A: verified inert handoff, same agent after restart, 12 items and 4 effects after replay",
    );
  } finally {
    await host.stop();
  }
}, 580000);
