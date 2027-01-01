import { describe, expect, test } from "bun:test";
import { mkdtemp } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { OperationJournal } from "../server/operation-journal.js";

const intent = {
  agentId: "agent-a",
  conversationId: "conversation-a",
  workspace: "fixture-workspace-a",
  targetId: "target-a",
  generation: 3,
  clientMessageId: "message-a",
  body: "same text",
} as const;

async function journal() {
  const dir = await mkdtemp(join(tmpdir(), "astrlink-intents-"));
  return { dir, store: await OperationJournal.open(dir, "provision") };
}

describe("durable operation intent contract", () => {
  test("reserves before dispatch and restores the frozen scope and key", async () => {
    const { dir, store } = await journal();
    const operation = await store.reserve(intent);
    expect(operation.status).toBe("reserved");
    expect(operation.key).toMatch(/^[A-Za-z0-9_-]+$/);
    expect(operation.generation).toBe(3);
    await store.close();

    const reopened = await OperationJournal.open(dir, "recover");
    const same = await reopened.reserve(intent);
    expect(same.key).toBe(operation.key);
    expect(same.generation).toBe(3);
    expect(same.status).toBe("reserved");
    const afterReopen = await reopened.reserve({ ...intent, generation: 4 });
    expect(afterReopen.key).toBe(operation.key);
    expect(afterReopen.generation).toBe(3);
    await reopened.close();
  });

  test("same identifier with different semantic body conflicts", async () => {
    const { store } = await journal();
    await store.reserve(intent);
    await expect(
      store.reserve({ ...intent, body: "changed text" }),
    ).rejects.toThrow("IDEMPOTENCY_CONFLICT");
    await store.close();
  });

  test("same text with a new message ID creates a distinct operation", async () => {
    const { store } = await journal();
    const first = await store.reserve(intent);
    const second = await store.reserve({
      ...intent,
      clientMessageId: "message-b",
    });
    expect(second.key).not.toBe(first.key);
    await store.close();
  });

  test("concurrent reservations share one durable key", async () => {
    const { dir, store } = await journal();
    const concurrent = await Promise.all(
      Array.from({ length: 8 }, () => store.reserve(intent)),
    );
    expect(new Set(concurrent.map((operation) => operation.key)).size).toBe(1);
    await store.close();
    const reopened = await OperationJournal.open(dir, "recover");
    expect((await reopened.reserve(intent)).key).toBe(concurrent[0]!.key);
    await reopened.close();
  });

  test("agent, conversation, target and workspace scopes do not alias", async () => {
    const { store } = await journal();
    const operations = await Promise.all([
      store.reserve(intent),
      store.reserve({ ...intent, agentId: "agent-b" }),
      store.reserve({ ...intent, conversationId: "conversation-b" }),
      store.reserve({ ...intent, targetId: "target-b" }),
      store.reserve({ ...intent, workspace: "fixture-workspace-b" }),
    ]);
    expect(new Set(operations.map((operation) => operation.key)).size).toBe(
      operations.length,
    );
    await store.close();
  });

  test("uncertain operation survives reopen and blocks redispatch", async () => {
    const { dir, store } = await journal();
    const operation = await store.reserve(intent);
    await store.markUncertain(operation.key);
    await store.close();
    const reopened = await OperationJournal.open(dir, "recover");
    expect(await reopened.get(operation.key)).toMatchObject({
      status: "uncertain",
      generation: 3,
    });
    await expect(reopened.assertDispatchAllowed(operation.key)).rejects.toThrow(
      "RECONCILIATION_REQUIRED",
    );
    await reopened.close();
  });

  test("missing or untrusted reconciliation does not unlock an uncertain operation", async () => {
    const { store } = await journal();
    const operation = await store.reserve(intent);
    await store.markUncertain(operation.key);
    await expect(
      store.markReconciled(operation.key, { status: "unknown" }),
    ).rejects.toThrow("RECONCILIATION_REQUIRED");
    await expect(store.assertDispatchAllowed(operation.key)).rejects.toThrow(
      "RECONCILIATION_REQUIRED",
    );
    await store.close();
  });
});

describe("remote anchor and durable terminal application", () => {
  const anchor = {
    agentId: intent.agentId,
    conversationId: intent.conversationId,
    workspace: intent.workspace,
    targetId: intent.targetId,
    sessionId: "session-1",
    checkpoint: 1,
  } as const;
  const outcomeFor = (key: string, bodyDigest: string) => ({
    sessionId: "session-1",
    idempotencyKey: key,
    bodyDigest,
    turnId: "turn-1",
    checkpoint: 2,
    cursor: "11",
    status: "completed" as const,
    events: [
      { id: "10", eventType: "tool_call", data: { turnId: "turn-1" } },
      { id: "11", eventType: "turn_completed", data: { turnId: "turn-1" } },
    ],
  });

  test("anchor must bind the same operation scope and cannot itself authorize dispatch", async () => {
    const { store } = await journal();
    const operation = await store.reserve(intent);
    for (const invalid of [
      undefined,
      { ...anchor, agentId: "other" },
      { ...anchor, conversationId: "other" },
      { ...anchor, workspace: "other" },
      { ...anchor, targetId: "other" },
      { ...anchor, sessionId: "" },
      { ...anchor, checkpoint: "" },
    ]) {
      await expect(
        store.prepareClaim(operation.key, invalid as never),
      ).rejects.toThrow();
    }
    await store.prepareClaim(operation.key, anchor);
    expect((await store.get(operation.key)).status).toBe("prepared");
    await expect(store.claimDispatch(operation.key)).rejects.toThrow(
      "RECONCILIATION_REQUIRED",
    );
    await store.close();
  });

  test("valid terminal result survives restart pending apply and replay is idempotent", async () => {
    const { dir, store } = await journal();
    const operation = await store.reserve(intent);
    await store.prepareClaim(operation.key, anchor);
    const terminal = outcomeFor(operation.key, operation.bodyDigest);
    await store.recordOutcome(operation.key, terminal);
    expect((await store.get(operation.key)).status).toBe("pending_apply");
    await store.close();
    const reopened = await OperationJournal.open(dir, "recover");
    expect(await reopened.get(operation.key)).toMatchObject({
      status: "pending_apply",
      outcome: terminal,
    });
    await expect(reopened.claimDispatch(operation.key)).rejects.toThrow(
      "RECONCILIATION_REQUIRED",
    );
    await expect(reopened.markApplied(operation.key, ["10"])).rejects.toThrow();
    await reopened.markApplied(operation.key, ["10", "11"]);
    expect((await reopened.get(operation.key)).status).toBe("applied");
    await reopened.markApplied(operation.key, ["10", "11"]);
    expect((await reopened.get(operation.key)).status).toBe("applied");
    await reopened.close();
  });

  test("mismatched, incomplete, duplicated or nonterminal result is rejected", async () => {
    const { store } = await journal();
    const operation = await store.reserve(intent);
    await store.prepareClaim(operation.key, anchor);
    const terminal = outcomeFor(operation.key, operation.bodyDigest);
    const invalid = [
      { ...terminal, sessionId: "other" },
      { ...terminal, idempotencyKey: "other" },
      { ...terminal, bodyDigest: "0".repeat(64) },
      { ...terminal, checkpoint: 1 },
      { ...terminal, turnId: "other" },
      { ...terminal, cursor: "12" },
      { ...terminal, status: "unknown" },
      { ...terminal, events: [] },
      {
        ...terminal,
        events: [terminal.events[0], { ...terminal.events[1], id: "10" }],
      },
      { ...terminal, events: [terminal.events[0]] },
    ];
    for (const value of invalid)
      await expect(
        store.recordOutcome(operation.key, value as never),
      ).rejects.toThrow();
    expect((await store.get(operation.key)).status).toBe("prepared");
    await expect(store.assertDispatchAllowed(operation.key)).rejects.toThrow(
      "RECONCILIATION_REQUIRED",
    );
    await store.close();
  });
});
