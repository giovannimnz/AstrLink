import type { ToolEvidence } from "./journal.js";
import { z } from "zod";
import { readFile, lstat } from "node:fs/promises";
import { DatabaseSync } from "node:sqlite";
import { isDeepStrictEqual } from "node:util";
import {
  ProviderEventSchema,
  type ProviderTimelineItem,
} from "@getpaseo/plugin/server/provider";
import { identifier } from "./contracts.js";
import { checkpointSchema as manifestSchema } from "./journal.js";
import { type HarnessClient, UnresolvedHarnessTurn } from "./harness-client.js";
import type { OperationJournal } from "./operation-journal.js";

type Intent = Parameters<OperationJournal["reserve"]>[0];
type Scope = Omit<Intent, "body" | "clientMessageId">;
type Operation = Awaited<ReturnType<OperationJournal["get"]>>;
export type HarnessResolver = (scope: Readonly<Scope>) => Promise<{
  store: OperationJournal;
  client: HarnessClient;
  // Read-only receipt verification. This hook must never invoke a tool.
  verifyEffect?: (
    proof: Readonly<{
      key: string;
      bodyDigest: string;
      turnId: string;
      eventId: string;
      toolCallId: string;
      name: string;
    }>,
  ) => Promise<boolean | Readonly<{ verified: true; portableText: string }>>;
}>;

function block(): never {
  throw new Error("RECONCILIATION_REQUIRED: conversation receipt unavailable");
}

// Compare the committed manifest AND the physical tail. A partial append must
// not be hidden by the resume code's slice(0, manifest.count).
async function verifyTranscript(
  base: string,
  scope: Scope,
  items: ProviderTimelineItem[],
  evidence?: ReadonlyMap<string, ToolEvidence>,
) {
  const manifest = manifestSchema.parse(
    JSON.parse(await readFile(base + ".json", "utf8")),
  );
  if (
    manifest.sessionId !== scope.conversationId ||
    manifest.agentId !== scope.agentId ||
    manifest.cwd !== scope.workspace ||
    manifest.targetId !== scope.targetId ||
    manifest.generation !== scope.generation ||
    manifest.count !== items.length
  )
    block();
  const lines = (await readFile(base + ".jsonl", "utf8")).split("\n");
  if (lines.pop() !== "" || lines.length !== manifest.count) block();
  for (const [n, line] of lines.entries()) {
    const event = ProviderEventSchema.parse(JSON.parse(line));
    if (
      event.type !== "timeline.item" ||
      event.sessionId !== scope.conversationId ||
      !isDeepStrictEqual(event.item, items[n]) ||
      (evidence?.has(event.item.id) &&
        manifest.version === 2 &&
        (manifest.records[n]?.toolEvidence ?? "receipt_only") !==
          evidence.get(event.item.id))
    )
      block();
  }
}

// Hold a separate SQLite writer lock across asynchronous transcript I/O.
// Process exit releases it. The transcript and operation journal, not this
// disposable lock database, establish which items have already been committed.
async function guarded<T>(base: string, work: () => Promise<T>) {
  // Never assume an older provider's exclusive file is abandoned.
  const legacy = await lstat(base + ".harness.lock").catch((error) => {
    if (error.code !== "ENOENT") throw error;
  });
  if (legacy) block();
  const lock = new DatabaseSync(base + ".harness.sqlite");
  try {
    lock.exec("PRAGMA busy_timeout=0; BEGIN IMMEDIATE");
    return await work();
  } finally {
    lock.close();
  }
}

export type HarnessReservation = {
  key: string;
  bodyDigest: string;
  clientMessageId: string;
};
export async function runHarnessTurn(
  resolve: HarnessResolver,
  scope: Scope,
  request: Pick<Intent, "body" | "clientMessageId"> | undefined,
  base: string,
  items: ProviderTimelineItem[],
  append: (
    item: ProviderTimelineItem,
    evidence?: ToolEvidence,
  ) => Promise<void>,
  displayText: (body: string, clientMessageId: string) => string = (body) =>
    body,
  expected?: HarnessReservation,
  beforeDispatch?: (reservation: HarnessReservation) => void,
) {
  const { store, client, verifyEffect } = await resolve(
    Object.freeze({ ...scope }),
  );
  client.assertBinding(store, scope);
  await verifyTranscript(base, scope, items);
  // Restore is lookup-only. It must never reserve a key or dispatch a prompt.
  const pending = request ? undefined : store.pendingFor(scope);
  // A process may have died after markApplied but before releasing its
  // workspace. Absence of a pending claim is not a positive receipt.
  const saved = expected ? await store.get(expected.key) : undefined;
  if (saved && expected) {
    const { generation, ...binding } = scope;
    if (
      request ||
      saved.generation !== generation ||
      !isDeepStrictEqual(saved.scope, {
        ...binding,
        clientMessageId: expected.clientMessageId,
      }) ||
      saved.bodyDigest !== expected.bodyDigest ||
      (pending ? pending.op.key !== expected.key : saved.status !== "applied")
    )
      block();
  }
  if (!request && !pending && !saved) return;
  const input = request ?? {
    body: pending?.body ?? "",
    clientMessageId: (pending?.op ?? saved!).scope.clientMessageId,
  };
  const intent = { ...scope, ...input };
  const op = pending?.op ?? saved ?? (await store.reserve(intent));
  const priorUser =
    saved?.status === "applied"
      ? items.find(
          (e) =>
            e.type === "user_message" &&
            e.clientMessageId === input.clientMessageId,
        )
      : undefined;
  if (saved?.status === "applied" && priorUser?.type !== "user_message")
    block();
  const user: ProviderTimelineItem = {
    type: "user_message",
    id: input.clientMessageId,
    clientMessageId: input.clientMessageId,
    text:
      priorUser?.type === "user_message"
        ? priorUser.text
        : displayText(input.body, input.clientMessageId),
  };
  const assistantId = "harness." + op.key;
  const checkItem = async (
    entry: ProviderTimelineItem,
    canAppend: boolean,
    evidence?: ToolEvidence,
  ) => {
    const found = items.filter((item) => item.id === entry.id);
    if (!found.length && canAppend) await append(entry, evidence);
    else if (found.length !== 1 || !isDeepStrictEqual(found[0], entry)) block();
  };
  // Check collisions before any remote effect.
  if (op.generation !== scope.generation) block();
  if (op.status === "reserved") {
    if (!request) block();
    if (items.some((x) => x.id === user.id || x.id === assistantId)) block();
    await client.submit(intent, {
      recoverOnOpen: true,
      beforePost: () =>
        beforeDispatch?.({
          key: op.key,
          bodyDigest: op.bodyDigest,
          clientMessageId: input.clientMessageId,
        }),
    });
  }
  const apply = async (record: Operation, canAppend = true) =>
    guarded(base, async () => {
      await verifyTranscript(base, scope, items);
      const outcome = record.outcome;
      if (
        !outcome ||
        outcome.status !== "completed" ||
        outcome.events.some(
          (e) =>
            ![
              "turn_started",
              "tool_call",
              "text_delta",
              "done",
              "turn_completed",
            ].includes(e.eventType),
        )
      )
        block();
      const text = outcome.events
        .filter((e) => e.eventType === "text_delta")
        .map((event) => {
          const part = event.data;
          if (
            !part ||
            Array.isArray(part) ||
            typeof part !== "object" ||
            typeof part.text !== "string"
          )
            block();
          return part.text;
        })
        .join("");
      if (!text) block();
      const projected: ProviderTimelineItem[] = [user];
      const evidence = new Map<string, ToolEvidence>();
      const seenCalls = new Set<string>();
      for (const event of outcome.events) {
        if (event.eventType !== "tool_call") continue;
        const data = event.data;
        if (
          !verifyEffect ||
          !data ||
          Array.isArray(data) ||
          typeof data !== "object"
        )
          block();
        const toolCallId = identifier.parse(data.toolCallId);
        const name = identifier.parse(data.name);
        if (seenCalls.has(toolCallId)) block();
        seenCalls.add(toolCallId);
        const verified = await verifyEffect(
          Object.freeze({
            key: record.key,
            bodyDigest: record.bodyDigest,
            turnId: outcome.turnId,
            eventId: event.id,
            toolCallId,
            name,
          }),
        );
        const id = "harness." + record.key + "." + event.id;
        const result =
          verified === true
            ? undefined
            : z
                .object({
                  verified: z.literal(true),
                  portableText: z
                    .string()
                    .max(1024 * 1024)
                    .refine((t) => t.trim().length > 0),
                })
                .strict()
                .safeParse(verified);
        if (result && !result.success) block();
        evidence.set(id, result ? "portable_result" : "receipt_only");
        const text =
          result?.data.portableText ?? "Effect verified by the server";
        projected.push({
          type: "tool_call",
          id,
          callId: toolCallId,
          name,
          status: "completed",
          error: null,
          detail: { type: "plain_text", text },
        });
      }
      projected.push({ type: "assistant_message", id: assistantId, text });
      for (const item of projected)
        await checkItem(item, canAppend, evidence.get(item.id));
      await verifyTranscript(base, scope, items, evidence);
      const start = items.findIndex((i) => i.id === user.id);
      if (
        start < 0 ||
        projected.some((entry, index) => items[start + index]?.id !== entry.id)
      )
        block();
      return {
        key: record.key,
        bodyDigest: record.bodyDigest,
        turnId: outcome.turnId,
        eventIds: outcome.events.map((e) => e.id),
      };
    });
  const applied =
    saved?.status === "applied"
      ? saved
      : await client
          .reconcile(op.key, (record) => apply(record))
          .catch((error) => {
            // Allow existing history to open while the persisted claim still blocks
            // redispatch. Never suppress invalid local evidence or a failed append.
            if (!request && error instanceof UnresolvedHarnessTurn)
              return undefined;
            throw error;
          });
  if (!applied) return;
  if (
    applied.status !== "applied" ||
    applied.key !== op.key ||
    applied.generation !== scope.generation ||
    !applied.outcome ||
    !applied.anchor ||
    applied.outcome.sessionId !== applied.anchor.sessionId ||
    applied.outcome.status !== "completed" ||
    applied.outcome.bodyDigest !== op.bodyDigest ||
    (applied.external && applied.outcome.turnId !== applied.external.turnId) ||
    applied.outcome.events.some(
      (e) =>
        !e.data ||
        Array.isArray(e.data) ||
        typeof e.data !== "object" ||
        e.data.turnId !== applied.outcome?.turnId,
    ) ||
    applied.outcome.idempotencyKey !== op.key ||
    !isDeepStrictEqual(
      applied.appliedEventIds,
      applied.outcome.events.map((event) => event.id),
    )
  )
    block();
  await apply(applied, false);
  return applied.key;
}
