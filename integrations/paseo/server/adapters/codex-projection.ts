import { createHash } from "node:crypto";
import type { ProviderTimelineItem } from "@getpaseo/plugin/server/provider";

type Row = Record<string, unknown>;
type Terminal = "completed" | "failed" | "interrupted";

function reject(): never {
  // Never include native IDs, input text, rejected values or server errors.
  throw new Error("Incomplete or inconsistent Codex turn");
}

function row(value: unknown): Row {
  if (!value || typeof value !== "object" || Array.isArray(value)) reject();
  return value as Row;
}

function identifier(value: unknown): string {
  if (typeof value !== "string" || !value.trim()) reject();
  return value;
}

export function codexItemId(clientId: string, nativeItemId: string): string {
  const key = JSON.stringify([identifier(clientId), identifier(nativeItemId)]);
  return "codex." + createHash("sha256").update(key).digest("hex");
}

// Inspect decoded strings rather than a serialized copy, where escaping can
// obscure the secret. Check even fields omitted from the projection.
function rejectSecret(value: unknown, secret: string) {
  const pending: unknown[] = [value];
  const visited = new Set<object>();
  while (pending.length) {
    const next = pending.pop();
    if (typeof next === "string") {
      if (next.includes(secret)) reject();
    } else if (next !== null && typeof next === "object") {
      if (visited.has(next)) continue;
      visited.add(next);
      for (const [key, child] of Object.entries(next)) {
        if (key.includes(secret)) reject();
        pending.push(child);
      }
    }
  }
}

export function projectCodexCommand(command: Row, id: string, secret: string) {
  rejectSecret(command, secret);
  return commandResult(command, id);
}
function commandResult(command: Row, id: string): ProviderTimelineItem {
  const { status, aggregatedOutput, exitCode } = command;
  if (exitCode !== null && !Number.isSafeInteger(exitCode)) reject();
  const base = {
    type: "tool_call" as const,
    id,
    callId: id,
    name: "commandExecution",
  };
  if (status === "declined") {
    if (
      exitCode !== null ||
      (aggregatedOutput !== null && aggregatedOutput !== "")
    )
      reject();
    return {
      ...base,
      status: "canceled",
      error: null,
      detail: { type: "plain_text", text: "Command declined" },
    };
  }
  // Null means no captured outcome. An empty captured stream is valid.
  if (typeof aggregatedOutput !== "string") reject();
  const detail = { type: "plain_text" as const, text: aggregatedOutput };
  if (status === "completed" && exitCode === 0)
    return { ...base, detail, status: "completed", error: null };
  if (status === "failed" && exitCode !== null && exitCode !== 0)
    return { ...base, detail, status: "failed", error: "Command failed" };
  return reject();
}

/**
 * Normalize a single full Turn or ThreadTurnsListTurn from app-server 0.180.
 * The caller owns the thread binding, uniqueness across turns and trusted
 * user item. The wire text may contain a seed and must never be echoed here.
 */
export function projectCodexTurn(
  turn: unknown,
  expected: { clientId: string; text: string; turnId?: string; secret: string },
): { turnId: string; status: Terminal; items: ProviderTimelineItem[] } {
  const { clientId, text, secret } = expected;
  identifier(clientId);
  if (
    typeof text !== "string" ||
    !text.length ||
    typeof secret !== "string" ||
    !secret
  )
    reject();
  const native = row(turn);
  rejectSecret(native, secret);
  const turnId = identifier(native.id);
  const { status, items: source } = native;
  if (
    (expected.turnId !== undefined && expected.turnId !== turnId) ||
    native.itemsView !== "full" ||
    !Array.isArray(source) ||
    (status !== "completed" &&
      status !== "failed" &&
      status !== "interrupted") ||
    (status === "completed" && native.error != null)
  )
    reject();

  const items: ProviderTimelineItem[] = [];
  const ids = new Set<string>();
  let matched = false;
  let final = false;
  for (const value of source) {
    const item = row(value);
    const nativeId = identifier(item.id);
    if (ids.has(nativeId)) reject();
    ids.add(nativeId);

    if (item.type === "userMessage") {
      if (
        matched ||
        item.clientId !== clientId ||
        !Array.isArray(item.content) ||
        item.content.length !== 1
      )
        reject();
      const part = row(item.content[0]);
      if (
        part.type !== "text" ||
        part.text !== text ||
        !Array.isArray(part.text_elements) ||
        part.text_elements.length !== 0
      )
        reject();
      matched = true;
      continue;
    }

    // Neither private reasoning nor context injected by hooks belongs in
    // the portable transcript. No other tool or input may disappear silently.
    if (item.type === "reasoning" || item.type === "hookPrompt") continue;
    if (!matched) reject();
    // Item IDs in persisted history can be regenerated. Within a turn
    // the verified client identity, projected order and type are stable.
    const id = codexItemId(clientId, items.length + ":" + item.type);
    switch (item.type) {
      case "agentMessage": {
        const { text: body, phase } = item;
        if (
          typeof body !== "string" ||
          !body.length ||
          (phase !== null &&
            phase !== "commentary" &&
            phase !== "partial_answer" &&
            phase !== "final_answer") ||
          (item.questions != null &&
            (!Array.isArray(item.questions) || item.questions.length !== 0))
        )
          reject();
        if (item.moderation != null) {
          const moderation = row(item.moderation);
          if (
            moderation.moderated !== false ||
            (moderation.display != null &&
              row(moderation.display).mode !== "show")
          )
            reject();
        }
        items.push({ type: "assistant_message", id, text: body });
        // Legacy history may have no phase. Commentary alone is not proof
        // of a completed answer.
        if (phase === "final_answer" || phase === null) {
          if (final) reject();
          final = true;
        }
        break;
      }
      case "commandExecution":
        items.push(commandResult(item, id));
        break;
      case "fileChange":
        throw new Error("Unsupported Codex file change in turn history");
      default:
        throw new Error("Unsupported Codex turn item");
    }
  }
  if (!matched || (status === "completed" && !final)) reject();
  return { turnId, status, items };
}
