import { z } from "zod";

// Test-only boundary: baseUrl and token MUST come from the same trusted fixture
// provisioning channel. Loopback alone does not authenticate a local server.
// This lookup does not authorize dispatch or prove that a result was applied.
const safeInteger = z.number().int().nonnegative().safe();
const wireEvent = z
  .object({ id: safeInteger, eventType: z.string().min(1), data: z.json() })
  .passthrough();
const wireResult = z
  .object({
    turnId: z.string().min(1),
    idempotencyKey: z.string().min(1),
    status: z.enum(["completed", "failed", "uncertain"]),
    events: z.array(wireEvent).min(1).max(10000),
    cursor: safeInteger,
    checkpoint: safeInteger,
    bodyDigest: z.string().regex(/^[a-f0-9]{64}$/),
  })
  .strict();

export function harnessSessionUrl(input: {
  baseUrl: string;
  sessionId: string;
  token: string;
}) {
  const base = new URL(input.baseUrl);
  if (
    base.protocol !== "http:" ||
    base.hostname !== "127.0.0.1" ||
    base.origin !== input.baseUrl ||
    !base.port
  )
    throw new Error(
      "RECONCILIATION_REQUIRED: only isolated loopback is supported",
    );
  if (
    !validSegment(input.sessionId) ||
    !input.token.trim() ||
    /\s/.test(input.token)
  )
    throw new Error("RECONCILIATION_REQUIRED: invalid scope");
  return new URL("/sessions/" + input.sessionId, base).href;
}
function validSegment(value: string) {
  return (
    /^[A-Za-z0-9._-]{1,128}$/.test(value) && value !== "." && value !== ".."
  );
}
type Lookup = {
  baseUrl: string;
  sessionId: string;
  key: string;
  bodyDigest: string;
  token: string;
  signal?: AbortSignal;
};

export async function lookupHarnessOutcome(raw: Lookup) {
  const result = await boundLookup(raw);
  const status = result.status;
  if (status === "uncertain")
    throw new Error("RECONCILIATION_REQUIRED: outcome remains uncertain");
  return { ...result, status };
}

// A failed tool turn never becomes an applied result. An independent *new*
// message can only be considered after server authorization of that exact pair.
export async function verifyFailedEffect(
  raw: Lookup,
  deviceId: string,
  checkpoint: number,
) {
  const result = await boundLookup(raw);
  const start = result.events[0]!;
  if (
    result.status !== "uncertain" ||
    result.checkpoint !== checkpoint ||
    start.eventType !== "turn_started" ||
    !start.data ||
    typeof start.data !== "object" ||
    Array.isArray(start.data) ||
    start.data.deviceId !== deviceId ||
    start.data.idempotencyKey !== raw.key ||
    result.events.slice(1).some((e) => e.eventType === "turn_started") ||
    !result.events.some((e) => e.eventType === "tool_call")
  )
    throw new Error("RECONCILIATION_REQUIRED: failed effect not established");
  return result.turnId;
}
async function boundLookup(raw: Lookup) {
  const input = { ...raw };
  const base = harnessSessionUrl(input);
  if (!validSegment(input.key))
    throw new Error("RECONCILIATION_REQUIRED: invalid scope");
  const url = base + "/turns/" + input.key;
  const signal = input.signal
    ? AbortSignal.any([input.signal, AbortSignal.timeout(5000)])
    : AbortSignal.timeout(5000);
  let payload: unknown;
  // The gateway reserves before the runtime finishes. Retry only a matching
  // in-progress GET under one deadline. A missing or uncertain turn stops here.
  for (let attempt = 0; attempt < 20; attempt++) {
    const response = await fetch(url, {
      method: "GET",
      headers: { Authorization: `Bearer ${input.token}` },
      redirect: "error",
      signal,
    });
    if (response.status !== 200)
      throw new Error("RECONCILIATION_REQUIRED: lookup unavailable");
    payload = await response.json();
    const pending = z
      .object({
        status: z.literal("in_progress"),
        idempotencyKey: z.literal(input.key),
        bodyDigest: z.literal(input.bodyDigest),
      })
      .safeParse(payload);
    if (!pending.success) break;
    await new Promise((resolve) => setTimeout(resolve, 100));
  }
  const parsed = wireResult.safeParse(payload);
  if (!parsed.success)
    throw new Error("RECONCILIATION_REQUIRED: turn unresolved or invalid");
  const result = parsed.data;
  if (
    result.idempotencyKey !== input.key ||
    result.bodyDigest !== input.bodyDigest
  )
    throw new Error("RECONCILIATION_REQUIRED: lookup binding mismatch");
  const ids = result.events.map((event) => event.id);
  if (
    new Set(ids).size !== ids.length ||
    ids.some((id, index) => index > 0 && id <= ids[index - 1]!) ||
    ids.at(-1) !== result.cursor
  )
    throw new Error("RECONCILIATION_REQUIRED: invalid cursor");
  for (const event of result.events) {
    if (
      !event.data ||
      typeof event.data !== "object" ||
      Array.isArray(event.data) ||
      event.data.turnId !== result.turnId
    )
      throw new Error("RECONCILIATION_REQUIRED: event turn mismatch");
  }
  const last = result.events.at(-1)!;
  if (
    result.events
      .slice(0, -1)
      .some(
        (event) =>
          event.eventType === "turn_failed" ||
          event.eventType === "turn_completed",
      )
  )
    throw new Error("RECONCILIATION_REQUIRED: invalid terminal sequence");
  if (
    last.eventType !==
    (result.status === "completed" ? "turn_completed" : "turn_failed")
  )
    throw new Error("RECONCILIATION_REQUIRED: terminal missing");
  return {
    sessionId: input.sessionId,
    ...result,
    cursor: String(result.cursor),
    events: result.events.map((event) => ({
      id: String(event.id),
      eventType: event.eventType,
      data: event.data,
    })),
  };
}
