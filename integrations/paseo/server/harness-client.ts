import type { OperationJournal } from "./operation-journal.js";
import {
  harnessSessionUrl,
  lookupHarnessOutcome,
  verifyFailedEffect,
} from "./harness-lookup.js";
import { z } from "zod";

type Intent = Parameters<OperationJournal["reserve"]>[0];
type Operation = Awaited<ReturnType<OperationJournal["get"]>>;
type Scope = Omit<Intent, "body" | "clientMessageId">;
type Receipt = {
  key: string;
  turnId: string;
  bodyDigest: string;
  eventIds: string[];
};
type Authorization = Scope & {
  baseUrl: string;
  sessionId: string;
  deviceId: string;
  checkpoint: number;
  clientMessageId: string;
  key: string;
  bodyDigest: string;
};
type Origin = Scope & {
  baseUrl: string;
  sessionId: string;
  deviceId: string;
  token: string;
};
type Permit = {
  baseUrl: string;
  independent: Set<string>;
  store: OperationJournal;
  key: string;
  deviceId: string;
  generation: number;
  bodyDigest: string;
  anchor: NonNullable<Operation["anchor"]>;
};
const permits = new WeakMap<object, Permit>();

function block(reason: string): never {
  throw new Error("RECONCILIATION_REQUIRED: " + reason);
}
export function consumeHarnessPermit(
  store: OperationJournal,
  key: string,
  permit?: object,
): Permit {
  const binding = permit && permits.get(permit);
  if (!binding || binding.store !== store || binding.key !== key)
    return block("authenticated remote anchor not verified");
  permits.delete(permit!);
  return binding;
}

const checkpoint = z.number().int().safe().nonnegative();
const stateSchema = z.object({
  sessionId: z.string(),
  status: z.literal("active"),
  checkpoint,
});
const ackSchema = z.object({
  idempotencyKey: z.string(),
  turnId: z.string().min(1),
  status: z.literal("in_progress"),
  checkpoint,
});

/**
 * For a dedicated loopback session provisioned by the trusted server.
 * Pin the endpoint and credentials from the supervisor's private handoff,
 * never from a prompt or session settings. Supplying no policy denies POST.
 * A bearer authenticates a device to Harness, not the process listening locally.
 */
export class UnresolvedHarnessTurn extends Error {}
export class HarnessClient {
  private readonly origin: Readonly<Origin>;
  private readonly url: string;
  constructor(
    private readonly store: OperationJournal,
    origin: Origin,
    private readonly authorize?: (
      request: Readonly<Authorization>,
    ) => Promise<boolean>,
    private readonly authorizeIndependent?: (
      grant: Readonly<{
        previousKey: string;
        previousTurnId: string;
        nextKey: string;
        nextClientMessageId: string;
        nextBodyDigest: string;
        sessionId: string;
        checkpoint: number;
      }>,
    ) => Promise<boolean>,
  ) {
    this.origin = Object.freeze({ ...origin });
    this.url = harnessSessionUrl(this.origin);
    if (!this.origin.deviceId.trim()) block("device identity absent");
  }
  private verify(scope: Scope) {
    for (const name of [
      "agentId",
      "conversationId",
      "workspace",
      "targetId",
      "generation",
    ] as const)
      if (scope[name] !== this.origin[name]) block("origin scope mismatch");
  }
  assertBinding(store: OperationJournal, scope: Scope) {
    if (store !== this.store) block("different operation journal");
    this.verify(scope);
  }
  private async request(path: string, init: RequestInit) {
    const headers = new Headers(init.headers);
    headers.set("Authorization", "Bearer " + this.origin.token);
    return fetch(this.url + path, {
      ...init,
      headers,
      redirect: "error",
      signal: AbortSignal.timeout(15000),
    });
  }
  /** No background retry. A lost ACK leaves the same key available only for GET. */
  async submit(
    raw: Intent,
    options?: { recoverOnOpen: boolean; beforePost?: () => void },
  ): Promise<Operation> {
    const intent = { ...raw };
    this.verify(intent);
    if (!this.authorize) return block("dispatch authority missing");
    const local = await this.store.reserve(intent);
    this.verify({ ...local.scope, generation: local.generation });
    if (local.status !== "reserved")
      return block("already reserved for dispatch, use reconcile");
    const { sessionId, deviceId, baseUrl } = this.origin;
    const session = await this.request("", { method: "GET" });
    if (session.status !== 200) return block("session unavailable");
    const state = stateSchema.safeParse(await session.json());
    if (!state.success || state.data.sessionId !== sessionId)
      return block("session unavailable");
    const { checkpoint } = state.data;
    const { key, bodyDigest, generation } = local;
    const { agentId, conversationId, workspace, targetId, clientMessageId } =
      local.scope;
    const anchor = {
      agentId,
      conversationId,
      workspace,
      targetId,
      sessionId,
      checkpoint,
    };
    if (
      (await this.authorize(
        Object.freeze({
          ...anchor,
          deviceId,
          baseUrl,
          key,
          bodyDigest,
          clientMessageId,
          generation,
        }),
      )) !== true
    )
      return block("dispatch authority denied");
    const independent = new Set<string>();
    if (this.authorizeIndependent) {
      for (const prior of this.store.uncertainFor(sessionId)) {
        this.verify({ ...prior.scope, generation: prior.generation });
        if (
          prior.deviceId !== deviceId ||
          prior.baseUrl !== baseUrl ||
          prior.scope.clientMessageId === clientMessageId
        )
          block("not an independent message");
        const previousTurnId = await verifyFailedEffect(
          { ...this.origin, key: prior.key, bodyDigest: prior.bodyDigest },
          deviceId,
          checkpoint,
        );
        if (
          (prior.external && prior.external.turnId !== previousTurnId) ||
          (await this.authorizeIndependent(
            Object.freeze({
              previousKey: prior.key,
              previousTurnId,
              nextKey: key,
              nextClientMessageId: clientMessageId,
              nextBodyDigest: bodyDigest,
              sessionId,
              checkpoint,
            }),
          )) !== true
        )
          block("new message after effect denied");
        independent.add(prior.key);
      }
    }
    const permit = {};
    permits.set(permit, {
      store: this.store,
      key,
      bodyDigest,
      generation,
      deviceId,
      anchor,
      independent,
      baseUrl,
    });
    await this.store.claimDispatch(
      key,
      permit,
      options?.recoverOnOpen ? intent.body : undefined,
    );
    try {
      // Dispatch authority and the durable grant precede the workspace fence.
      // An exception here is uncertain and must never fall through to POST.
      options?.beforePost?.();
      const answer = await this.request("/turns", {
        method: "POST",
        headers: {
          "Content-Type": "application/json",
          "Idempotency-Key": key,
          "If-Match": '"' + checkpoint + '"',
        },
        body: JSON.stringify({ prompt: intent.body }),
      });
      if (answer.status !== 202) block("dispatch not acknowledged");
      const ack = ackSchema.parse(await answer.json());
      if (ack.idempotencyKey !== key || ack.checkpoint !== checkpoint + 1)
        block("acknowledgement mismatch");
      await this.store.markDispatched(key, {
        sessionId,
        turnId: ack.turnId,
        cursor: "0",
      });
    } catch {
      await this.store.markUncertain(key);
    }
    return this.store.get(key);
  }

  /** The sink must deduplicate by operation key and event id across crashes. */
  async reconcile(
    key: string,
    applyOnce: (operation: Operation) => Promise<Receipt>,
  ): Promise<Operation> {
    let local = await this.store.get(key);
    this.verify({ ...local.scope, generation: local.generation });
    if (
      local.anchor?.sessionId !== this.origin.sessionId ||
      local.baseUrl !== this.origin.baseUrl ||
      local.deviceId !== this.origin.deviceId
    )
      return block("invalid recovery scope");
    if (local.status === "applied") return local;
    if (local.status === "dispatched" || local.status === "uncertain") {
      try {
        const outcome = await lookupHarnessOutcome({
          ...this.origin,
          key,
          bodyDigest: local.bodyDigest,
        });
        await this.store.recordOutcome(key, outcome);
      } catch {
        await this.store.markUncertain(key);
        throw new UnresolvedHarnessTurn(
          "RECONCILIATION_REQUIRED: authoritative terminal unavailable",
        );
      }
      local = await this.store.get(key);
    }
    if (local.status !== "pending_apply" || !local.outcome)
      return block("terminal unavailable");
    const receipt = await applyOnce(structuredClone(local));
    if (
      receipt.key !== key ||
      receipt.turnId !== local.outcome.turnId ||
      receipt.bodyDigest !== local.bodyDigest
    )
      return block("timeline acknowledgement mismatch");
    await this.store.markApplied(key, receipt.eventIds);
    return this.store.get(key);
  }
}
