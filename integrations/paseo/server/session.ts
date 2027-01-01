import {
  ProviderEventSchema,
  type ProviderConfigChanges,
  type ProviderPermissionResponse,
  type ProviderEvent,
  type ProviderPersistence,
  type ProviderPrompt,
  type ProviderSessionConfig,
  type ProviderTimelineItem,
} from "@getpaseo/plugin/server/provider";
import { createHash, randomUUID } from "node:crypto";
import { DatabaseSync } from "node:sqlite";
import { userInfo } from "node:os";
import { mkdirSync, lstatSync, realpathSync } from "node:fs";
import { join } from "node:path";
import { z } from "zod";
import type { Configuration, JsonLinesRuntime, Target } from "./provider.js";
import {
  ConversationJournal,
  workspaceKey,
  type ToolEvidence,
  type JournalState,
  type PortableEvent,
} from "./journal.js";
import {
  RequestAdapter,
  fields,
  identifier,
  resolveSelection,
  validateOpen,
  type RuntimeAdapter,
  type TargetSelection,
} from "./contracts.js";
import {
  buildHandoffContext,
  renderHandoffPrompt,
  recoverHandoffPrompt,
  type HandoffContext,
  type HandoffCapabilities,
} from "./handoff.js";
import {
  CodexRuntimeAdapter,
  codexHome,
  fingerprint,
  type CodexCheckpoint,
} from "./adapters/codex.js";
import { PiRpcRuntime } from "./pi-rpc.js";
import { runHarnessTurn, type HarnessResolver } from "./harness-provider.js";
import {
  accountOption,
  modelsFor,
  pathLabel,
  TargetCatalog,
} from "./targets.js";

export class ConfirmedTurnFailure extends Error {}
export class ConfirmedCancel extends Error {}
export class ContextRequired extends Error {}
export const capabilities = [
  "prompt.message",
  "session.configure",
  "session.persistence",
] as const;
const digest = (value: string) =>
  createHash("sha256").update(value).digest("hex");

const ownership = z
  .object({
    conversationId: identifier,
    targetId: identifier,
    generation: z.number().int().nonnegative(),
    clientMessageId: z.string().min(1),
    codex: z
      .string()
      .regex(/^[0-9a-f]{64}$/)
      .optional(),
    reservation: z
      .object({
        key: z.string().uuid(),
        bodyDigest: z.string().regex(/^[a-f0-9]{64}$/),
        clientMessageId: z.string().min(1),
      })
      .strict()
      .optional(),
  })
  .strict();
type Ownership = z.infer<typeof ownership>;

// A process-bound SQLite write lock covers the entire operation, including
// awaits. An independent FULL transaction records effects that might outlive
// the lock on process death. Never infer quiescence merely from a free lock.
export async function withWorkspaceLease<T>(
  root: string,
  cwd: string,
  work: (lease: WorkspaceLease) => Promise<T>,
): Promise<T> {
  // Keep the mutex independent of per-session data roots. The durable intent
  // also lives in this per-user namespace to fence distinct plugin homes.
  if (!lstatSync(root).isDirectory()) throw new Error("Invalid plugin root");
  const owner = userInfo();
  // The user identity comes from the OS, never from TMP, HOME or client env.
  const home = realpathSync.native(owner.homedir);
  const locks = join(home, ".paseo-workspace-leases");
  mkdirSync(locks, { recursive: true, mode: 0o700 });
  const stats = lstatSync(locks);
  if (
    !stats.isDirectory() ||
    stats.isSymbolicLink() ||
    (process.platform !== "win32" &&
      (stats.uid !== owner.uid || (stats.mode & 0o077) !== 0))
  )
    throw new Error("Invalid lease root");
  if (realpathSync.native(locks) !== locks)
    throw new Error("Redirected lease root");
  const prefix = join(locks, workspaceKey(cwd));
  const lockPath = prefix + ".lock.sqlite",
    ledgerPath = prefix + ".effects.sqlite";
  for (const path of [lockPath, ledgerPath]) {
    for (const suffix of ["", "-journal", "-wal", "-shm"]) {
      const stats = lstatSync(path + suffix, { throwIfNoEntry: false });
      if (stats && (!stats.isFile() || stats.nlink !== 1))
        throw new Error("Unsafe workspace state path");
    }
  }
  const lock = new DatabaseSync(lockPath);
  try {
    lock.exec("PRAGMA busy_timeout=0; BEGIN IMMEDIATE");
    const ledger = new DatabaseSync(ledgerPath);
    try {
      ledger.exec(
        "PRAGMA synchronous=FULL; CREATE TABLE IF NOT EXISTS outstanding (slot INTEGER PRIMARY KEY CHECK(slot=1), intent TEXT NOT NULL)",
      );
      return await work(new WorkspaceLease(ledger));
    } finally {
      ledger.close();
    }
  } finally {
    lock.close();
  }
}

class WorkspaceLease {
  constructor(private db: DatabaseSync) {}
  pending(): Ownership | undefined {
    const row = this.db
      .prepare("SELECT intent FROM outstanding WHERE slot=1")
      .get();
    if (row) return ownership.parse(JSON.parse(String(row.intent)));
  }
  claim(intent: Ownership) {
    this.db
      .prepare("INSERT INTO outstanding VALUES(1,?)")
      .run(JSON.stringify(ownership.parse(intent)));
  }
  transfer(from: Ownership, to: Ownership) {
    const result = this.db
      .prepare("UPDATE outstanding SET intent=? WHERE slot=1 AND intent=?")
      .run(
        JSON.stringify(ownership.parse(to)),
        JSON.stringify(ownership.parse(from)),
      );
    if (Number(result.changes) !== 1)
      throw new Error("Workspace recovery claim changed");
  }
  clear(intent: Ownership) {
    const result = this.db
      .prepare("DELETE FROM outstanding WHERE slot=1 AND intent=?")
      .run(JSON.stringify(ownership.parse(intent)));
    if (Number(result.changes) !== 1)
      throw new Error("Workspace intent changed");
  }
}

type Stage =
  | "idle"
  | "running"
  | "switch-pending"
  | "draining"
  | "preparing"
  | "committing"
  | "reconciling"
  | "error";

function readSwitch(changes: ProviderConfigChanges) {
  const { operationId, expectedGeneration, ...settings } =
    changes.settings ?? {};
  if ((operationId === undefined) !== (expectedGeneration === undefined))
    throw new Error("Incomplete switch transaction");
  const version =
    expectedGeneration === undefined
      ? undefined
      : z
          .number()
          .int()
          .nonnegative()
          .safe()
          .parse(
            typeof expectedGeneration === "string" &&
              /^(0|[1-9]\d*)$/.test(expectedGeneration)
              ? Number(expectedGeneration)
              : expectedGeneration,
          );
  return {
    id: operationId === undefined ? undefined : identifier.parse(operationId),
    version,
    changes: { ...changes, settings },
  };
}

export type RecoveryApproval = {
  workspace: string;
  conversationId: string;
  generation: number;
  targetId: string;
  clientMessageId: string;
  bodyDigest: string;
  turnId: string;
  nextId: string;
  nextBodyDigest: string;
};
export type VerifyRecovery = (
  request: Readonly<RecoveryApproval>,
) => Promise<boolean>;
export class CompositeSession {
  private target!: Target;
  private generation = 0;
  private requested?: TargetSelection;
  private items: ProviderTimelineItem[] = [];
  private events: PortableEvent[] = [];
  private switches: JournalState["switches"] = [];
  private readonly priorTargets = new Map<string, string | undefined>();
  private runtime?: RuntimeAdapter;
  private installedSummaries = new Set<string>();
  private restoring = false;
  private readOnly = false;
  private readonly refusedIds = new Set<string>();
  private serviceBindings: Record<string, string> = {};
  private checkService(target: Target) {
    const binding = this.catalog.serviceBinding(target);
    if (
      binding &&
      Object.hasOwn(this.serviceBindings, binding.slot) &&
      this.serviceBindings[binding.slot] !== binding.principal
    )
      throw new Error("Historical service identity changed");
    return binding;
  }
  private stage: Stage = "idle";
  private journal!: ConversationJournal;
  private durableId: string = randomUUID();
  private readonly agentId: string;
  private active?: {
    turnId: string;
    completed: Promise<boolean>;
    finish: (canceled: boolean) => void;
    interrupt?: Promise<void>;
    stopRequested?: boolean;
  };
  private lost = false;
  private connectionClosing = false;
  private workspaceId: string;
  private readonly catalog: TargetCatalog;
  constructor(
    readonly id: string,
    private config: ProviderSessionConfig,
    private options: Configuration,
    private emit: (event: ProviderEvent) => void,
    private launchJsonl: (target: Target, cwd: string) => JsonLinesRuntime,
    binding?: TargetCatalog | HarnessResolver,
    private verifyRecovery?: VerifyRecovery,
    private resolveLimits?: (
      targetId: string,
    ) => HandoffCapabilities | undefined,
    private readonly permissions = false,
  ) {
    this.catalog =
      binding instanceof TargetCatalog
        ? binding
        : new TargetCatalog({ harness: binding });
    this.agentId = identifier.parse(config.env.PASEO_AGENT_ID);
    this.workspaceId = workspaceKey(config.cwd);
  }

  private nativeState?: CodexCheckpoint;
  private codexLive?: CodexRuntimeAdapter;
  answer(permissionId: string, response: ProviderPermissionResponse) {
    return this.codexLive?.answer(permissionId, response) ?? false;
  }
  abortCodex() {
    this.connectionClosing = true;
    if (this.codexLive)
      void this.codexLive.dispose().catch(() => {
        this.lost = true;
      });
  }
  private nativeScope() {
    return fingerprint([
      this.workspaceId,
      this.durableId,
      this.agentId,
      this.generation,
      this.target.id,
      this.catalog.digest(this.target),
    ]);
  }
  private nativeCommit(
    next: CodexCheckpoint,
    key: string,
    items: ProviderTimelineItem[],
    publish: boolean,
    streamed: Map<string, string>,
  ) {
    const additions = this.journal.codexCommit(
      this.generation,
      this.nativeState,
      next,
      key,
      items,
    );
    this.nativeState = next;
    this.events.push(...additions);
    this.items.push(...additions.map((e) => e.item));
    if (publish) {
      this.publishPersistence();
      for (const event of additions) {
        if (streamed.get(event.item.id) === fingerprint(event.item)) continue;
        this.emit({
          type: "timeline.item",
          sessionId: this.id,
          item: event.item,
          timestamp: event.timestamp,
        });
      }
    }
  }

  private async nativeTurn(
    lease: WorkspaceLease,
    message?: { id: string; text: string; context: HandoffContext },
  ) {
    const scope = this.nativeScope();
    const state = this.nativeState;
    const claim = lease.pending();
    const op = state?.pending;
    if (state && state.scope !== scope)
      throw new Error("Native segment mismatch");
    if (message) {
      if (claim || op) throw new Error("Native operation pending");
    } else {
      if (!claim && !op) return;
      if (!claim || !this.owned(claim) || !state || !claim.codex)
        throw new Error("Unbound native operation");
      const key = fingerprint([scope, claim.clientMessageId]);
      const record = op ?? state.history.at(-1);
      const user = record && this.events[record.offset]?.item;
      if (
        !record ||
        record.key !== key ||
        claim.codex !==
          fingerprint([
            scope,
            state.threadId,
            record.key,
            record.clientId,
            record.body,
          ]) ||
        user?.type !== "user_message" ||
        user.clientMessageId !== claim.clientMessageId
      )
        throw new Error("Missing native evidence");
      if (!op) {
        const saved = this.events.slice(record.offset + 1).map((e) => e.item);
        if (fingerprint(saved) !== state.history.at(-1)?.output)
          throw new Error("Missing committed result");
        lease.clear(claim);
        return;
      }
    }
    if (this.connectionClosing) throw new Error("Connection closed");
    if (message && this.active?.stopRequested) return "interrupted" as const;
    const previous = op && this.events[op.offset]?.item;
    const original =
      message?.text ??
      (previous?.type === "user_message" ? previous.text : undefined);
    if (!original) throw new Error("Missing native input");
    const frameText = state?.history.length
      ? original
      : renderHandoffPrompt(
          message?.context ??
            this.context(
              this.target,
              original,
              this.events.slice(0, op!.offset),
            ),
          original,
        );
    if (op && op.body !== fingerprint(frameText))
      throw new Error("Changed native input");
    const streamed = new Map<string, string>();
    return this.catalog.useCodex(this.target, async (profile, connection) => {
      if (this.connectionClosing) throw new Error("Connection closed");
      const bridge = new CodexRuntimeAdapter({
        profile,
        connection,
        target: this.target,
        cwd: this.config.cwd,
        home: codexHome(this.options.stateDirectory, scope),
        hooks: {
          stream: (item) => {
            if (!message || !this.active || this.codexLive !== bridge) return;
            streamed.set(item.id, fingerprint(item));
            this.emit({ type: "timeline.item", sessionId: this.id, item });
          },
          ask: this.permissions
            ? (id, command) => {
                this.emit({
                  type: "session.permission",
                  sessionId: this.id,
                  request: {
                    id,
                    name: "commandExecution",
                    kind: "tool",
                    title: "Codex",
                    input: { command },
                  },
                });
              }
            : undefined,
          resolved: (permissionId) =>
            this.emit({
              type: "session.permission_resolved",
              sessionId: this.id,
              permissionId,
            }),
        },
      });
      this.codexLive = bridge;
      let held = claim;
      let result: Awaited<ReturnType<CodexRuntimeAdapter["recover"]>>;
      try {
        await bridge.initialize();
        if (this.connectionClosing) throw new Error("Connection closed");
        if (message) {
          if (this.active?.stopRequested) return "interrupted" as const;
          const threadId = await bridge.open(state);
          if (this.connectionClosing) throw new Error("Connection closed");
          if (this.active?.stopRequested) return "interrupted" as const;
          const intent = {
            clientId: randomUUID(),
            key: fingerprint([scope, message.id]),
            body: fingerprint(frameText),
            offset: this.events.length,
          };
          const next: CodexCheckpoint = {
            version: "0.180.0",
            scope,
            threadId,
            history: state?.history ?? [],
            pending: intent,
          };
          held = {
            conversationId: this.durableId,
            generation: this.generation,
            targetId: this.target.id,
            clientMessageId: message.id,
            codex: fingerprint([
              scope,
              threadId,
              intent.key,
              intent.clientId,
              intent.body,
            ]),
          };
          lease.claim(held);
          this.nativeCommit(
            next,
            intent.key,
            [
              {
                type: "user_message",
                id: message.id,
                clientMessageId: message.id,
                text: original,
              },
            ],
            false,
            streamed,
          );
          const dispatched = bridge.prompt(next, frameText, (turnId) => {
            this.nativeCommit(
              { ...next, pending: { ...intent, turnId } },
              intent.key,
              [],
              false,
              streamed,
            );
          });
          const user = this.events.at(-1)!;
          this.publishPersistence();
          this.emit({
            type: "timeline.item",
            sessionId: this.id,
            item: user.item,
            timestamp: user.timestamp,
          });
          result = await dispatched;
        } else result = await bridge.recover(state!, frameText);
      } finally {
        try {
          await bridge.dispose();
        } finally {
          this.codexLive = undefined;
        }
      }
      const bound = this.nativeState!;
      const pending = bound.pending!;
      if (
        !held ||
        !pending ||
        (pending.turnId && pending.turnId !== result.turnId)
      )
        throw new Error("Unconfirmed native operation");
      const receipt = {
        ...pending,
        turnId: result.turnId,
        status: result.status,
        output: fingerprint(result.items),
      };
      const complete = { ...bound, history: [...bound.history, receipt] };
      delete complete.pending;
      this.nativeCommit(
        complete,
        pending.key,
        result.items,
        !!message,
        streamed,
      );
      lease.clear(held);
      return result.status;
    });
  }

  get version() {
    return this.generation;
  }
  private scope(target = this.target, generation = this.generation) {
    return Object.freeze({
      agentId: this.agentId,
      conversationId: this.durableId,
      workspace: this.config.cwd,
      generation,
      targetId: target.id,
    });
  }
  private owned(pending: Ownership) {
    return (
      pending.conversationId === this.durableId &&
      pending.generation === this.generation &&
      pending.targetId === this.target.id
    );
  }
  // Only retain the journal, never a client or its bearer. A revoked account
  // must remain switchable when there is no outstanding effect to reconcile.
  private readonly journals = new Map<
    string,
    Awaited<ReturnType<HarnessResolver>>["store"]
  >();
  private async withHarness<T>(
    target: Target,
    generation: number,
    work: (binding: Awaited<ReturnType<HarnessResolver>>) => Promise<T>,
  ) {
    return this.catalog.useHarness(
      target,
      this.scope(target, generation),
      async (binding) => {
        if (target.gateway) this.journals.set(target.id, binding.store);
        return work(binding);
      },
    );
  }
  private async leased<T>(work: (lease: WorkspaceLease) => Promise<T>) {
    if (this.workspaceId !== workspaceKey(this.config.cwd))
      throw new Error("Workspace identity changed");
    return withWorkspaceLease(
      this.options.stateDirectory,
      this.config.cwd,
      async (lease) => {
        await this.journal.assertCurrent();
        if (this.lost) throw new Error("Reconciliation required");
        return work(lease);
      },
    );
  }
  async open(
    persistence: ProviderPersistence | undefined,
    history: "replay" | "skip",
    requestId: string,
  ) {
    validateOpen(this.config);
    const restore = persistence
      ? z
          .object({
            sessionId: identifier,
            generation: z.number().int().nonnegative(),
          })
          .strict()
          .parse(persistence.data)
      : undefined;
    if (persistence && persistence.version !== 1)
      throw new Error("Invalid restore identity");
    if (restore) this.durableId = restore.sessionId;
    this.journal = new ConversationJournal({
      stateDirectory: this.options.stateDirectory,
      sessionId: this.durableId,
      agentId: this.agentId,
      cwd: this.config.cwd,
    });
    if (restore) {
      const state = await this.journal.restore(restore.generation);
      const active = this.options.targets.find((t) => t.id === state.targetId);
      const target =
        active ?? this.catalog.archivedTarget(this.options, state.targetId);
      if (
        !target ||
        ((target.gateway || target.nativeProfileRef) && !state.targetDigest) ||
        (state.targetDigest &&
          state.targetDigest !== this.catalog.digest(target))
      )
        throw new Error("Restored target is unavailable");
      this.serviceBindings = state.serviceBindings ?? {};
      this.checkService(target);
      for (const id of state.refusedIds ?? []) this.refusedIds.add(id);
      this.readOnly = !active;
      if (active) await this.catalog.validate(active);
      this.target = target;
      this.generation = state.generation;
      this.switches = state.switches;
      this.priorTargets.set(state.initialTargetId, state.initialTargetDigest);
      for (const change of state.switches)
        this.priorTargets.set(change.to, change.targetDigest);
      this.events = state.events;
      this.items = state.events.map((e) => e.item);
      this.restoring = true;
      if (this.target.transport.kind === "codex") {
        this.nativeState = state.codex;
        if (
          !this.nativeState &&
          this.events.some(
            (e) => e.generation === this.generation && !e.localOnly,
          )
        )
          throw new Error("Native thread missing");
        await this.leased(async (lease) => {
          await this.nativeTurn(lease);
        });
      } else if (state.codex) throw new Error("Native segment mismatch");
      if (this.target.transport.kind === "harness") {
        await this.leased(async (lease) => {
          const claim = lease.pending();
          if (this.readOnly) {
            const scope = this.scope();
            const store = await this.catalog.readHistory(target, scope);
            if (claim || store.pendingClaim(scope))
              throw new Error("Reconciliation required");
            this.journals.set(target.id, store);
            return;
          }
          if (claim && !this.owned(claim))
            throw new Error("Workspace already claimed");
          if (
            claim &&
            (!claim.reservation ||
              claim.clientMessageId !== claim.reservation.clientMessageId)
          )
            throw new Error("Missing recovery binding");
          await this.withHarness(
            this.target,
            this.generation,
            async (binding) => {
              const applied = await runHarnessTurn(
                async () => binding,
                this.scope(),
                undefined,
                this.journal.base,
                this.items,
                (entry, evidence) => this.item(entry, false, evidence),
                this.originalText,
                claim?.reservation,
              );
              if (binding.store.pendingClaim(this.scope()))
                this.stage = "reconciling";
              else if (claim) {
                if (
                  !applied ||
                  applied !== claim.reservation?.key ||
                  !this.hasClient(claim.clientMessageId)
                )
                  throw new Error("Missing recovery receipt");
                lease.clear(claim);
              }
            },
          );
        });
      }
    } else {
      const initial = this.options.targets.find(
        (t) => t.id === this.options.defaultTargetId,
      );
      if (!initial) throw new Error("Configured default is unavailable");
      const { effective } = resolveSelection(
        this.options.targets,
        initial,
        undefined,
        { settings: this.config.settings, model: this.config.model },
      );
      if (!effective) throw new Error("Target selection is not advertised");
      await this.catalog.validate(effective);
      this.target = effective;
      this.priorTargets.set(this.target.id, this.catalog.digest(this.target));
      const binding = this.checkService(this.target);
      await this.journal.create(
        this.target.id,
        this.catalog.digest(this.target),
        binding,
      );
      if (binding) this.serviceBindings[binding.slot] = binding.principal;
      this.publishPersistence();
    }
    this.emit({
      type: "session.opened",
      sessionId: this.id,
      capabilities: this.permissions
        ? [...capabilities, "permission"]
        : [...capabilities],
      restoration: "core",
      cwd: this.config.cwd,
      persistence: this.persistence(),
    });
    if (history === "replay")
      for (const { item, timestamp } of this.events)
        this.emit({
          type: "timeline.item",
          sessionId: this.id,
          item,
          ...(timestamp === undefined ? {} : { timestamp }),
        });
    this.publishConfig();
    this.emit({ type: "session.ready", sessionId: this.id, requestId });
  }
  private persistence(): ProviderPersistence {
    return {
      version: 1,
      data: { sessionId: this.durableId, generation: this.generation },
    };
  }
  private publishPersistence() {
    this.emit({
      type: "session.persistence",
      sessionId: this.id,
      persistence: this.persistence(),
    });
  }
  private async item(
    item: ProviderTimelineItem,
    publish = true,
    toolEvidence?: ToolEvidence,
  ) {
    const event = {
      type: "timeline.item" as const,
      sessionId: this.durableId,
      item,
      timestamp: new Date().toISOString(),
    };
    ProviderEventSchema.parse(event);
    const segmentId = "g" + this.generation;
    const turnId =
      this.active?.turnId ??
      (item.type === "user_message" ? item.id : this.events.at(-1)?.turnId) ??
      item.id;
    const fresh = await this.journal.append(
      { ...event, toolEvidence },
      {
        turnId,
        segmentId,
        eventId: item.id,
      },
    );
    if (!fresh) throw new Error("Unexpected duplicate timeline item");
    this.items.push(item);
    this.events.push({
      ...event,
      toolEvidence,
      seq: this.events.length + 1,
      generation: this.generation,
      segmentId,
      turnId,
      eventId: item.id,
    });
    if (publish) {
      this.publishPersistence();
      this.emit({ ...event, sessionId: this.id });
    }
  }
  private hasClient(clientMessageId: string) {
    return this.items.some(
      (item) =>
        item.type === "user_message" &&
        item.clientMessageId === clientMessageId,
    );
  }
  private publishConfig(preview = this.requested) {
    const visible = preview ?? this.target;
    const scoped = this.options.targets.some(
      (t) => t.gateway || t.nativeProfileRef,
    );
    const possible = modelsFor(this.options.targets, visible);
    const models = scoped
      ? possible
      : [...new Set(this.options.targets.map((t) => t.model))];
    const note =
      preview ||
      this.stage === "reconciling" ||
      this.stage === "error" ||
      this.stage === "draining";
    this.emit({
      type: "session.config",
      sessionId: this.id,
      config: {
        model: this.target.model,
        models: models.map((id) => ({ id, label: id })),
        modes: [],
        thinkingOptions: [],
        settings: fields.map((field) => ({
          type: "select",
          id: field,
          label:
            (note
              ? `${field} (${this.stage}, effective ${this.target[field]}, generation ${this.generation})`
              : field) +
            (field === "account" &&
            (this.target.gateway || this.target.nativeProfileRef)
              ? " · " +
                pathLabel(this.target) +
                (this.readOnly ? " · indisponível" : "")
              : ""),
          value: preview?.[field] ?? this.target[field],
          options: (field === "model"
            ? models
            : [...new Set(this.options.targets.map((t) => t[field]))]
          ).map((value) => ({
            value,
            label:
              field === "account"
                ? accountOption(this.options.targets, visible, value)
                : value,
          })),
        })),
      },
    });
  }
  announce(changes: ProviderConfigChanges) {
    if (!this.active) return;
    try {
      const selection = resolveSelection(
        this.options.targets,
        this.target,
        this.requested,
        readSwitch(changes).changes,
      );
      this.stage = "switch-pending";
      this.publishConfig(selection.requested);
    } catch {
      /* The serialized request owns validation and the terminal reply. */
    }
  }

  private context(
    target: Target,
    prompt?: string,
    events = this.events,
  ): HandoffContext {
    // Local fixtures can declare an explicit byte envelope. An actual
    // model needs a trusted tokenizer or a conservative declared bound.
    // Never send host-only attempts to a runtime, even after a restart.
    events = events
      .filter((e) => !e.localOnly)
      .map((e, i) => ({ ...e, seq: i + 1 }));
    const size = target.contextBytes;
    if (
      !(
        target.id === this.target.id &&
        target.transport.kind === "harness" &&
        this.hasHarnessSeed(events)
      ) &&
      events.some(
        ({ item, toolEvidence }) =>
          item.type === "tool_call" &&
          (toolEvidence === "receipt_only" ||
            (item.id.startsWith("harness.") &&
              toolEvidence !== "portable_result")),
      )
    )
      throw new ContextRequired("Missing portable tool outcome");
    const capabilities = this.resolveLimits
      ? this.resolveLimits(target.id)
      : size == null
        ? undefined
        : {
            contextTokens: size,
            reservedOutputTokens: Math.floor(size / 8),
            reservedToolTokens: Math.floor(size / 8),
            measureTokens: (s: string) => Buffer.byteLength(s),
          };
    const result = buildHandoffContext({
      workspaceId: this.workspaceId,
      events,
      prompt,
      capabilities,
    });
    if (result.status !== "ready") throw new ContextRequired(result.reason);
    return result.handoff;
  }
  // A persistent gateway segment already consumed its initial import on
  // the first completed turn. Never prepend it again in the same generation.
  private hasHarnessSeed(events: PortableEvent[]) {
    return events.some(
      (e) =>
        e.generation === this.generation &&
        e.item.type === "assistant_message" &&
        e.item.id.startsWith("harness."),
    );
  }
  // The authorized Harness body includes the inert projection. Recover the
  // exact caller text on lookup, including after a partial timeline application.
  private encodeExisting(text: string, id: string) {
    const start = this.items.findIndex(
      (item) => item.type === "user_message" && item.clientMessageId === id,
    );
    const history = this.events.slice(0, start);
    return this.hasHarnessSeed(history)
      ? text
      : renderHandoffPrompt(this.context(this.target, text, history), text);
  }
  private originalText = (body: string, id: string) => {
    const start = this.items.findIndex(
      (item) => item.type === "user_message" && item.clientMessageId === id,
    );
    const history = start < 0 ? this.events : this.events.slice(0, start);
    if (this.hasHarnessSeed(history)) return body;
    if (!history.some((e) => !e.localOnly)) return body;
    return recoverHandoffPrompt(body, (prompt) =>
      this.context(this.target, prompt, history),
    );
  };
  private async prepare(
    target: Target,
    generation: number,
    handoff: HandoffContext,
    recovery?: { clientMessageId: string; text: string },
  ): Promise<RuntimeAdapter | undefined> {
    if (target.transport.kind === "harness") {
      await this.withHarness(target, generation, async ({ store }) => {
        if (store.pendingClaim(this.scope(target, generation)))
          throw new Error("Pending Harness effect");
      });
      return;
    }
    if (target.transport.kind === "codex") return;
    const transport =
      target.transport.kind === "pi-rpc"
        ? new PiRpcRuntime(target.transport, this.config.cwd, target.model)
        : this.launchJsonl(target, this.config.cwd);
    const adapter = new RequestAdapter(
      transport,
      {
        durableId: this.durableId,
        transportId: this.id,
        generation,
        targetId: target.id,
      },
      handoff,
      recovery,
    );
    try {
      if (this.restoring && generation === this.generation)
        await adapter.restore(target);
      else await adapter.open(target);
      return adapter;
    } catch (error) {
      await this.dispose(adapter);
      throw error;
    }
  }
  private async dispose(adapter?: RuntimeAdapter) {
    try {
      await adapter?.dispose();
    } catch (error) {
      this.lost = true;
      this.stage = "reconciling";
      throw error;
    }
  }

  async configure(
    raw: ProviderConfigChanges,
    requestId: string,
    atIngress = this.generation,
  ) {
    await this.journal.assertCurrent();
    const tx = readSwitch(raw);
    const existing = tx.id
      ? this.switches.find((op) => op.operationId === tx.id)
      : undefined;
    const source = existing
      ? this.options.targets.find((t) => t.id === existing.from)
      : this.target;
    if (!source) throw new Error("Unknown source");
    const { requested, effective: target } = resolveSelection(
      this.options.targets,
      source,
      existing ? undefined : this.requested,
      tx.changes,
    );
    if (existing) {
      if (
        !target ||
        existing.generation !== tx.version! + 1 ||
        existing.to !== target.id ||
        existing.targetDigest !== this.catalog.digest(target)
      )
        throw new Error("Conflicting switch retry");
      await this.journal.assertCurrent();
      this.publishConfig();
      return;
    }
    if ((tx.version ?? atIngress) !== this.generation)
      throw new Error("Stale switch generation");
    if (!target) {
      if (tx.id) throw new Error("Incomplete selection");
      this.stage = "switch-pending";
      this.requested = requested;
      this.publishConfig();
      return;
    }
    if (target.id === this.target.id) {
      if (tx.id) throw new Error("Switch requires a distinct destination");
      await this.catalog.validate(target);
      this.requested = undefined;
      if (this.stage === "switch-pending" || this.stage === "error")
        this.stage = "idle";
      this.publishConfig();
      return;
    }
    const operationId =
      tx.id ?? digest(JSON.stringify([this.id, requestId, this.generation]));
    try {
      await this.leased(async (lease) => {
        if (lease.pending() || this.stage === "reconciling") {
          this.stage = "reconciling";
          throw new Error("Pending workspace effect");
        }
        if (this.target.transport.kind === "harness") {
          const scope = this.scope();
          const store = this.target.gateway
            ? this.journals.get(this.target.id)
            : await this.withHarness(
                this.target,
                this.generation,
                async (binding) => binding.store,
              );
          if (store?.pendingClaim(scope))
            throw new Error("Pending Harness effect");
        }
        const binding = this.checkService(target);
        // A service can be relinked while another segment is active.
        if (
          this.priorTargets.has(target.id) &&
          this.priorTargets.get(target.id) !== this.catalog.digest(target) &&
          (target.gateway ||
            target.nativeProfileRef ||
            this.priorTargets.get(target.id))
        )
          throw new Error("Historical target identity changed");
        await this.catalog.validate(target);
        const context = this.context(target);
        this.stage = "draining";
        await this.dispose(this.runtime);
        this.runtime = undefined;
        this.stage = "preparing";
        const next = await this.prepare(target, this.generation + 1, context);
        this.stage = "committing";
        let version: number;
        try {
          version = await this.journal.switchTarget(
            this.generation,
            operationId,
            target.id,
            this.catalog.digest(target),
            binding,
          );
        } catch (error) {
          await this.dispose(next);
          throw error;
        }
        this.switches = [
          ...this.switches,
          {
            operationId,
            from: this.target.id,
            to: target.id,
            generation: version,
            afterSeq: this.events.length,
            targetDigest: this.catalog.digest(target),
          },
        ];
        this.generation = version;
        this.nativeState = undefined;
        if (binding) this.serviceBindings[binding.slot] = binding.principal;
        this.priorTargets.set(target.id, this.catalog.digest(target));
        this.runtime = next;
        this.installedSummaries = new Set(context.summarized);
        this.target = target;
        this.readOnly = false;
        this.restoring = false;
        this.requested = undefined;
        this.stage = "idle";
        this.publishPersistence();
        this.publishConfig();
      });
    } catch (error) {
      this.requested = undefined;
      if (this.stage !== "reconciling") this.stage = "error";
      this.publishConfig();
      throw error;
    }
  }
  interrupt() {
    const active = this.active;
    if (!active) return false;
    active.stopRequested = true;
    this.stage = "draining";
    this.publishConfig();
    if (this.codexLive && !active.interrupt) {
      active.interrupt = this.codexLive.interrupt();
      void active.interrupt.catch(() => {});
    } else if (this.runtime?.capabilities().interrupt && !active.interrupt) {
      active.interrupt = this.runtime.interrupt();
      void active.interrupt.catch(() => {});
    }
    return true;
  }
  async interrupted() {
    return this.active?.completed ?? false;
  }

  private async prepareCurrent(
    lease: WorkspaceLease,
    context: HandoffContext,
    nextId: string,
    nextText: string,
  ) {
    const pending = lease.pending();
    let recovery: { clientMessageId: string; text: string } | undefined;
    if (pending) {
      const transport = this.target.transport;
      if (
        !this.verifyRecovery ||
        !this.restoring ||
        this.runtime ||
        !this.owned(pending) ||
        transport.kind !== "jsonl" ||
        !transport.recoverOnOpen
      )
        throw new Error("Reconciliation required");
      const tail = this.items.at(-1);
      if (
        tail?.type !== "user_message" ||
        tail.clientMessageId !== pending.clientMessageId
      )
        throw new Error("Recovery intent not at tail");
      recovery = { clientMessageId: pending.clientMessageId, text: tail.text };
    }
    if (
      this.runtime &&
      context.summarized.some((id) => !this.installedSummaries.has(id))
    ) {
      throw new ContextRequired(
        "Installed history cannot be compacted in place",
      );
    }
    if (!this.runtime) {
      this.runtime = await this.prepare(
        this.target,
        this.generation,
        context,
        recovery,
      );
      this.installedSummaries = new Set(context.summarized);
      this.restoring = false;
    }
    if (pending) {
      const proof =
        this.runtime instanceof RequestAdapter
          ? this.runtime.recoveryTurn
          : undefined;
      try {
        if (
          !recovery ||
          !proof ||
          !this.verifyRecovery ||
          (await this.verifyRecovery(
            Object.freeze({
              ...pending,
              workspace: this.config.cwd,
              turnId: proof,
              bodyDigest: digest(JSON.stringify({ prompt: recovery.text })),
              nextId,
              nextBodyDigest: digest(JSON.stringify({ prompt: nextText })),
            }),
          )) !== true
        )
          throw new Error("No independent receipt");
        return pending;
      } catch (error) {
        this.lost = true;
        await this.dispose(this.runtime);
        this.runtime = undefined;
        throw error;
      }
    }
  }

  async prompt(prompt: ProviderPrompt, blocked = false) {
    const id = prompt.clientMessageId;
    const refuse = (code: string) =>
      this.emit({
        type: "session.prompt_result",
        sessionId: this.id,
        clientMessageId: id,
        result: {
          type: "failed",
          error: { code, message: "Prompt not admitted" },
        },
      });
    const messageKey = digest(JSON.stringify([this.durableId, id]));
    if (this.refusedIds.has(messageKey)) return refuse("DUPLICATE_MESSAGE");
    const previous = this.events.find(
      (e) => e.item.type === "user_message" && e.item.clientMessageId === id,
    );
    // Only a lookup of the same durable Harness operation may replay a
    // receipt. runHarnessTurn rejects any new dispatch for a committed ID.
    if (
      previous &&
      (this.target.transport.kind !== "harness" ||
        previous.generation !== this.generation)
    )
      return refuse("DUPLICATE_MESSAGE");
    if (blocked || this.requested) return refuse("SWITCH_NOT_COMMITTED");
    if (
      this.target.transport.kind === "codex" &&
      (this.lost ||
        this.nativeState?.pending ||
        prompt.delivery !== "auto" ||
        prompt.outputSchema != null)
    )
      return refuse("RECONCILIATION_REQUIRED");
    if (
      prompt.input.type !== "message" ||
      prompt.input.content.some((p) => p.type !== "text")
    )
      return refuse("context_required");
    const text = prompt.input.content
      .map((p) => (p.type === "text" ? p.text : ""))
      .join("\n");
    // Reject before dispatch. Paseo itself echoes the attempted message
    // and error live, so only emit the pair on a subsequent history replay.
    if (this.target.gateway) {
      try {
        if (this.readOnly) throw new Error("Unavailable account");
        await this.catalog.preflight(this.target);
        if (this.connectionClosing) return refuse("CONNECTION_CLOSED");
      } catch {
        if (this.connectionClosing) return refuse("CONNECTION_CLOSED");
        // An earlier accepted operation still owns its GET-only recovery.
        try {
          await this.leased(async (lease) => {
            const pending = this.journals
              .get(this.target.id)
              ?.pendingClaim(this.scope());
            if (lease.pending() || pending)
              throw new Error("Unresolved operation");
            if (previous) return;
            const pair = this.journal.refuse(id, text);
            this.events.push(...pair);
            this.items.push(...pair.map((e) => e.item));
            this.refusedIds.add(messageKey);
          });
        } catch {
          this.lost = true;
          this.stage = "reconciling";
          return refuse("RECONCILIATION_REQUIRED");
        }
        return refuse("ACCOUNT_UNAVAILABLE");
      }
    }
    const turnId = randomUUID();
    let finish!: (canceled: boolean) => void;
    const completed = new Promise<boolean>((resolve) => {
      finish = resolve;
    });
    this.active = { turnId, finish, completed };
    this.stage = "running";
    this.emit({
      type: "session.prompt_result",
      sessionId: this.id,
      clientMessageId: id,
      result: { type: "turn", turnId },
    });
    this.emit({
      type: "session.turn",
      sessionId: this.id,
      turnId,
      state: "started",
    });
    let canceled = false;
    try {
      await this.leased(async (lease) => {
        const intent = {
          conversationId: this.durableId,
          generation: this.generation,
          targetId: this.target.id,
          clientMessageId: id,
        };
        // A lookup reconstructs the original prefix in encodeExisting.
        // Never project a partially applied turn into its own request.
        const context = this.context(
          this.target,
          text,
          previous
            ? this.events.slice(0, this.events.indexOf(previous))
            : this.events,
        );
        if (this.target.transport.kind === "harness") {
          const held = lease.pending();
          return this.withHarness(
            this.target,
            this.generation,
            async (binding) => {
              const scope = this.scope();
              const { store } = binding;
              const prior = store.pendingClaim(scope);
              if (
                held &&
                (!this.owned(held) ||
                  !prior ||
                  !held.reservation ||
                  held.reservation.key !== prior.key ||
                  held.reservation.bodyDigest !== prior.bodyDigest ||
                  held.clientMessageId !== prior.scope.clientMessageId)
              )
                throw new Error("Workspace reconciliation required");
              if (
                prior &&
                prior.scope.clientMessageId !== id &&
                (!held || prior.status !== "uncertain")
              )
                throw new Error("Pending Harness effect");
              let claimed: Ownership | undefined;
              try {
                const applied = await runHarnessTurn(
                  async () => binding,
                  scope,
                  {
                    body: previous
                      ? this.encodeExisting(text, id)
                      : this.hasHarnessSeed(this.events)
                        ? text
                        : renderHandoffPrompt(context, text),
                    clientMessageId: id,
                  },
                  this.journal.base,
                  this.items,
                  (entry, evidence) => this.item(entry, true, evidence),
                  this.originalText,
                  undefined,
                  (reservation) => {
                    if (previous || held?.clientMessageId === id)
                      throw new Error("Unverified prior request");
                    const next = { ...intent, reservation };
                    if (held) lease.transfer(held, next);
                    else lease.claim(next);
                    claimed = next;
                  },
                );
                const responsible = claimed ?? held;
                if (
                  !applied ||
                  (responsible && applied !== responsible.reservation?.key)
                )
                  throw new Error("Unconfirmed application");
                if (responsible) lease.clear(responsible);
              } catch (error) {
                if (claimed && claimed.reservation) {
                  const record = await store.get(claimed.reservation.key);
                  if (
                    record.status === "reserved" &&
                    !record.anchor &&
                    !this.hasClient(id)
                  )
                    lease.clear(claimed);
                  else this.stage = "reconciling";
                }
                throw error;
              }
            },
          );
        }
        if (this.target.transport.kind === "codex") {
          let status;
          try {
            status = await this.nativeTurn(lease, { id, text, context });
          } catch (error) {
            if (lease.pending() || this.nativeState?.pending) {
              this.lost = true;
              this.stage = "reconciling";
            }
            throw error;
          }
          if (status === "interrupted") {
            canceled = true;
            throw new ConfirmedCancel("Interrupted");
          }
          if (status !== "completed") throw new ConfirmedTurnFailure("Failed");
          return;
        }
        await this.catalog.validate(this.target);
        const prior = await this.prepareCurrent(lease, context, id, text);
        await this.item({
          type: "user_message",
          id,
          clientMessageId: id,
          text,
        });
        if (prior) lease.transfer(prior, intent);
        else lease.claim(intent);
        try {
          const reply = await this.runtime!.prompt(text, id);
          for (const tool of reply.tools)
            await this.item({
              type: "tool_call",
              id: this.generation + "." + randomUUID(),
              callId: randomUUID(),
              name: tool.name,
              status: "completed",
              error: null,
              detail: { type: "plain_text", text: tool.output },
            });
          await this.item({
            type: "assistant_message",
            id: randomUUID(),
            text: reply.text,
          });
          lease.clear(intent);
        } catch (error) {
          if (
            error instanceof ConfirmedTurnFailure ||
            (error instanceof ConfirmedCancel &&
              this.active?.interrupt &&
              (await this.active.interrupt.then(
                () => true,
                () => false,
              )))
          ) {
            canceled = error instanceof ConfirmedCancel;
            lease.clear(intent);
          } else {
            this.lost = true;
            this.stage = "reconciling";
            await this.dispose(this.runtime);
            this.runtime = undefined;
          }
          throw error;
        }
      });
      this.stage = "idle";
      this.emit({
        type: "session.turn",
        sessionId: this.id,
        turnId,
        state: "completed",
      });
    } catch (error) {
      if (this.lost || this.needsReconciliation()) {
        this.stage = "reconciling";
        this.publishConfig();
      } else this.stage = canceled ? "idle" : "error";
      this.emit({
        type: "session.turn",
        sessionId: this.id,
        turnId,
        state: canceled ? "canceled" : "failed",
        ...(canceled
          ? {}
          : {
              error: {
                code:
                  error instanceof ContextRequired
                    ? "context_required"
                    : "RUNTIME_FAILED",
                message: "Runtime turn failed",
              },
            }),
      });
    } finally {
      finish(canceled);
      this.active = undefined;
    }
  }
  private needsReconciliation() {
    return this.stage === "reconciling";
  }
  async close() {
    try {
      await this.dispose(this.runtime);
    } finally {
      this.runtime = undefined;
      this.journal?.close();
    }
  }
}
