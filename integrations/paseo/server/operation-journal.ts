import { createHash, randomUUID } from "node:crypto";
import { mkdir, open as openFile, stat } from "node:fs/promises";
import { join, resolve } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { pathToFileURL } from "node:url";
import { z } from "zod";
import { consumeHarnessPermit } from "./harness-client.js";

const safeText = z.string().min(1).max(4096);
const keySchema = z.string().uuid();
const externalSchema = z
  .object({ sessionId: safeText, turnId: safeText, cursor: safeText })
  .strict();
const scopeSchema = z
  .object({
    agentId: safeText,
    conversationId: safeText,
    workspace: safeText,
    targetId: safeText,
    clientMessageId: safeText,
  })
  .strict();
const anchorSchema = scopeSchema
  .omit({ clientMessageId: true })
  .extend({
    sessionId: safeText,
    checkpoint: z.number().int().nonnegative().safe(),
  })
  .strict();
const eventId = z.string().regex(/^(0|[1-9][0-9]{0,19})$/);
const outcomeSchema = z
  .object({
    sessionId: safeText,
    idempotencyKey: keySchema,
    bodyDigest: z.string().regex(/^[0-9a-f]{64}$/),
    turnId: safeText,
    checkpoint: z.number().int().nonnegative().safe(),
    cursor: eventId,
    status: z.enum(["completed", "failed"]),
    events: z
      .array(
        z.object({ id: eventId, eventType: safeText, data: z.json() }).strict(),
      )
      .min(1)
      .max(10000),
  })
  .strict();
const intentSchema = scopeSchema
  .extend({
    generation: z.number().int().nonnegative().safe(),
    body: z.string().max(1024 * 1024),
  })
  .strict();
const recordSchema = z
  .object({
    version: z.literal(1),
    key: keySchema,
    scope: scopeSchema,
    generation: z.number().int().nonnegative().safe(),
    bodyDigest: z.string().regex(/^[0-9a-f]{64}$/),
    status: z.enum([
      "reserved",
      "dispatched",
      "uncertain",
      "completed",
      "failed",
      "prepared",
      "pending_apply",
      "applied",
    ]),
    external: externalSchema.optional(),
    anchor: anchorSchema.optional(),
    deviceId: safeText.optional(),
    baseUrl: safeText.optional(),
    outcome: outcomeSchema.optional(),
    appliedEventIds: z.array(eventId).optional(),
    pendingBody: intentSchema.shape.body.optional(),
  })
  .strict();
type Intent = z.infer<typeof intentSchema>;
type RecordData = z.infer<typeof recordSchema>;
const digest = (data: string) =>
  createHash("sha256").update(data).digest("hex");
function scopeHash(scope: RecordData["scope"]): string {
  return digest(
    JSON.stringify([
      scope.agentId,
      scope.conversationId,
      scope.workspace,
      scope.targetId,
      scope.clientMessageId,
    ]),
  );
}

/**
 * Only an authorized, session-bound Harness client may claim a dispatch.
 * The host must apply the result idempotently in durable storage. SQLite alone cannot
 * detect restoration of the entire local database to an older snapshot.
 */
export class OperationJournal {
  private closed = false;
  private constructor(private readonly db: DatabaseSync) {}

  /** Provisioning is explicit. Recovery never creates a missing DB or identity. */
  static async open(
    dir: string,
    mode: "provision" | "recover",
  ): Promise<OperationJournal> {
    if (mode !== "provision" && mode !== "recover")
      throw new Error(
        "RECONCILIATION_REQUIRED: explicit provision or recovery mode required",
      );
    const root = resolve(dir);
    const filename = join(root, "operations.sqlite");
    if (mode === "provision") {
      await mkdir(root, { recursive: true, mode: 0o700 });
      let file;
      try {
        file = await openFile(filename, "wx", 0o600);
      } catch (error) {
        throw new Error(
          "RECONCILIATION_REQUIRED: cannot provision existing or inaccessible journal",
          { cause: error },
        );
      }
      await file.close();
    } else {
      try {
        if (!(await stat(filename)).isFile())
          throw new Error("not a regular file");
      } catch (error) {
        throw new Error(
          "RECONCILIATION_REQUIRED: journal missing or inaccessible",
          { cause: error },
        );
      }
    }
    let db: DatabaseSync | undefined;
    try {
      // On Windows file mode does not establish a private ACL; deployment must
      // provision the state directory with a verified owner-only ACL separately.
      // `mode=rw` prevents SQLite from creating a replacement DB if the file
      // disappears between the existence check and the open call.
      const uri = pathToFileURL(filename);
      uri.searchParams.set("mode", "rw");
      db = new DatabaseSync(uri.href, { enableForeignKeyConstraints: true });
      db.exec(
        "PRAGMA busy_timeout=5000; PRAGMA journal_mode=DELETE; PRAGMA synchronous=FULL;",
      );
      if (mode === "provision") {
        db.exec(
          "BEGIN IMMEDIATE; CREATE TABLE metadata (id INTEGER PRIMARY KEY CHECK(id=1), version INTEGER NOT NULL CHECK(version=1), identity TEXT NOT NULL); CREATE TABLE operations (scope_hash TEXT PRIMARY KEY, operation_key TEXT NOT NULL UNIQUE, record TEXT NOT NULL); INSERT INTO metadata VALUES (1, 1, 'astrlink-operation-journal-v1'); COMMIT;",
        );
      }
      const meta = db
        .prepare("SELECT version, identity FROM metadata WHERE id = 1")
        .get() as { version?: number; identity?: string } | undefined;
      if (
        !meta ||
        meta.version !== 1 ||
        meta.identity !== "astrlink-operation-journal-v1"
      )
        throw new Error("invalid journal identity");
      // Verify both schema and physical consistency on every open. A valid but
      // old backup still requires an independently verified gateway checkpoint.
      const integrity = db.prepare("PRAGMA quick_check").get() as
        | { quick_check?: string }
        | undefined;
      if (integrity?.quick_check !== "ok")
        throw new Error("database integrity check failed");
      db.prepare(
        "SELECT scope_hash, operation_key, record FROM operations LIMIT 0",
      ).all();
      return new OperationJournal(db);
    } catch (error) {
      try {
        db?.close();
      } catch {
        /* Preserve original failure. */
      }
      throw new Error("RECONCILIATION_REQUIRED: invalid journal database", {
        cause: error,
      });
    }
  }

  private ensureOpen() {
    if (this.closed) throw new Error("JOURNAL_CLOSED");
  }
  private transaction<T>(action: () => T): T {
    this.ensureOpen();
    this.db.exec("BEGIN IMMEDIATE");
    try {
      const result = action();
      this.db.exec("COMMIT");
      return result;
    } catch (error) {
      try {
        this.db.exec("ROLLBACK");
      } catch {
        /* Preserve original failure. */
      }
      throw error;
    }
  }
  private parseRow(row: unknown): RecordData {
    if (!row || typeof row !== "object")
      throw new Error("RECONCILIATION_REQUIRED: operation not found");
    try {
      const value = row as {
        scope_hash: unknown;
        operation_key: unknown;
        record: unknown;
      };
      if (
        typeof value.scope_hash !== "string" ||
        typeof value.operation_key !== "string" ||
        typeof value.record !== "string"
      )
        throw new Error("invalid row");
      const record = recordSchema.parse(JSON.parse(value.record));
      if (
        scopeHash(record.scope) !== value.scope_hash ||
        record.key !== value.operation_key
      )
        throw new Error("scope or key mismatch");
      return record;
    } catch (error) {
      throw new Error("RECONCILIATION_REQUIRED: invalid journal record", {
        cause: error,
      });
    }
  }
  async reserve(raw: Intent): Promise<RecordData> {
    const {
      agentId,
      conversationId,
      workspace,
      targetId,
      clientMessageId,
      generation,
      body,
    } = intentSchema.parse(raw);
    const scope = {
      agentId,
      conversationId,
      workspace,
      targetId,
      clientMessageId,
    };
    const hash = scopeHash(scope);
    // Agreed gateway wire representation; do not hash the raw prompt alone.
    const bodyDigest = digest(JSON.stringify({ prompt: body }));
    return this.transaction(() => {
      const row = this.db
        .prepare(
          "SELECT scope_hash, operation_key, record FROM operations WHERE scope_hash=?",
        )
        .get(hash);
      if (row) {
        const existing = this.parseRow(row);
        if (existing.bodyDigest !== bodyDigest)
          throw new Error("IDEMPOTENCY_CONFLICT");
        return existing;
      }
      const record: RecordData = {
        version: 1,
        key: randomUUID(),
        scope,
        generation,
        bodyDigest,
        status: "reserved",
      };
      this.db
        .prepare(
          "INSERT INTO operations(scope_hash, operation_key, record) VALUES (?, ?, ?)",
        )
        .run(hash, record.key, JSON.stringify(record));
      return record;
    });
  }
  async get(key: string): Promise<RecordData> {
    this.ensureOpen();
    keySchema.parse(key);
    return this.parseRow(
      this.db
        .prepare(
          "SELECT scope_hash, operation_key, record FROM operations WHERE operation_key=?",
        )
        .get(key),
    );
  }
  private transition(
    key: string,
    mutate: (old: RecordData) => RecordData,
  ): void {
    keySchema.parse(key);
    this.transaction(() => {
      const old = this.parseRow(
        this.db
          .prepare(
            "SELECT scope_hash, operation_key, record FROM operations WHERE operation_key=?",
          )
          .get(key),
      );
      const next = recordSchema.parse(mutate(old));
      if (
        next.key !== old.key ||
        scopeHash(next.scope) !== scopeHash(old.scope)
      )
        throw new Error("RECONCILIATION_REQUIRED: immutable identity changed");
      const result = this.db
        .prepare(
          "UPDATE operations SET record=? WHERE operation_key=? AND scope_hash=?",
        )
        .run(JSON.stringify(next), key, scopeHash(old.scope));
      if (Number(result.changes) !== 1)
        throw new Error("RECONCILIATION_REQUIRED: operation changed");
    });
  }
  // Only the latest claim can still own this conversation. Earlier uncertain
  // turns may have been superseded by an explicitly authorized new request.
  pendingClaim(scope: Omit<Intent, "body" | "clientMessageId">) {
    this.ensureOpen();
    const row = this.db
      .prepare(
        `
      SELECT scope_hash,operation_key,record FROM operations
      WHERE json_extract(record,'$.scope.agentId')=?
        AND json_extract(record,'$.scope.conversationId')=?
        AND json_extract(record,'$.scope.workspace')=?
        AND json_extract(record,'$.scope.targetId')=?
        AND json_extract(record,'$.generation')=?
        AND json_extract(record,'$.anchor.checkpoint') IS NOT NULL
      ORDER BY json_extract(record,'$.anchor.checkpoint') DESC LIMIT 1
    `,
      )
      .get(
        scope.agentId,
        scope.conversationId,
        scope.workspace,
        scope.targetId,
        scope.generation,
      );
    if (!row) return;
    const op = this.parseRow(row);
    if (["dispatched", "uncertain", "pending_apply"].includes(op.status))
      return op;
  }
  pendingFor(scope: Omit<Intent, "body" | "clientMessageId">) {
    const op = this.pendingClaim(scope);
    if (op?.pendingBody === undefined) return;
    if (digest(JSON.stringify({ prompt: op.pendingBody })) !== op.bodyDigest)
      throw new Error("RECONCILIATION_REQUIRED: stored prompt mismatch");
    return { op, body: op.pendingBody };
  }
  uncertainFor(sessionId: string): RecordData[] {
    this.ensureOpen();
    return this.db
      .prepare(
        "SELECT scope_hash,operation_key,record FROM operations WHERE json_extract(record,'$.anchor.sessionId')=? AND json_extract(record,'$.status')='uncertain'",
      )
      .all(sessionId)
      .map((row) => this.parseRow(row));
  }
  /** Consumes a one-shot capability and commits the immutable claim before POST. */
  async claimDispatch(
    key: string,
    permit?: object,
    pendingBody?: string,
  ): Promise<void> {
    const approved = consumeHarnessPermit(this, key, permit);
    const anchor = anchorSchema.parse(approved.anchor);
    this.transition(key, (old) => {
      if (
        old.status !== "reserved" ||
        old.anchor ||
        old.generation !== approved.generation ||
        old.bodyDigest !== approved.bodyDigest ||
        (["agentId", "conversationId", "workspace", "targetId"] as const).some(
          (field) => old.scope[field] !== anchor[field],
        )
      )
        throw new Error("RECONCILIATION_REQUIRED: stale or mismatched claim");
      // This client owns the session exclusively, from checkpoint zero.
      // Never rebase local state silently onto a newer gateway checkpoint.
      const chain = new Set<number>();
      for (const row of this.db
        .prepare(
          "SELECT scope_hash,operation_key,record FROM operations WHERE json_extract(record,'$.anchor.sessionId')=?",
        )
        .all(anchor.sessionId)) {
        const prior = this.parseRow(row);
        if (
          !prior.anchor ||
          prior.baseUrl !== approved.baseUrl ||
          prior.deviceId !== approved.deviceId ||
          (
            ["agentId", "conversationId", "workspace", "targetId"] as const
          ).some((field) => prior.scope[field] !== anchor[field]) ||
          prior.anchor.checkpoint >= anchor.checkpoint ||
          chain.has(prior.anchor.checkpoint) ||
          !(
            (prior.status === "uncertain" &&
              approved.independent.has(prior.key)) ||
            (prior.status === "applied" &&
              prior.outcome &&
              prior.outcome.checkpoint === prior.anchor.checkpoint + 1 &&
              JSON.stringify(prior.appliedEventIds) ===
                JSON.stringify(prior.outcome.events.map((e) => e.id)))
          )
        )
          throw new Error(
            "RECONCILIATION_REQUIRED: unresolved or mismatched session operation",
          );
        chain.add(prior.anchor.checkpoint);
      }
      if (chain.size !== anchor.checkpoint)
        throw new Error("RECONCILIATION_REQUIRED: checkpoint gap");
      if (
        pendingBody !== undefined &&
        digest(JSON.stringify({ prompt: pendingBody })) !== old.bodyDigest
      )
        throw new Error("IDEMPOTENCY_CONFLICT");
      return {
        ...old,
        pendingBody,
        anchor,
        deviceId: approved.deviceId,
        baseUrl: approved.baseUrl,
        status: "dispatched",
      };
    });
  }
  /**
   * Persist a proposed remote anchor locally; this never authorizes a POST.
   * The caller must authenticate the gateway and verify its scoped checkpoint.
   * Until the end-to-end authorizer and private storage ACLs exist this seam is
   * suitable only for synthetic data and remains disconnected from dispatch.
   */
  async prepareClaim(
    key: string,
    raw: z.infer<typeof anchorSchema>,
  ): Promise<void> {
    const anchor = anchorSchema.parse(raw);
    this.transition(key, (old) => {
      if (
        (["agentId", "conversationId", "workspace", "targetId"] as const).some(
          (field) => old.scope[field] !== anchor[field],
        )
      )
        throw new Error("RECONCILIATION_REQUIRED: anchor scope mismatch");
      if (
        old.status === "prepared" &&
        JSON.stringify(old.anchor) === JSON.stringify(anchor)
      )
        return old;
      if (old.status !== "reserved")
        throw new Error("RECONCILIATION_REQUIRED: operation already claimed");
      return { ...old, status: "prepared", anchor };
    });
  }
  /** Caller must validate gateway authentication and the complete response first. */
  async recordOutcome(
    key: string,
    raw: z.infer<typeof outcomeSchema>,
  ): Promise<void> {
    const outcome = outcomeSchema.parse(raw);
    this.transition(key, (old) => {
      if (
        !old.anchor ||
        (old.status !== "prepared" &&
          old.status !== "dispatched" &&
          old.status !== "uncertain" &&
          old.status !== "pending_apply")
      )
        throw new Error("RECONCILIATION_REQUIRED: missing prepared anchor");
      if (
        outcome.idempotencyKey !== key ||
        outcome.sessionId !== old.anchor.sessionId ||
        outcome.bodyDigest !== old.bodyDigest ||
        outcome.checkpoint <= old.anchor.checkpoint ||
        (old.external &&
          (old.external.turnId !== outcome.turnId ||
            old.external.sessionId !== outcome.sessionId))
      )
        throw new Error("RECONCILIATION_REQUIRED: outcome binding mismatch");
      const ids = outcome.events.map((event) => event.id);
      if (old.deviceId) {
        const start = outcome.events[0]!;
        if (
          outcome.checkpoint !== old.anchor.checkpoint + 1 ||
          start.eventType !== "turn_started" ||
          !start.data ||
          typeof start.data !== "object" ||
          Array.isArray(start.data) ||
          start.data.idempotencyKey !== old.key ||
          start.data.deviceId !== old.deviceId ||
          outcome.events
            .slice(1, -1)
            .some((e) =>
              ["turn_started", "turn_completed", "turn_failed"].includes(
                e.eventType,
              ),
            )
        )
          throw new Error(
            "RECONCILIATION_REQUIRED: unauthenticated turn sequence",
          );
      }
      if (
        new Set(ids).size !== ids.length ||
        ids.some(
          (id, index) => index > 0 && BigInt(id) <= BigInt(ids[index - 1]!),
        ) ||
        ids.at(-1) !== outcome.cursor
      )
        throw new Error("RECONCILIATION_REQUIRED: invalid event cursor");
      const terminal = outcome.events.at(-1)!;
      if (
        terminal.eventType !==
          (outcome.status === "completed" ? "turn_completed" : "turn_failed") ||
        !terminal.data ||
        typeof terminal.data !== "object" ||
        Array.isArray(terminal.data) ||
        terminal.data.turnId !== outcome.turnId ||
        outcome.events.some(
          (event) =>
            !event.data ||
            typeof event.data !== "object" ||
            Array.isArray(event.data) ||
            event.data.turnId !== outcome.turnId,
        )
      )
        throw new Error("RECONCILIATION_REQUIRED: outcome turn mismatch");
      if (
        old.outcome &&
        JSON.stringify(old.outcome) !== JSON.stringify(outcome)
      )
        throw new Error("RECONCILIATION_REQUIRED: outcome changed");
      return { ...old, status: "pending_apply", outcome };
    });
  }
  /** Records a complete application receipt; it does not itself alter the host timeline. */
  async markApplied(key: string, eventIds: string[]): Promise<void> {
    const ids = z.array(eventId).parse(eventIds);
    this.transition(key, (old) => {
      if (
        !old.outcome ||
        (old.status !== "pending_apply" && old.status !== "applied")
      )
        throw new Error("RECONCILIATION_REQUIRED: outcome unavailable");
      const expected = old.outcome.events.map((event) => event.id);
      if (JSON.stringify(ids) !== JSON.stringify(expected))
        throw new Error("RECONCILIATION_REQUIRED: incomplete timeline receipt");
      return {
        ...old,
        pendingBody: undefined,
        status: "applied",
        appliedEventIds: ids,
      };
    });
  }
  async markDispatched(
    key: string,
    external: z.infer<typeof externalSchema>,
  ): Promise<void> {
    const value = externalSchema.parse(external);
    this.transition(key, (old) => {
      if (old.status !== "dispatched")
        throw new Error(
          "RECONCILIATION_REQUIRED: claim dispatch before external request",
        );
      if (
        old.external &&
        (old.external.sessionId !== value.sessionId ||
          old.external.turnId !== value.turnId ||
          old.external.cursor !== value.cursor)
      )
        throw new Error(
          "RECONCILIATION_REQUIRED: external binding already set",
        );
      return { ...old, external: value };
    });
  }
  async markUncertain(key: string): Promise<void> {
    this.transition(key, (old) => {
      if (
        !["reserved", "prepared", "dispatched", "uncertain"].includes(
          old.status,
        )
      )
        throw new Error("RECONCILIATION_REQUIRED");
      return { ...old, status: "uncertain" };
    });
  }
  async assertDispatchAllowed(_key: string): Promise<void> {
    throw new Error(
      "RECONCILIATION_REQUIRED: authenticated remote anchor not verified",
    );
  }
  async markReconciled(
    _key: string,
    _result: { status: string; cursor?: string },
  ): Promise<void> {
    // An authenticated scoped lookup, persisted complete outcome + cursor and
    // idempotent timeline receipt are required before a terminal state is legal.
    throw new Error(
      "RECONCILIATION_REQUIRED: verified result application unavailable",
    );
  }
  async close(): Promise<void> {
    if (!this.closed) {
      this.closed = true;
      this.db.close();
    }
  }
}
