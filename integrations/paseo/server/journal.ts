import {
  codexCheckpoint,
  fingerprint,
  type CodexCheckpoint,
} from "./adapters/codex.js";
import { ProviderEventSchema } from "@getpaseo/plugin/server/provider";
import { createHash } from "node:crypto";
import {
  closeSync,
  fstatSync,
  fsyncSync,
  ftruncateSync,
  lstatSync,
  mkdirSync,
  openSync,
  readFileSync,
  realpathSync,
  renameSync,
  unlinkSync,
  writeFileSync,
} from "node:fs";
import { dirname, isAbsolute, join, resolve } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { isDeepStrictEqual } from "node:util";
import { z } from "zod";
import {
  displayId,
  manifestSchema,
  type PortableEvent as TimelineEvent,
} from "./contracts.js";

const natural = z.number().int().nonnegative().safe();
const digestSchema = z.string().regex(/^[a-f0-9]{64}$/);
const opaque = z
  .string()
  .min(1)
  .max(512)
  .regex(/^[A-Za-z0-9._:-]+$/)
  .refine(
    (value) =>
      !/^(?:sk-|gh[pousr]_|github_pat_|eyJ[\w-]+\.[\w-]+\.|AKIA[A-Z0-9]{16}|(?:api[_-]?key|token|password|secret):)/i.test(
        value,
      ),
  );
const toolEvidenceSchema = z.enum(["receipt_only", "portable_result"]);
export type ToolEvidence = z.infer<typeof toolEvidenceSchema>;
const eventMeta = z
  .object({
    generation: natural,
    seq: natural.positive(),
    turnId: opaque,
    segmentId: opaque,
    eventId: opaque,
    timestamp: z.string().optional(),
    localOnly: z.literal("account_refusal").optional(),
    toolEvidence: toolEvidenceSchema.optional(),
    attachments: z
      .array(z.string().regex(/^sha256:[a-f0-9]{64}$/))
      .max(128)
      .optional(),
    digest: z.string().regex(/^[a-f0-9]{64}$/),
  })
  .strict();
const transaction = z
  .object({
    operationId: opaque,
    targetDigest: digestSchema.optional(),
    from: displayId,
    to: displayId,
    generation: natural.positive(),
    afterSeq: natural,
  })
  .strict();
const checkpointV2 = manifestSchema
  .extend({
    version: z.literal(2),
    workspaceId: digestSchema,
    targetDigest: digestSchema.optional(),
    initialTargetDigest: digestSchema.optional(),
    serviceBindings: z.record(digestSchema, digestSchema).optional(),
    refusedIds: z.array(digestSchema).optional(),
    codex: codexCheckpoint.optional(),
    initialTargetId: displayId,
    initialGeneration: natural,
    switches: z.array(transaction),
    records: z.array(eventMeta),
  })
  .strict();
export const checkpointSchema = z.union([manifestSchema, checkpointV2]);
type Checkpoint = z.infer<typeof checkpointV2>;
type Identity = {
  stateDirectory: string;
  cwd: string;
  sessionId: string;
  agentId: string;
};
type Coordinates = { turnId?: string; segmentId?: string; eventId?: string };
export type PortableEvent = TimelineEvent &
  Coordinates & {
    seq?: number;
    generation?: number;
    localOnly?: "account_refusal";
    toolEvidence?: ToolEvidence;
    attachments?: readonly string[];
  };
export type ServiceBinding = Readonly<{ slot: string; principal: string }>;
export type JournalState = {
  serviceBindings?: Record<string, string>;
  refusedIds?: string[];
  codex?: CodexCheckpoint;
  initialTargetId: string;
  initialTargetDigest?: string;
  targetId: string;
  targetDigest?: string;
  generation: number;
  events: PortableEvent[];
  switches: Checkpoint["switches"];
};

const refusalText = "[System Error] Prompt not admitted";
const maxRecord = 4 * 1024 * 1024;
const maxCheckpoint = 32 * 1024 * 1024;
const maxTranscript = 256 * 1024 * 1024;
const sha = (s: string) => createHash("sha256").update(s).digest("hex");
class JournalError extends Error {}
function fail(reason = "invalid or incomplete transcript"): never {
  throw new JournalError("Conversation journal: " + reason);
}
function check(condition: unknown): asserts condition {
  if (!condition) fail();
}

function inspect(path: string) {
  return lstatSync(path, { throwIfNoEntry: false });
}
// Resolve on every open and before each CAS. Persisting only the alias lets
// the same text point to a different workspace after a process restart.
export function workspaceKey(cwd: string): string {
  try {
    const real = realpathSync.native(cwd);
    check(inspect(real)?.isDirectory());
    return sha(process.platform === "win32" ? real.toLowerCase() : real);
  } catch {
    fail("workspace unavailable");
  }
}
function samePath(path: string) {
  const real = realpathSync.native(path);
  return process.platform === "win32"
    ? real.toLowerCase() === path.toLowerCase()
    : real === path;
}
// The configured root is a local owner-only plugin directory. On Windows the
// installer must enforce that ACL. Validate every component before mkdir, so
// a junction cannot redirect creation of even a missing descendant.
function directory(path: string, create: boolean) {
  const parent = dirname(path);
  if (path !== parent) directory(parent, create);
  if (!inspect(path)) {
    check(create);
    try {
      mkdirSync(path, { mode: 0o700 });
    } catch (err) {
      if ((err as NodeJS.ErrnoException).code !== "EEXIST") throw err;
    }
  }
  const info = inspect(path);
  check(info?.isDirectory() && !info.isSymbolicLink() && samePath(path));
}
function regular(path: string) {
  const info = inspect(path);
  if (info)
    check(
      info.isFile() &&
        !info.isSymbolicLink() &&
        info.nlink === 1 &&
        samePath(path),
    );
  return info;
}
function withFile<T>(
  path: string,
  mode: "r" | "r+" | "wx" | "a",
  work: (fd: number) => T,
): T {
  const before = regular(path);
  if (mode !== "wx") check(before);
  const fd = openSync(path, mode, 0o600);
  try {
    const info = fstatSync(fd);
    check(info.isFile() && info.nlink === 1);
    if (before) check(before.ino === info.ino && before.dev === info.dev);
    return work(fd);
  } finally {
    closeSync(fd);
  }
}
function read(path: string, limit: number) {
  return withFile(path, "r", (fd) => {
    if (fstatSync(fd).size > limit) fail("storage limit exceeded");
    return readFileSync(fd);
  });
}
function write(path: string, data: string, mode: "wx" | "a" = "wx") {
  withFile(path, mode, (fd) => {
    writeFileSync(fd, data);
    fsyncSync(fd);
  });
}
function syncDirectory(root: string) {
  // Node cannot fsync a directory handle on Windows. Both data files have
  // already been flushed before the same-directory replace.
  if (process.platform === "win32") return;
  const fd = openSync(root, "r");
  try {
    fsyncSync(fd);
  } finally {
    closeSync(fd);
  }
}
function mutex(path: string, mode: "reader" | "writer") {
  for (const ext of ["", "-journal", "-wal", "-shm"]) regular(path + ext);
  const db = new DatabaseSync(path);
  try {
    db.exec("PRAGMA busy_timeout=0");
    db.exec(
      mode === "writer"
        ? "BEGIN EXCLUSIVE"
        : "BEGIN; SELECT count(*) FROM sqlite_master",
    );
    return db;
  } catch {
    db.close();
    fail("in use or conflicting writer");
  }
}
function cleanEvent(event: unknown, id: string) {
  const result = ProviderEventSchema.safeParse(event);
  if (
    !result.success ||
    result.data.type !== "timeline.item" ||
    result.data.sessionId !== id
  )
    fail();
  return result.data;
}
function identity(meta: Coordinates) {
  return JSON.stringify([meta.segmentId, meta.eventId]);
}
function itemDigest(
  event: TimelineEvent,
  evidence?: ToolEvidence,
  localOnly?: PortableEvent["localOnly"],
) {
  if (localOnly) {
    check(
      !evidence &&
        (event.item.type === "user_message" ||
          event.item.type === "assistant_message"),
    );
    return sha(JSON.stringify([event.sessionId, event.item, localOnly]));
  }
  if (evidence !== undefined) check(event.item.type === "tool_call");
  return sha(
    JSON.stringify(
      evidence === undefined
        ? [event.sessionId, event.item]
        : [event.sessionId, event.item, evidence],
    ),
  );
}
function recordFor(
  event: TimelineEvent,
  generation: number,
  seq: number,
  previous?: z.infer<typeof eventMeta>,
  coordinates: Coordinates = {},
  attachments?: readonly string[],
  toolEvidence?: ToolEvidence,
  localOnly?: PortableEvent["localOnly"],
) {
  const segmentId = coordinates.segmentId ?? "g" + generation;
  const turnId =
    coordinates.turnId ??
    (event.item.type !== "user_message" && previous?.segmentId === segmentId
      ? previous.turnId
      : event.item.id);
  return eventMeta.parse({
    generation,
    seq,
    turnId,
    segmentId,
    eventId: coordinates.eventId ?? event.item.id,
    ...(event.timestamp !== undefined ? { timestamp: event.timestamp } : {}),
    ...(attachments ? { attachments } : {}),
    ...(toolEvidence ? { toolEvidence } : {}),
    // The SDK's legacy timestamp is optional. Never infer one during replay.
    ...(localOnly ? { localOnly } : {}),
    digest: itemDigest(event, toolEvidence, localOnly),
  });
}
function validateHistory(checkpoint: Checkpoint) {
  let generation = checkpoint.initialGeneration,
    target = checkpoint.initialTargetId,
    targetDigest = checkpoint.initialTargetDigest,
    position = 0;
  const operations = new Set<string>(),
    seen = new Set<string>(),
    segments = new Map<string, number>();
  function advance(to: number) {
    check(to >= position && to <= checkpoint.count);
    while (position < to) {
      const meta = checkpoint.records[position++];
      check(meta.seq === position && meta.generation === generation);
      const key = identity(meta);
      check(!seen.has(key));
      seen.add(key);
      const prior = segments.get(meta.segmentId);
      check(prior === undefined || prior === generation);
      segments.set(meta.segmentId, generation);
    }
  }
  check(checkpoint.records.length === checkpoint.count);
  for (const change of checkpoint.switches) {
    advance(change.afterSeq);
    check(
      change.from === target &&
        change.to !== target &&
        change.generation === generation + 1 &&
        !operations.has(change.operationId),
    );
    target = change.to;
    if (targetDigest !== undefined) check(change.targetDigest !== undefined);
    targetDigest = change.targetDigest;
    generation = change.generation;
    operations.add(change.operationId);
  }
  advance(checkpoint.count);
  check(
    generation === checkpoint.generation &&
      target === checkpoint.targetId &&
      targetDigest === checkpoint.targetDigest,
  );
}

/**
 * The .jsonl file stays a pure SDK timeline for the existing Harness verifier.
 * The atomically replaced checkpoint indexes its committed prefix. Nothing
 * outside that prefix is a receipt. SQLite holds process-lifetime locks only,
 * never the transcript. Gateway audit retention has no effect on this store.
 */
export class ConversationJournal {
  readonly base: string;
  private readonly root: string;
  private readonly binding: Pick<Identity, "sessionId" | "agentId" | "cwd">;
  private reader?: DatabaseSync;
  private revision?: string;
  constructor({ stateDirectory, sessionId, agentId, cwd }: Identity) {
    check(
      isAbsolute(stateDirectory) &&
        !stateDirectory.split(/[\\/]/).includes("..") &&
        isAbsolute(cwd),
    );
    check(
      displayId.safeParse(sessionId).success &&
        displayId.safeParse(agentId).success,
    );
    this.root = resolve(stateDirectory);
    this.base = join(this.root, sha(sessionId));
    this.binding = { sessionId, agentId, cwd };
  }
  close() {
    this.reader?.close();
    this.reader = undefined;
    this.revision = undefined;
  }
  private guarded<T>(
    mode: "create" | "restore" | "commit" | "delete",
    fn: () => T,
  ): T {
    try {
      if (mode === "commit") check(this.reader && this.revision);
      else check(!this.reader);
      directory(this.root, mode === "create");
      const lock = mutex(this.base + ".writer", "writer");
      try {
        if (mode !== "delete" && regular(this.base + ".deleted"))
          fail("history deleted");
        if (mode === "restore" || mode === "create") {
          this.reader = mutex(this.base + ".live", "reader");
          try {
            return fn();
          } catch (err) {
            this.close();
            throw err;
          }
        }
        return fn();
      } finally {
        lock.close();
      }
    } catch (err) {
      if (err instanceof JournalError) throw err;
      // Do not pass through raw filenames, malformed JSON, zod values or SQL.
      fail("storage operation rejected");
    }
  }
  private load(recover = false) {
    const raw = read(this.base + ".json", maxCheckpoint).toString("utf8");
    if (this.revision !== undefined && sha(raw) !== this.revision)
      fail("stale revision");
    const parsed = checkpointSchema.parse(JSON.parse(raw));
    check(
      parsed.sessionId === this.binding.sessionId &&
        parsed.agentId === this.binding.agentId &&
        parsed.cwd === this.binding.cwd,
    );
    const workspaceId = workspaceKey(parsed.cwd);
    if (parsed.version === 1) {
      // Legacy manifests bind a literal path only. Never assign a link's
      // current target retroactively. Require a direct, unredirected path.
      check(!parsed.cwd.split(/[\\/]/).includes(".."));
      directory(resolve(parsed.cwd), false);
    } else if (parsed.workspaceId !== workspaceId)
      fail("workspace identity changed");
    const checkpoint: Checkpoint =
      parsed.version === 1
        ? {
            ...parsed,
            version: 2,
            workspaceId,
            initialGeneration: parsed.generation,
            initialTargetId: parsed.targetId,
            switches: [],
            records: [],
          }
        : parsed;
    const transcript = read(this.base + ".jsonl", maxTranscript);
    const events: PortableEvent[] = [];
    const decoder = new TextDecoder("utf-8", { fatal: true });
    let offset = 0;
    for (let n = 0; n < checkpoint.count; n++) {
      const end = transcript.indexOf(10, offset);
      check(end >= offset && end - offset <= maxRecord);
      const event = cleanEvent(
        JSON.parse(decoder.decode(transcript.subarray(offset, end))),
        checkpoint.sessionId,
      );
      if (parsed.version === 1)
        checkpoint.records.push(
          recordFor(event, parsed.generation, n + 1, checkpoint.records.at(-1)),
        );
      const meta = checkpoint.records[n];
      check(
        meta &&
          (event.timestamp === undefined ||
            event.timestamp === meta.timestamp) &&
          meta.digest === itemDigest(event, meta.toolEvidence, meta.localOnly),
      );
      events.push({
        ...event,
        seq: meta.seq,
        turnId: meta.turnId,
        segmentId: meta.segmentId,
        eventId: meta.eventId,
        generation: meta.generation,
        ...(meta.localOnly ? { localOnly: meta.localOnly } : {}),
        ...(meta.attachments ? { attachments: meta.attachments } : {}),
        ...(meta.toolEvidence ? { toolEvidence: meta.toolEvidence } : {}),
      });
      offset = end + 1;
    }
    // A local rejection is indivisible even if a manifest was truncated
    // to a prefix consisting of individually valid rows.
    for (let i = 0; i < events.length; i++) {
      const first = events[i];
      if (!first.localOnly) continue;
      const user = first.item;
      check(user.type === "user_message" && user.clientMessageId === user.id);
      const notice = events[++i];
      check(
        notice?.localOnly === first.localOnly &&
          notice.generation === first.generation &&
          notice.turnId === first.turnId &&
          notice.item.type === "assistant_message" &&
          notice.item.id === "local-refusal-" + sha(user.id) &&
          notice.item.text === refusalText &&
          checkpoint.refusedIds?.includes(
            sha(JSON.stringify([checkpoint.sessionId, user.id])),
          ),
      );
    }
    validateHistory(checkpoint);
    // Validate the persisted execution ledger against every committed row
    // before trimming an interrupted append. Never trim away a bound request.
    const native = checkpoint.codex;
    if (native) {
      const receipts = new Set<string>(),
        keys = new Set<string>(),
        clients = new Set<string>();
      let cursor = checkpoint.switches.at(-1)?.afterSeq ?? 0;
      const skipRefusal = () => {
        while (events[cursor]?.localOnly) cursor++;
      };
      const validateUser = (r: {
        offset: number;
        key: string;
        clientId: string;
      }) => {
        skipRefusal();
        check(cursor === r.offset);
        const event = events[cursor++];
        check(
          event?.generation === checkpoint.generation &&
            event.turnId === r.key &&
            event.item.type === "user_message" &&
            event.item.clientMessageId &&
            r.key === fingerprint([native.scope, event.item.clientMessageId]),
        );
        check(!keys.has(r.key) && !clients.has(r.clientId));
        keys.add(r.key);
        clients.add(r.clientId);
      };
      for (const entry of native.history) {
        validateUser(entry);
        check(!receipts.has(entry.turnId));
        receipts.add(entry.turnId);
        const start = cursor;
        while (events[cursor]?.turnId === entry.key) cursor++;
        check(
          fingerprint(events.slice(start, cursor).map((e) => e.item)) ===
            entry.output,
        );
      }
      if (native.pending) validateUser(native.pending);
      else skipRefusal();
      check(cursor === events.length);
    }
    if (offset !== transcript.length && !recover)
      fail("uncommitted transcript tail");
    check(workspaceKey(checkpoint.cwd) === checkpoint.workspaceId);
    return {
      checkpoint,
      events,
      raw,
      offset,
      length: transcript.length,
      legacy: parsed.version === 1,
    };
  }
  private store(
    checkpoint: Checkpoint,
    previous?: ReturnType<ConversationJournal["load"]>,
    row?: string,
  ) {
    validateHistory(checkpoint);
    check(workspaceKey(checkpoint.cwd) === checkpoint.workspaceId);
    const encoded = JSON.stringify(checkpointV2.parse(checkpoint));
    if (Buffer.byteLength(encoded) > maxCheckpoint)
      fail("checkpoint capacity exceeded");
    if (
      row &&
      (Buffer.byteLength(row) > maxRecord ||
        Buffer.byteLength(row) + (previous?.offset ?? 0) > maxTranscript)
    )
      fail("record capacity exceeded");
    const tmp = this.base + ".json.tmp",
      path = this.base + ".json";
    const log = this.base + ".jsonl";
    const orphan = !previous && regular(log);
    // A first creation can lose the process after syncing the empty file.
    // Only resume the same staged identity. A log with data, or without a
    // matching checkpoint, is never another conversation's empty journal.
    if (orphan) {
      check(
        orphan.size === 0 &&
          read(tmp, maxCheckpoint).toString("utf8") === encoded,
      );
      withFile(tmp, "r+", fsyncSync);
      withFile(log, "r+", fsyncSync);
    } else if (regular(tmp)) unlinkSync(tmp);
    // The original v1 manifest and the append-only prefix it points to remain
    // available for rollback. A read-only v1 open does not change the format.
    if (previous?.legacy) {
      const backup = this.base + ".v1";
      if (!regular(backup)) write(backup, previous.raw);
      check(read(backup, maxCheckpoint).toString("utf8") === previous.raw);
    }
    if (!orphan) write(tmp, encoded);
    try {
      if (!previous && !orphan) write(log, "");
      else if (row) write(log, row, "a");
      if (previous)
        check(read(path, maxCheckpoint).toString("utf8") === previous.raw);
      else check(!regular(path) && regular(log)?.size === 0);
      renameSync(tmp, path);
      syncDirectory(this.root);
      this.revision = sha(encoded);
    } finally {
      if (previous && regular(tmp)) unlinkSync(tmp);
    }
  }
  async create(
    targetId: string,
    targetDigest?: string,
    binding?: ServiceBinding,
  ): Promise<JournalState> {
    return this.guarded("create", () => {
      check(!regular(this.base + ".json") && !regular(this.base + ".v1"));
      const checkpoint: Checkpoint = {
        version: 2,
        ...this.binding,
        workspaceId: workspaceKey(this.binding.cwd),
        targetId,
        initialTargetId: targetId,
        ...(targetDigest !== undefined
          ? { targetDigest, initialTargetDigest: targetDigest }
          : {}),
        generation: 0,
        initialGeneration: 0,
        ...(binding
          ? { serviceBindings: { [binding.slot]: binding.principal } }
          : {}),
        count: 0,
        switches: [],
        records: [],
      };
      this.store(checkpoint);
      return {
        generation: 0,
        initialTargetId: targetId,
        initialTargetDigest: targetDigest,
        serviceBindings: checkpoint.serviceBindings,
        targetId,
        targetDigest,
        events: [],
        switches: [],
      };
    });
  }
  async restore(expectedGeneration: number): Promise<JournalState> {
    return this.guarded("restore", () => {
      const { checkpoint, events, offset, length, raw } = this.load(true);
      const { generation, targetId, switches } = checkpoint;
      // Persistence publication may lag a committed switch. Allow only a
      // generation inside the verified chain, never a future/unknown one.
      check(
        Number.isSafeInteger(expectedGeneration) &&
          expectedGeneration >= checkpoint.initialGeneration &&
          expectedGeneration <= generation,
      );
      if (length > offset) {
        withFile(this.base + ".jsonl", "r+", (fd) => {
          check(fstatSync(fd).size === length);
          ftruncateSync(fd, offset);
          fsyncSync(fd);
        });
      }
      this.revision = sha(raw);
      return {
        initialTargetId: checkpoint.initialTargetId,
        initialTargetDigest: checkpoint.initialTargetDigest,
        serviceBindings: checkpoint.serviceBindings,
        refusedIds: checkpoint.refusedIds,
        codex: checkpoint.codex,
        generation,
        targetId,
        targetDigest: checkpoint.targetDigest,
        events,
        switches,
      };
    });
  }
  // The host retains human attempts on rejection. Persist both local rows
  // and their replay guard under a single checkpoint, without a model turn.
  refuse(id: string, text: string): PortableEvent[] {
    return this.guarded("commit", () => {
      const previous = this.load();
      const { checkpoint } = previous;
      const { sessionId, generation } = checkpoint;
      const ids = (checkpoint.refusedIds ??= []);
      const key = sha(JSON.stringify([sessionId, id]));
      check(!ids.includes(key));
      ids.push(key);
      const timestamp = new Date().toISOString();
      const items: TimelineEvent["item"][] = [
        { type: "user_message", id, clientMessageId: id, text },
        {
          type: "assistant_message",
          id: "local-refusal-" + sha(id),
          text: refusalText,
        },
      ];
      const pair: PortableEvent[] = [];
      let rows = "";
      for (const item of items) {
        const event = cleanEvent(
          { type: "timeline.item", sessionId, item, timestamp },
          sessionId,
        );
        const meta = recordFor(
          event,
          generation,
          ++checkpoint.count,
          checkpoint.records.at(-1),
          {
            turnId: key,
            eventId: sha(item.id),
            segmentId: "local." + generation,
          },
          undefined,
          undefined,
          "account_refusal",
        );
        checkpoint.records.push(meta);
        rows += JSON.stringify(event) + "\n";
        pair.push({
          ...event,
          localOnly: "account_refusal",
          seq: meta.seq,
          generation,
          segmentId: meta.segmentId,
          turnId: key,
          eventId: meta.eventId,
        });
      }
      this.store(checkpoint, previous, rows);
      return pair;
    });
  }
  // Only the manifest rename makes a native intent or its complete output
  // visible. A crash leaves either a recoverable intent or a committed receipt.
  codexCommit(
    generation: number,
    expected: CodexCheckpoint | undefined,
    next: CodexCheckpoint,
    turnId: string,
    items: TimelineEvent["item"][],
  ): PortableEvent[] {
    return this.guarded("commit", () => {
      const previous = this.load();
      const { checkpoint } = previous;
      check(
        checkpoint.generation === generation &&
          isDeepStrictEqual(checkpoint.codex, expected),
      );
      const state = codexCheckpoint.parse(next);
      check(
        !expected ||
          (expected.threadId === state.threadId &&
            expected.scope === state.scope),
      );
      if (!expected?.pending) {
        check(
          state.pending &&
            items.length === 1 &&
            items[0].type === "user_message" &&
            state.pending.offset === checkpoint.count &&
            !state.pending.turnId,
        );
        check(isDeepStrictEqual(expected?.history ?? [], state.history));
      } else {
        const prior = expected.pending;
        if (state.pending) {
          check(
            !items.length &&
              !prior.turnId &&
              state.pending.turnId &&
              isDeepStrictEqual(
                { ...prior, turnId: state.pending.turnId },
                state.pending,
              ),
          );
          check(isDeepStrictEqual(expected.history, state.history));
        } else {
          const r = state.history.at(-1);
          check(
            r &&
              r.clientId === prior.clientId &&
              r.key === prior.key &&
              r.offset === prior.offset &&
              r.body === prior.body &&
              (!prior.turnId || prior.turnId === r.turnId),
          );
          check(
            isDeepStrictEqual(expected.history, state.history.slice(0, -1)),
          );
        }
      }
      const written: PortableEvent[] = [];
      let rows = "";
      for (const item of items) {
        const event = cleanEvent(
          {
            type: "timeline.item",
            sessionId: checkpoint.sessionId,
            item,
            timestamp: new Date().toISOString(),
          },
          checkpoint.sessionId,
        );
        const meta = recordFor(
          event,
          generation,
          ++checkpoint.count,
          checkpoint.records.at(-1),
          { turnId, eventId: item.id, segmentId: "g" + generation },
        );
        checkpoint.records.push(meta);
        rows += JSON.stringify(event) + "\n";
        written.push({
          ...event,
          generation,
          seq: meta.seq,
          segmentId: meta.segmentId,
          eventId: meta.eventId,
          turnId,
        });
      }
      checkpoint.codex = state;
      this.store(checkpoint, previous, rows || undefined);
      return written;
    });
  }
  async assertCurrent(): Promise<void> {
    this.guarded("commit", () => {
      this.load();
    });
  }
  async append(
    input: PortableEvent,
    coordinates: Coordinates = {},
  ): Promise<boolean> {
    return this.guarded("commit", () => {
      const previous = this.load();
      const { checkpoint } = previous;
      const { generation, sessionId } = checkpoint;
      if (input.generation !== undefined)
        check(input.generation === generation);
      const event = cleanEvent(input, sessionId);
      const meta = recordFor(
        event,
        generation,
        checkpoint.count + 1,
        checkpoint.records.at(-1),
        { ...input, ...coordinates },
        input.attachments,
        input.toolEvidence,
      );
      const prior = checkpoint.records.find(
        (entry) => identity(entry) === identity(meta),
      );
      if (prior) {
        check(
          prior.generation === generation &&
            prior.digest === meta.digest &&
            isDeepStrictEqual(prior.attachments, meta.attachments),
        );
        if (coordinates.turnId || input.turnId)
          check(prior.turnId === meta.turnId);
        return false;
      }
      if (input.seq !== undefined) check(input.seq === meta.seq);
      checkpoint.records.push(meta);
      checkpoint.count++;
      this.store(checkpoint, previous, JSON.stringify(event) + "\n");
      return true;
    });
  }
  async switchTarget(
    expectedGeneration: number,
    operationId: string,
    targetId: string,
    targetDigest?: string,
    binding?: ServiceBinding,
  ): Promise<number> {
    return this.guarded("commit", () => {
      const previous = this.load();
      const { checkpoint } = previous;
      const replay = checkpoint.switches.find(
        (entry) => entry.operationId === operationId,
      );
      if (replay) {
        check(
          replay.generation === expectedGeneration + 1 &&
            targetId === replay.to &&
            replay.targetDigest === targetDigest,
        );
        return replay.generation;
      }
      if (checkpoint.generation !== expectedGeneration)
        fail("generation conflict");
      if (binding) {
        const bindings = (checkpoint.serviceBindings ??= {});
        check(
          !Object.hasOwn(bindings, binding.slot) ||
            bindings[binding.slot] === binding.principal,
        );
        bindings[binding.slot] = binding.principal;
      }
      check(!checkpoint.codex?.pending);
      delete checkpoint.codex;
      checkpoint.generation++;
      checkpoint.switches.push({
        generation: checkpoint.generation,
        operationId,
        ...(targetDigest !== undefined ? { targetDigest } : {}),
        from: checkpoint.targetId,
        to: targetId,
        afterSeq: checkpoint.count,
      });
      checkpoint.targetId = targetId;
      if (targetDigest !== undefined) checkpoint.targetDigest = targetDigest;
      this.store(checkpoint, previous);
      return checkpoint.generation;
    });
  }
  // Retain transcript and attachment references until explicit deletion after
  // every reader has closed. The owner clears session.persistence on null.
  // Never unlink external files or shared blobs addressed by attachment IDs.
  async deleteHistory(expectedGeneration: number): Promise<null> {
    return this.guarded("delete", () => {
      const lock = mutex(this.base + ".live", "writer");
      try {
        const stamp = sha(
          JSON.stringify([
            this.binding.sessionId,
            this.binding.agentId,
            this.binding.cwd,
            workspaceKey(this.binding.cwd),
            expectedGeneration,
          ]),
        );
        const deleted = this.base + ".deleted";
        if (regular(deleted))
          check(read(deleted, 64).toString("utf8") === stamp);
        else {
          check(this.load(true).checkpoint.generation === expectedGeneration);
          write(deleted, stamp);
          syncDirectory(this.root);
        }
        for (const ext of [".json", ".json.tmp", ".v1", ".jsonl"]) {
          const file = this.base + ext;
          if (regular(file)) unlinkSync(file);
        }
        syncDirectory(this.root);
        return null;
      } finally {
        lock.close();
      }
    });
  }
}
