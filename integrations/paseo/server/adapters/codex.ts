import { createHash, randomUUID } from "node:crypto";
import { mkdirSync, lstatSync, realpathSync } from "node:fs";
import { isAbsolute, join, resolve } from "node:path";
import { z } from "zod";
import type {
  ProviderPermissionResponse,
  ProviderTimelineItem,
} from "@getpaseo/plugin/server/provider";
import type { GatewayConnection } from "../astrlink-client.js";
import type { TargetSelection } from "../contracts.js";
import {
  codexItemId,
  projectCodexTurn,
  projectCodexCommand,
} from "./codex-projection.js";
import {
  launchCodexTransport,
  type CodexTransport,
} from "./codex-transport.js";

const provider = "astrlink-terminal";
const version = "0.180.0";
const id = z.string().min(1).max(256);
const digest = z.string().regex(/^[0-9a-f]{64}$/);
const pending = z
  .object({
    key: digest,
    clientId: z.uuid(),
    body: digest,
    offset: z.number().int().nonnegative(),
    turnId: id.optional(),
  })
  .strict();
const receipt = pending.extend({
  turnId: id,
  status: z.enum(["completed", "failed", "interrupted"]),
  output: digest,
});
export const codexCheckpoint = z
  .object({
    version: z.literal(version),
    scope: digest,
    threadId: id,
    history: z.array(receipt),
    pending: pending.optional(),
  })
  .strict();
export type CodexCheckpoint = z.infer<typeof codexCheckpoint>;
export type CodexIntent = z.infer<typeof pending>;
export const fingerprint = (input: unknown) =>
  createHash("sha256")
    .update(
      JSON.stringify(input, (_, value) =>
        value && typeof value === "object" && !Array.isArray(value)
          ? Object.fromEntries(
              Object.keys(value)
                .sort()
                .map((k) => [k, value[k]]),
            )
          : value,
      ),
    )
    .digest("hex");
export type CodexProfile = {
  command: string;
  supervisor?: string;
  launch?: typeof launchCodexTransport;
  // Server-owned reference. Never accept rules or executable paths in prompt settings.
  rules?: string;
};
type Hooks = {
  stream(item: ProviderTimelineItem): void;
  ask?(id: string, command: string): void;
  resolved(id: string): void;
};
type Result = ReturnType<typeof projectCodexTurn>;
type Row = Record<string, unknown>;
function requireValid(ok: unknown): asserts ok {
  if (!ok) throw new Error("Codex binding or receipt invalid");
}
function row(input: unknown): Row {
  requireValid(input && typeof input === "object" && !Array.isArray(input));
  return input as Row;
}

function sameDirectory(path: string) {
  const actual = realpathSync.native(path),
    wanted = resolve(path);
  return process.platform === "win32"
    ? actual.toLowerCase() === wanted.toLowerCase()
    : actual === wanted;
}
export function codexHome(root: string, scope: string) {
  digest.parse(scope);
  requireValid(
    isAbsolute(root) && lstatSync(root).isDirectory() && sameDirectory(root),
  );
  const dir = join(root, "codex-" + scope);
  mkdirSync(dir, { mode: 0o700, recursive: true });
  requireValid(!lstatSync(dir).isSymbolicLink() && sameDirectory(dir));
  return dir;
}

export function codexLaunchOptions(
  target: TargetSelection,
  connection: GatewayConnection,
  home: string,
) {
  const base = new URL(connection.baseUrl);
  const auth = connection.headers.Authorization;
  const service = connection.headers["X-AstrLink-Service"];
  requireValid(
    base.protocol === "http:" &&
      ["localhost", "127.0.0.1", "[::1]"].includes(base.hostname) &&
      base.pathname === "/v1" &&
      !base.username &&
      !base.password &&
      !base.search &&
      !base.hash,
  );
  requireValid(
    service === target.account &&
      /^[a-z][a-z0-9_-]+$/.test(service) &&
      /^Bearer [^\s]+$/.test(auth),
  );
  const key = "model_providers." + provider;
  const config: Record<string, string | number | boolean> = {
    model_provider: provider,
    model: target.model,
    approval_policy: "on-request",
    sandbox_mode: "read-only",
    "shell_environment_policy.inherit": "none",
    "features.unbounded_connection_retries": false,
    [key + ".name"]: "Local gateway",
    [key + ".base_url"]: connection.baseUrl,
    [key + ".wire_api"]: "responses",
    [key + ".env_key"]: "ASTRLINK_TERMINAL_TOKEN",
    [key + ".http_headers.X-AstrLink-Service"]: service,
    [key + ".supports_websockets"]: false,
    [key + ".request_max_retries"]: 0,
    [key + ".stream_max_retries"]: 0,
    "analytics.enabled": false,
  };
  const args = [
    "app-server",
    ...Object.entries(config).flatMap(([k, v]) => [
      "-c",
      k + "=" + JSON.stringify(v),
    ]),
  ];
  const env = {
    USERPROFILE: home,
    HOME: home,
    CODEX_HOME: home,
    APPDATA: home,
    LOCALAPPDATA: home,
    TEMP: home,
    TMP: home,
    PATH: process.env.SystemRoot
      ? join(process.env.SystemRoot, "System32")
      : home,
    SystemRoot: process.env.SystemRoot,
    WINDIR: process.env.WINDIR,
    ASTRLINK_TERMINAL_TOKEN: auth.slice(7),
  };
  return { args, env };
}

type Active = {
  clientId: string;
  text: string;
  turnId?: string;
  acknowledged: boolean;
  early: Row[];
  stream: Map<string, string>;
  tools: Map<string, string>;
  emitted: Map<string, string>;
  order: Map<string, string>;
  completed: Set<string>;
  permissions: Map<string, string | number>;
  terminal?: Row;
  done: Promise<Row>;
  finish: (turn: Row) => void;
  fail: (e: Error) => void;
  interrupted: boolean;
};

export class CodexRuntimeAdapter {
  private readonly transport: CodexTransport;
  private active?: Active;
  private dead = false;
  private secret: string;
  private threadId?: string;
  private readonly retired = new Set<string>();
  private readonly hooks?: Hooks;
  private readonly cwd: string;
  private readonly home: string;
  private readonly target: TargetSelection;
  private readonly profile: CodexProfile;
  constructor(options: {
    profile: CodexProfile;
    cwd: string;
    home: string;
    target: TargetSelection;
    connection: GatewayConnection;
    hooks?: Hooks;
  }) {
    const { profile, cwd, home, target, connection, hooks } = options;
    this.profile = profile;
    this.cwd = cwd;
    this.home = home;
    this.target = target;
    this.hooks = hooks;
    const { args, env } = codexLaunchOptions(target, connection, home);
    this.secret = env.ASTRLINK_TERMINAL_TOKEN;
    this.transport = (profile.launch ?? launchCodexTransport)({
      command: profile.command,
      args,
      cwd,
      env,
      supervisor: profile.supervisor,
      onMessage: (frame) => {
        try {
          this.receive(frame);
        } catch {
          this.abort();
        }
      },
      onDeath: () => this.abort(),
    });
  }
  private abort() {
    this.dead = true;
    this.active?.fail(new Error("Codex session requires reconciliation"));
  }
  async initialize() {
    const meta = row(
      await this.transport.request("initialize", {
        clientInfo: { name: "paseo", title: "Paseo", version: "0.14.0" },
        capabilities: { experimentalApi: false },
      }),
    );
    requireValid(
      typeof meta.userAgent === "string" &&
        /^[^\s/]+\/0\.180\.0(?:\s|$)/.test(meta.userAgent) &&
        meta.codexHome === this.home &&
        meta.platformOs === "windows",
    );
    this.transport.notify("initialized");
    const models = await this.pages("model/list", {
      modelProvider: provider,
      includeHidden: false,
    });
    requireValid(
      models.some((m) => m.model === this.target.model && m.hidden === false),
    );
    requireValid(!this.dead);
  }
  private async pages(method: string, params: Row) {
    const seen = new Set<string>(),
      result: Row[] = [];
    let cursor: string | undefined;
    for (let i = 0; i < 256; i++) {
      const page = row(
        await this.transport.request(method, {
          ...params,
          limit: 100,
          ...(cursor ? { cursor } : {}),
        }),
      );
      requireValid(Array.isArray(page.data));
      result.push(...page.data.map(row));
      if (page.nextCursor == null) return result;
      cursor = id.parse(page.nextCursor);
      requireValid(!seen.has(cursor));
      seen.add(cursor);
    }
    throw new Error("Codex pagination limit");
  }
  private checkThread(t: unknown, expect?: string) {
    const thread = row(t);
    const threadId = id.parse(thread.id);
    requireValid(
      (expect === undefined || threadId === expect) &&
        thread.cliVersion === version &&
        thread.ephemeral === false &&
        thread.cwd === this.cwd &&
        thread.modelProvider === provider,
    );
    requireValid(
      row(thread.status).type === "idle" ||
        row(thread.status).type === "notLoaded",
    );
    return threadId;
  }
  async open(state?: CodexCheckpoint) {
    const method = state ? "thread/resume" : "thread/start";
    if (state) await this.history(state);
    const open = row(
      await this.transport.request(method, {
        ...(state
          ? { threadId: state.threadId, excludeTurns: true }
          : { ephemeral: false }),
        model: this.target.model,
        modelProvider: provider,
        cwd: this.cwd,
        approvalPolicy: "on-request",
        sandbox: "read-only",
        ...(this.profile.rules
          ? { developerInstructions: this.profile.rules }
          : {}),
      }),
    );
    requireValid(
      open.model === this.target.model &&
        open.modelProvider === provider &&
        open.cwd === this.cwd &&
        open.approvalPolicy === "on-request" &&
        open.approvalsReviewer === "user" &&
        row(open.sandbox).type === "readOnly" &&
        row(open.sandbox).networkAccess === false &&
        row(row(open.thread).status).type === "idle",
    );
    this.threadId = this.checkThread(open.thread, state?.threadId);
    return this.threadId;
  }
  private async history(state: CodexCheckpoint, text?: string) {
    const { threadId } = state;
    const result = row(
      await this.transport.request("thread/read", {
        threadId,
        includeTurns: false,
      }),
    );
    this.checkThread(result.thread, threadId);
    const turns = await this.pages("thread/turns/list", {
      threadId,
      itemsView: "full",
      sortDirection: "asc",
    });
    requireValid(
      turns.length === state.history.length + (state.pending ? 1 : 0),
    );
    const used = new Set<string>(),
      receipts = new Set<string>();
    for (const [i, t] of turns.entries()) {
      const old = state.history[i];
      const expected = old ?? state.pending;
      requireValid(
        expected &&
          !used.has(expected.clientId) &&
          t.itemsView === "full" &&
          Array.isArray(t.items),
      );
      used.add(expected.clientId);
      const users = t.items
        .map(row)
        .filter((item) => item.type === "userMessage");
      requireValid(users.length === 1 && Array.isArray(users[0].content));
      const body = row(users[0].content[0]).text;
      requireValid(
        typeof body === "string" && fingerprint(body) === expected.body,
      );
      const projected = projectCodexTurn(t, {
        ...expected,
        text: body,
        secret: this.secret,
      });
      requireValid(!receipts.has(projected.turnId));
      receipts.add(projected.turnId);
      this.retired.add(projected.turnId);
      if (!old) {
        requireValid(text === body);
        return projected;
      }
      requireValid(
        projected.status === old.status &&
          fingerprint(projected.items) === old.output,
      );
    }
  }
  async recover(state: CodexCheckpoint, text: string, liveTerminal = false) {
    requireValid(state.pending);
    const result = await this.history(state, text);
    // The server can normalize inProgress to interrupted after process
    // death. Only a witnessed terminal or a completed result proves closure.
    requireValid(result && (liveTerminal || result.status === "completed"));
    return result;
  }
  private receive(frame: Row) {
    if (this.dead) return;
    const active = this.active;
    const method = frame.method;
    if (!active || active.terminal) {
      if (frame.id !== undefined) this.abort();
      return;
    }
    const p = row(frame.params ?? {});
    if (!active.acknowledged) {
      if (active.early.length >= 128)
        throw new Error("Early notification limit");
      active.early.push(frame);
      return;
    }
    if (method === "serverRequest/resolved") {
      if (p.threadId !== this.threadId) return;
      for (const [opaque, serverId] of active.permissions)
        if (serverId === p.requestId) {
          active.permissions.delete(opaque);
          this.hooks?.resolved(opaque);
        }
      return;
    }
    const turnId =
      method === "turn/completed" || method === "turn/started"
        ? row(p.turn).id
        : p.turnId;
    if (p.threadId !== this.threadId || turnId !== active.turnId) {
      if (frame.id !== undefined) throw new Error("Wrong request owner");
      return;
    }
    if (frame.id !== undefined) {
      const rpc = frame.id;
      requireValid(typeof rpc === "string" || typeof rpc === "number");
      if (method === "item/fileChange/requestApproval") {
        this.transport.reply(rpc, { decision: "decline" });
        return;
      }
      if (method === "item/permissions/requestApproval") {
        this.transport.reply(rpc, { permissions: {}, scope: "turn" });
        return;
      }
      requireValid(method === "item/commandExecution/requestApproval");
      const item = id.parse(p.itemId);
      const command = active.tools.get(item);
      if (
        !command ||
        active.interrupted ||
        !this.hooks?.ask ||
        p.command !== command ||
        p.cwd !== this.cwd ||
        p.kind !== "command" ||
        p.additionalPermissions != null ||
        p.networkApprovalContext != null ||
        command.includes(this.secret) ||
        command.length > 4096 ||
        /[\p{Cc}\p{Cf}]/u.test(command)
      ) {
        this.transport.reply(rpc, { decision: "decline" });
        return;
      }
      if (p.availableDecisions != null) {
        requireValid(Array.isArray(p.availableDecisions));
        if (
          !p.availableDecisions.includes("accept") ||
          !p.availableDecisions.includes("decline")
        ) {
          if (p.availableDecisions.includes("decline"))
            this.transport.reply(rpc, { decision: "decline" });
          else if (p.availableDecisions.includes("cancel"))
            this.transport.reply(rpc, { decision: "cancel" });
          else throw new Error("No safe decision");
          return;
        }
      }
      const opaque = randomUUID();
      active.permissions.set(opaque, rpc);
      this.hooks.ask(opaque, command);
      return;
    }
    if (method === "item/started") {
      const item = row(p.item);
      if (item.type === "commandExecution" || item.type === "agentMessage") {
        const native = id.parse(item.id);
        requireValid(!active.order.has(native));
        active.order.set(native, active.order.size + ":" + item.type);
        if (
          item.type === "commandExecution" &&
          typeof item.command === "string"
        )
          active.tools.set(native, item.command);
      }
    } else if (method === "item/completed") {
      const item = row(p.item);
      if (item.type !== "commandExecution" && item.type !== "agentMessage")
        return;
      const native = id.parse(item.id),
        ordinal = active.order.get(native);
      requireValid(
        ordinal?.endsWith(":" + item.type) && !active.completed.has(native),
      );
      active.completed.add(native);
      const key = codexItemId(active.clientId, ordinal!);
      if (item.type === "commandExecution") {
        requireValid(active.tools.delete(native));
        const output = projectCodexCommand(item, key, this.secret);
        active.emitted.set(key, fingerprint(output));
        this.hooks?.stream(output);
      }
      if (item.type === "agentMessage") {
        const expected = active.stream.get(String(item.id));
        requireValid(
          typeof item.text === "string" &&
            item.text.length > 0 &&
            !item.text.includes(this.secret) &&
            (expected === undefined || item.text.startsWith(expected)),
        );
        const output = {
          type: "assistant_message" as const,
          id: key,
          text: item.text,
        };
        active.emitted.set(key, fingerprint(output));
      }
    } else if (method === "item/agentMessage/delta") {
      const nativeId = id.parse(p.itemId);
      requireValid(typeof p.delta === "string" && p.delta.length > 0);
      const ordinal = active.order.get(nativeId);
      requireValid(
        ordinal?.endsWith(":agentMessage") && !active.completed.has(nativeId),
      );
      const text = (active.stream.get(nativeId) ?? "") + p.delta;
      requireValid(text.length <= 1024 * 1024 && !text.includes(this.secret));
      active.stream.set(nativeId, text);
      // Avoid buffering ordinary single-letter prefixes of a token scheme.
      for (let i = 4; i <= Math.min(text.length, this.secret.length); i++)
        if (text.endsWith(this.secret.slice(0, i))) return;
      this.hooks?.stream({
        type: "assistant_message",
        id: codexItemId(active.clientId, ordinal!),
        text,
      });
    } else if (method === "turn/completed") {
      requireValid(active.permissions.size === 0);
      const terminal = row(p.turn);
      requireValid(
        ["completed", "interrupted", "failed"].includes(
          String(terminal.status),
        ),
      );
      active.terminal = terminal;
      active.finish(terminal);
    }
  }
  answer(opaque: string, response: ProviderPermissionResponse) {
    const active = this.active;
    const rpc = active?.permissions.get(opaque);
    if (this.dead || !active || active.interrupted || rpc === undefined)
      return false;
    active.permissions.delete(opaque);
    const allow =
      response.behavior === "allow" &&
      !response.updatedInput &&
      !response.updatedPermissions?.length &&
      !response.selectedActionId;
    this.transport.reply(rpc, { decision: allow ? "accept" : "decline" });
    this.hooks?.resolved(opaque);
    return true;
  }
  async interrupt() {
    const a = this.active;
    if (!a || a.interrupted || a.terminal) return;
    requireValid(!this.dead);
    a.interrupted = true;
    if (a.turnId) await this.sendInterrupt(a);
  }
  private async sendInterrupt(a: Active) {
    for (const [opaque, rpc] of a.permissions) {
      a.permissions.delete(opaque);
      this.transport.reply(rpc, { decision: "cancel" });
      this.hooks?.resolved(opaque);
    }
    z.object({})
      .strict()
      .parse(
        await this.transport.request("turn/interrupt", {
          threadId: this.threadId,
          turnId: a.turnId,
        }),
      );
  }
  async prompt(
    state: CodexCheckpoint,
    text: string,
    bind: (turnId: string) => void,
  ): Promise<Result> {
    const op = state.pending;
    requireValid(
      !this.dead &&
        !this.active &&
        this.threadId === state.threadId &&
        op &&
        !op.turnId &&
        fingerprint(text) === op.body,
    );
    let finish!: (v: Row) => void, fail!: (e: Error) => void;
    const done = new Promise<Row>((ok, no) => {
      finish = ok;
      fail = no;
    });
    void done.catch(() => undefined);
    const a: Active = {
      clientId: op.clientId,
      text,
      acknowledged: false,
      early: [],
      tools: new Map(),
      stream: new Map(),
      emitted: new Map(),
      order: new Map(),
      completed: new Set(),
      permissions: new Map(),
      interrupted: false,
      finish,
      fail,
      done,
    };
    this.active = a;
    const deadline = setTimeout(() => this.abort(), 300000);
    try {
      const ack = row(
        await this.transport.request("turn/start", {
          threadId: this.threadId,
          clientUserMessageId: a.clientId,
          input: [{ type: "text", text, text_elements: [] }],
        }),
      );
      const turn = row(ack.turn);
      a.turnId = id.parse(turn.id);
      requireValid(
        !this.dead &&
          turn.status === "inProgress" &&
          !this.retired.has(a.turnId),
      );
      bind(a.turnId);
      a.acknowledged = true;
      if (a.interrupted) await this.sendInterrupt(a);
      for (const f of a.early) this.receive(f);
      a.early = [];
      const terminal = await done;
      requireValid(!this.dead);
      const projected = await this.recover(
        { ...state, pending: { ...op, turnId: a.turnId } },
        text,
        true,
      );
      requireValid(projected.status === terminal.status);
      for (const [nativeId, prefix] of a.stream) {
        const item = projected.items.find(
          (t) => t.id === codexItemId(a.clientId, a.order.get(nativeId)!),
        );
        requireValid(
          item?.type === "assistant_message" && item.text.startsWith(prefix),
        );
      }
      for (const [itemId, stamp] of a.emitted) {
        const item = projected.items.find((i) => i.id === itemId);
        requireValid(item && fingerprint(item) === stamp);
      }
      return projected;
    } finally {
      clearTimeout(deadline);
      for (const opaque of a.permissions.keys()) this.hooks?.resolved(opaque);
      this.active = undefined;
    }
  }
  async dispose() {
    this.abort();
    await this.transport.close();
  }
}
