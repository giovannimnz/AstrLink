import type {
  CodexLaunch,
  CodexTransport,
} from "../../server/adapters/codex-transport.js";

type Mode =
  | "regenerate"
  | "wrong-stream"
  | "steer"
  | "early"
  | "duplicate"
  | "normal"
  | "lost-ack"
  | "normalized"
  | "uncertain"
  | "permission"
  | "failed"
  | "interrupt"
  | "conflict"
  | "partial"
  | "invalid-network"
  | "missing-network"
  | "bad-state"
  | "version";
type RecordValue = Record<string, unknown>;
type RpcID = string | number;
type Turn = {
  id: string;
  items: RecordValue[];
  itemsView: "full" | "notLoaded";
  status: "inProgress" | "completed" | "interrupted" | "failed";
  error: { message: string } | null;
};
type Thread = {
  id: string;
  cwd: string;
  home: string;
  turns: Turn[];
};
function record(value: unknown): RecordValue {
  if (typeof value !== "object" || !value || Array.isArray(value))
    throw new Error("Invalid fixture request");
  return value as RecordValue;
}

function model(id: string) {
  return {
    id,
    model: id,
    displayName: id,
    description: "Synthetic model",
    hidden: false,
    isDefault: id === "gpt-5.4",
    defaultReasoningEffort: "medium",
    supportedReasoningEfforts: [
      { reasoningEffort: "medium", description: "Default" },
    ],
  };
}

// Only the thread history outlives a transport. There is deliberately no
// server-side deduplication: an erroneous second dispatch counts a second effect.
export function codexFixture() {
  const threads = new Map<string, Thread>();
  let sequence = 0;
  const next = () =>
    "01a20000-0000-7000-8000-" + String(++sequence).padStart(12, "0");
  const state = {
    mode: "normal" as Mode,
    launches: [] as CodexLaunch[],
    frames: [] as Array<{ method: string; params: any }>,
    replies: [] as Array<{ id: RpcID; result: any }>,
    effects: 0,
    onStarted: undefined as (() => void) | undefined,
    beforeThread: undefined as (() => Promise<void>) | undefined,
    availableDecisions: undefined as string[] | undefined,
    launch,
  };
  return state;

  function launch(input: CodexLaunch): CodexTransport {
    state.launches.push(input);
    const home = input.env.CODEX_HOME ?? input.cwd;
    let initialized = false;
    let ready = false;
    let closed = false;
    let approval: { id: RpcID; decide: (choice: unknown) => void } | undefined;
    const current = (thread: Thread) =>
      thread.turns.find((t) => t.status === "inProgress");
    const lookup = (id: unknown) => {
      const thread = typeof id === "string" ? threads.get(id) : undefined;
      if (!thread || thread.home !== home || thread.cwd !== input.cwd)
        throw new Error("No matching fixture thread");
      return thread;
    };
    function describe(thread: Thread) {
      return {
        id: thread.id,
        sessionId: thread.id,
        projectId: null,
        cwd: thread.cwd,
        cliVersion: "0.180.0",
        modelProvider: "astrlink-terminal",
        model: "gpt-5.4",
        source: "appServer",
        ephemeral: false,
        preview: "",
        createdAt: 1800000000,
        updatedAt: 1800000000,
        status:
          state.mode === "normalized" && thread.turns.length > 0
            ? { type: "notLoaded" }
            : current(thread)
              ? { type: "active", activeFlags: [] }
              : { type: state.mode === "bad-state" ? ["idle"] : "idle" },
        turns: [],
      };
    }
    function open(thread: Thread) {
      return {
        thread: describe(thread),
        model: "gpt-5.4",
        modelProvider: "astrlink-terminal",
        cwd: thread.cwd,
        approvalPolicy: "on-request",
        approvalsReviewer: "user",
        sandbox: {
          type: "readOnly",
          ...(state.mode === "missing-network"
            ? {}
            : {
                networkAccess:
                  state.mode === "invalid-network" ? "true" : false,
              }),
        },
      };
    }
    function page(thread: Thread, params: RecordValue) {
      if (params.itemsView !== "full" || params.sortDirection !== "asc")
        throw new Error("Expected chronological full items");
      const offset =
        params.cursor == null ? 0 : Number(String(params.cursor).split(":")[1]);
      if (
        !Number.isSafeInteger(offset) ||
        offset < 0 ||
        (params.cursor != null && params.cursor !== thread.id + ":" + offset)
      )
        throw new Error("Invalid fixture cursor");
      const rows = structuredClone(thread.turns.slice(offset, offset + 1));
      if (state.mode === "regenerate")
        for (const t of rows) for (const item of t.items) item.id = next();
      const last = rows[0];
      if (last && offset === thread.turns.length - 1) {
        if (state.mode === "duplicate")
          last.items.push({ ...last.items[0], id: next() });
        if (state.mode === "steer")
          last.items.push({ ...last.items[0], id: next(), clientId: next() });
        if (state.mode === "normalized")
          Object.assign(last, { status: "interrupted", completedAt: null });
        if (state.mode === "partial") {
          last.itemsView = "notLoaded";
          last.items = [];
        }
        if (state.mode === "conflict") {
          // Keep the original correlation ID and change only the body.
          last.items[0]!.content = [
            { type: "text", text: "different fixture body", text_elements: [] },
          ];
        }
      }
      return {
        data: rows,
        nextCursor:
          offset + 1 < thread.turns.length
            ? thread.id + ":" + (offset + 1)
            : null,
      };
    }

    function start(thread: Thread, params: RecordValue) {
      const clientId = params.clientUserMessageId;
      const content = params.input;
      if (
        typeof clientId !== "string" ||
        !clientId ||
        !Array.isArray(content) ||
        !content.length ||
        !content.every((c) => c?.type === "text" && typeof c.text === "string")
      )
        throw new Error("Expected a correlated text turn");
      if (current(thread)) throw new Error("Unresolved fixture turn");
      const mode = state.mode;
      const turn: Turn = {
        id: next(),
        status: "inProgress",
        items: [],
        itemsView: "full",
        error: null,
      };
      thread.turns.push(turn);
      const ack = {
        turn: { ...structuredClone(turn), itemsView: "notLoaded" },
      };
      const threadId = thread.id;
      const turnId = turn.id;
      const user = {
        type: "userMessage",
        id: next(),
        clientId,
        content: structuredClone(content),
      };
      const tool = {
        type: "commandExecution",
        id: next(),
        cwd: thread.cwd,
        command: "fixture-effect",
        commandActions: [],
        status: "inProgress",
        aggregatedOutput: null as string | null,
        exitCode: null as number | null,
      };
      const assistant = {
        type: "agentMessage",
        id: next(),
        text: "",
        phase: "final_answer",
      };
      const drop = [
        "lost-ack",
        "normalized",
        "uncertain",
        "conflict",
        "partial",
        "duplicate",
      ].includes(mode);
      const running = () => !closed && turn.status === "inProgress";
      const emit = (method: string, data: RecordValue) => {
        if (!closed && !drop)
          input.onMessage({
            method,
            params: structuredClone({ threadId, ...data }),
          });
      };
      const begin = (item: RecordValue) => {
        turn.items.push(item);
        emit("item/started", { turnId, item, startedAtMs: Date.now() });
      };
      const end = (item: RecordValue) =>
        emit("item/completed", { turnId, item, completedAtMs: Date.now() });
      function finish(status: Turn["status"]) {
        if (!running()) return;
        turn.status = status;
        if (status === "failed")
          turn.error = { message: "Synthetic turn failure" };
        emit("turn/completed", {
          turn: {
            ...turn,
            items: turn.items
              .filter((i) => i.type === "agentMessage")
              .slice(-1),
            itemsView: "summary",
          },
        });
      }
      function decide(choice: unknown) {
        if (!running()) return;
        if (choice === "accept" || choice === "acceptForSession") {
          state.effects++;
          tool.status = "completed";
          tool.aggregatedOutput = "fixture-effect-complete";
          tool.exitCode = 0;
        } else {
          tool.status = "declined";
        }
        end(tool);
        if (choice === "cancel") return finish("interrupted");
        if (!running() || mode === "normalized" || mode === "uncertain") return;
        begin(assistant);
        for (const delta of ["a", "a", "b"]) {
          if (!running()) return;
          assistant.text += delta;
          emit("item/agentMessage/delta", {
            turnId,
            itemId: assistant.id,
            delta,
          });
        }
        if (mode === "wrong-stream") assistant.text = "not-the-stream";
        end(assistant);
        finish("completed");
      }
      function stream() {
        if (!running()) return;
        state.onStarted?.();
        emit("turn/started", {
          turn: { ...turn, items: [], itemsView: "notLoaded" },
        });
        begin(user);
        end(user);
        if (!running() || mode === "interrupt") return;
        if (mode === "failed") return finish("failed");
        begin(tool);
        if (mode !== "permission") return decide("accept");
        if (!running()) return;
        const id = next();
        approval = { id, decide };
        input.onMessage({
          id,
          method: "item/commandExecution/requestApproval",
          params: {
            threadId,
            turnId,
            itemId: tool.id,
            approvalId: null,
            kind: "command",
            command: tool.command,
            cwd: thread.cwd,
            commandActions: [],
            startedAtMs: Date.now(),
            availableDecisions: state.availableDecisions,
          },
        });
      }
      if (drop) {
        stream();
        closed = true;
        const error = new Error("Fixture died before acknowledgement");
        input.onDeath(error);
        throw error;
      }
      if (mode === "early") {
        stream();
        emit("turn/completed", {
          turn: { ...turn, items: [], itemsView: "notLoaded" },
        });
      } else setImmediate(stream);
      return ack;
    }

    return {
      async request(method, raw) {
        if (closed) throw new Error("Closed fixture");
        const params = record(raw ?? {});
        state.frames.push({ method, params: structuredClone(params) });
        if (method === "initialize" && !initialized) {
          initialized = true;
          return {
            userAgent:
              "codex-cli/" +
              (state.mode === "version"
                ? "0.181.0 (client/0.180.0)"
                : "0.180.0"),
            codexHome: home,
            platformFamily: "windows",
            platformOs: "windows",
          };
        }
        if (!ready) throw new Error("Missing initialization handshake");
        switch (method) {
          case "model/list":
            if (params.cursor == null)
              return { data: [model("fixture-other")], nextCursor: "second" };
            if (params.cursor !== "second")
              throw new Error("Invalid model cursor");
            return { data: [model("gpt-5.4")], nextCursor: null };
          case "thread/start": {
            await state.beforeThread?.();
            const id = next();
            const thread = { id, home, cwd: input.cwd, turns: [] };
            threads.set(id, thread);
            return open(thread);
          }
          case "thread/resume":
            if (params.excludeTurns !== true)
              throw new Error("Unexpected resume history");
            return open(lookup(params.threadId));
          case "thread/read":
            if (params.includeTurns !== false)
              throw new Error("Expected metadata only");
            return { thread: describe(lookup(params.threadId)) };
          case "thread/turns/list":
            return page(lookup(params.threadId), params);
          case "turn/start":
            return start(lookup(params.threadId), params);
          case "turn/interrupt": {
            const thread = lookup(params.threadId);
            const turn = current(thread);
            if (!turn || turn.id !== params.turnId)
              throw new Error("Uncorrelated interrupt");
            approval = undefined;
            turn.status = "interrupted";
            setImmediate(() => {
              if (!closed)
                input.onMessage({
                  method: "turn/completed",
                  params: {
                    threadId: thread.id,
                    turn: {
                      ...structuredClone(turn),
                      items: [],
                      itemsView: "notLoaded",
                    },
                  },
                });
            });
            return {};
          }
          default:
            throw new Error("Unexpected fixture request");
        }
      },
      notify(method, params) {
        if (closed || !initialized || ready || method !== "initialized")
          throw new Error("Unexpected notification");
        state.frames.push({ method, params: structuredClone(params) });
        ready = true;
      },
      reply(id, result) {
        if (closed || !approval || id !== approval.id)
          throw new Error("Unknown fixture approval");
        const { decision } = record(result);
        if (
          !["accept", "acceptForSession", "decline", "cancel"].includes(
            String(decision),
          )
        )
          throw new Error("Unsupported decision");
        const pending = approval;
        approval = undefined;
        state.replies.push({ id, result: structuredClone(result) });
        setImmediate(() => pending.decide(decision));
      },
      async close() {
        closed = true;
        approval = undefined;
      },
    };
  }
}
