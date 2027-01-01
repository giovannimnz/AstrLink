import { spawn, type ChildProcessWithoutNullStreams } from "node:child_process";
import { lstatSync } from "node:fs";
import { dirname, isAbsolute } from "node:path";
import { requireProcessClose } from "../pi-rpc.js";

type Id = string | number;
type Message = Record<string, unknown>;

export interface CodexTransport {
  request(method: string, params: unknown): Promise<unknown>;
  notify(method: string, params?: unknown): void;
  reply(id: Id, result: unknown): void;
  close(): Promise<void>;
}

export interface CodexLaunch {
  command: string;
  args: readonly string[];
  cwd: string;
  /** Complete, server-provided environment for this segment only. */
  env: Readonly<Record<string, string | undefined>>;
  /** Absolute path supplied by the trusted server, never session settings. */
  supervisor?: string;
  onMessage: (message: Message) => void;
  onDeath: (error: Error) => void;
}

const maxFrame = 8 * 1024 * 1024;
const maxPending = 64;
const maxServerIds = 16384;
const invalid = () => new Error("Invalid Codex RPC frame");

function isRecord(value: unknown): value is Message {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

function isId(value: unknown): value is Id {
  return typeof value === "string"
    ? value.length > 0 && value.length <= 256
    : typeof value === "number" && Number.isSafeInteger(value);
}

function start(input: CodexLaunch): ChildProcessWithoutNullStreams {
  const { command, args, cwd, supervisor } = input;
  // A direct-child exit alone cannot attest termination of native tool
  // processes. Enable other platforms only with an equivalent tree barrier.
  if (
    process.platform !== "win32" ||
    !supervisor ||
    !isAbsolute(supervisor) ||
    !isAbsolute(command) ||
    !isAbsolute(cwd) ||
    input.env === process.env
  )
    throw new Error("Codex requires an isolated Windows launch");

  try {
    for (const path of [supervisor, command]) {
      if (!lstatSync(dirname(path)).isDirectory() || !lstatSync(path).isFile())
        throw new Error();
    }
    const env: NodeJS.ProcessEnv = Object.create(null);
    const seen = new Set<string>();
    for (const [key, value] of Object.entries(input.env)) {
      if (value === undefined) continue;
      const name = key.toUpperCase();
      if (
        seen.has(name) ||
        !key ||
        key.includes("=") ||
        key.includes("\0") ||
        value.includes("\0")
      )
        throw new Error();
      seen.add(name);
      env[key] = value;
    }
    return spawn(supervisor, [command, ...args], {
      cwd,
      shell: false,
      windowsHide: true,
      stdio: ["pipe", "pipe", "pipe"],
      env,
    });
  } catch {
    throw new Error("Codex executable or supervisor unavailable");
  }
}

type Pending = {
  expires: number;
  timer: ReturnType<typeof setTimeout>;
  resolve: (result: unknown) => void;
  reject: (error: Error) => void;
};

export function launchCodexTransport(input: CodexLaunch): CodexTransport {
  const { onMessage, onDeath } = input;
  const child = start(input);
  const pending = new Map<number, Pending>();
  // The peer has an independent request ID namespace, even when its numeric
  // IDs happen to coincide with locally issued ones.
  const seen = new Set<Id>();
  const unanswered = new Set<Id>();
  const decoder = new TextDecoder("utf-8", { fatal: true });
  let frame = Buffer.alloc(4096);
  let used = 0;
  let sequence = 0;
  let queued = 0;
  let pendingWrites = 0;
  const writeTimers = new Set<ReturnType<typeof setTimeout>>();
  let dead: Error | undefined;
  let stopping: Promise<void> | undefined;
  let requested = false;
  let confirmed = false;
  let pipeFailure = false;
  let closed = false;
  let resolveClose!: () => void;
  const exited = new Promise<void>((resolve) => {
    resolveClose = resolve;
  });

  function freeze(reason: Error) {
    dead = reason;
    for (const waiter of pending.values()) {
      clearTimeout(waiter.timer);
      waiter.reject(reason);
    }
    pending.clear();
    unanswered.clear();
    for (const timer of writeTimers) clearTimeout(timer);
    writeTimers.clear();
  }

  async function stop() {
    // Freeze the parser before requesting EOF. Do not rely on the RPC
    // child's output as a receipt for process-tree termination.
    if (!dead) freeze(new Error("Codex transport closing"));
    try {
      if (!closed && child.exitCode === null && child.signalCode === null) {
        requested = true;
        child.stdin.end();
      }
      await requireProcessClose(exited, 5000, "Codex");
      if (confirmed && !pipeFailure) return;
    } catch {
      // Last resort: release only our supervisor's kill-on-close job.
      if (!closed && child.exitCode === null && child.signalCode === null)
        child.kill();
    }
    throw new Error("Codex shutdown unconfirmed; reconciliation required");
  }

  function close(): Promise<void> {
    stopping ??= stop();
    return stopping;
  }

  function fail(reason: Error) {
    if (dead) return;
    freeze(reason);
    void close().catch(() => undefined);
    // The adapter still owns the turn, its receipt and the close barrier.
    try {
      void Promise.resolve(onDeath(reason)).catch(() => undefined);
    } catch {
      // An observer cannot prevent teardown.
    }
  }

  function broken() {
    pipeFailure = true;
    fail(new Error("Codex process or pipe failed"));
  }

  function send(body: Message) {
    if (dead) throw dead;
    try {
      const data = JSON.stringify(body) + "\n";
      const size = Buffer.byteLength(data);
      if (
        size > maxFrame + 1 ||
        queued + size > 2 * maxFrame ||
        pendingWrites >= maxPending
      )
        throw new Error();
      const timer = setTimeout(
        () => fail(new Error("Codex RPC write deadline")),
        15000,
      );
      writeTimers.add(timer);
      pendingWrites++;
      queued += size;
      child.stdin.write(data, (error) => {
        clearTimeout(timer);
        writeTimers.delete(timer);
        pendingWrites--;
        queued -= size;
        if (error) broken();
      });
    } catch {
      const error = new Error("Codex request could not be written");
      fail(error);
      throw error;
    }
  }

  function receive(message: unknown) {
    if (
      !isRecord(message) ||
      (Object.hasOwn(message, "jsonrpc") && message.jsonrpc !== "2.0")
    )
      throw invalid();

    const hasId = Object.hasOwn(message, "id");
    const hasResult = Object.hasOwn(message, "result");
    const hasError = Object.hasOwn(message, "error");
    const id = message.id;
    if (Object.hasOwn(message, "method")) {
      if (
        typeof message.method !== "string" ||
        !message.method.trim() ||
        hasResult ||
        hasError
      )
        throw invalid();
      if (hasId) {
        if (
          !isId(id) ||
          seen.has(id) ||
          unanswered.size >= maxPending ||
          seen.size >= maxServerIds
        )
          throw invalid();
        seen.add(id);
        unanswered.add(id);
      }
      void Promise.resolve(onMessage(message)).catch(() =>
        fail(new Error("Codex event handling failed")),
      );
      return;
    }

    if (!hasId || typeof id !== "number" || hasResult === hasError)
      throw invalid();
    const waiter = pending.get(id);
    if (!waiter) throw invalid();
    if (performance.now() >= waiter.expires)
      throw new Error("Codex reply expired");
    if (
      hasError &&
      (!isRecord(message.error) ||
        !Number.isSafeInteger(message.error.code) ||
        typeof message.error.message !== "string")
    )
      throw invalid();

    pending.delete(id);
    clearTimeout(waiter.timer);
    if (hasError) waiter.reject(new Error("Codex RPC request rejected"));
    else waiter.resolve(message.result);
  }

  child.on("error", broken);
  child.stdin.on("error", broken);
  child.stdout.on("error", broken);
  child.stderr.on("error", broken);
  child.stderr.resume();
  child.stdout.on("data", (chunk: Buffer) => {
    if (dead) return;
    try {
      let offset = 0;
      while (!dead && offset < chunk.length) {
        const newline = chunk.indexOf(10, offset);
        const end = newline === -1 ? chunk.length : newline;
        const next = used + end - offset;
        if (next > maxFrame) throw invalid();
        if (next > frame.length) {
          const larger = Buffer.alloc(Math.min(maxFrame, next * 2));
          frame.copy(larger, 0, 0, used);
          frame = larger;
        }
        chunk.copy(frame, used, offset, end);
        used = next;
        if (newline === -1) break;
        const line = decoder.decode(frame.subarray(0, used));
        used = 0;
        offset = newline + 1;
        receive(JSON.parse(line));
      }
    } catch {
      // JSON parser diagnostics may include fragments of the peer's data.
      fail(invalid());
    }
  });
  child.stdout.once("end", () => fail(new Error("Codex output ended")));
  child.stdout.once("close", () => fail(new Error("Codex output closed")));
  child.once("exit", (code, signal) => {
    if (!requested) {
      fail(new Error("Codex exited unexpectedly"));
      return;
    }
    // Bun/Windows can leave an empty stdout pipe open after a verified
    // supervisor exit. Still wait for the actual child close event below.
    if (
      code === 0 &&
      signal === null &&
      !pipeFailure &&
      !used &&
      !queued &&
      child.stdin.writableFinished &&
      !child.stdout.readableEnded &&
      !child.stdout.destroyed &&
      child.stdout.readableLength === 0
    )
      child.stdout.destroy();
  });
  child.once("close", (code, signal) => {
    closed = true;
    confirmed = requested && code === 0 && signal === null;
    resolveClose();
    fail(new Error("Codex process closed"));
  });

  return {
    async request(method, params) {
      if (dead) throw dead;
      if (!method.trim() || pending.size >= maxPending)
        throw new Error("Invalid or excessive Codex requests");
      const id = ++sequence;
      const timeout = method === "initialize" ? 60000 : 15000;
      return new Promise<unknown>((resolve, reject) => {
        const timer = setTimeout(
          () => fail(new Error("Codex RPC response deadline")),
          timeout,
        );
        pending.set(id, {
          expires: performance.now() + timeout,
          timer,
          resolve,
          reject,
        });
        send({ method, params, id });
      });
    },
    notify(method, params) {
      if (!method.trim()) throw invalid();
      send({ method, params });
    },
    reply(id, result) {
      if (dead) throw dead;
      if (result === undefined || !unanswered.delete(id)) throw invalid();
      send({ id, result });
    },
    close,
  };
}
