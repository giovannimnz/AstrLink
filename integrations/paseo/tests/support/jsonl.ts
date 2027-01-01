import { spawn } from "node:child_process";
import { once } from "node:events";
import { within } from "./host.js";

/** Test-only transport: LF framing also preserves U+2028/U+2029 inside JSON. */
export function jsonlProcess(
  command: string,
  args: string[],
  cwd: string,
  env: NodeJS.ProcessEnv,
) {
  const child = spawn(command, args, {
    cwd,
    env,
    shell: false,
    windowsHide: true,
    stdio: ["pipe", "pipe", "pipe"],
  });
  child.stderr.resume();
  let buffer = "";
  let next = 0;
  const listeners = new Set<(message: Record<string, unknown>) => void>();
  let exitAt: number | undefined;
  child.once("exit", () => {
    exitAt = performance.now();
  });
  const terminated = once(child, "close");
  child.stdout.setEncoding("utf8");
  child.stdout.on("data", (data: string) => {
    buffer += data;
    while (buffer.includes("\n")) {
      const newline = buffer.indexOf("\n");
      const line = buffer.slice(0, newline);
      buffer = buffer.slice(newline + 1);
      try {
        const parsed: unknown = JSON.parse(line);
        if (parsed && typeof parsed === "object")
          for (const listener of listeners)
            listener(parsed as Record<string, unknown>);
      } catch {
        /* Native startup diagnostics are not RPC responses. */
      }
    }
  });
  const wait = (
    predicate: (message: Record<string, unknown>) => boolean,
    label: string,
  ) => {
    let listener: (message: Record<string, unknown>) => void;
    const matched = new Promise<Record<string, unknown>>((resolve, reject) => {
      listener = (message) => {
        if (predicate(message)) resolve(message);
      };
      listeners.add(listener);
      void terminated.then(
        () => reject(new Error(`${label}: native process closed`)),
        reject,
      );
    });
    // A cold CLI can take longer than an established RPC session.
    return within(matched, label, next === 1 ? 120000 : 15000).finally(() =>
      listeners.delete(listener),
    );
  };
  return {
    pid: child.pid,
    spawnargs: child.spawnargs,
    wait,
    notify(message: unknown) {
      child.stdin.write(JSON.stringify(message) + "\n");
    },
    async request(message: Record<string, unknown>) {
      const id = `native-${++next}`;
      const response = wait(
        (entry) => entry.id === id,
        String(message.method ?? message.type),
      );
      child.stdin.write(JSON.stringify({ ...message, id }) + "\n");
      return response;
    },
    async close() {
      const started = performance.now();
      if (child.exitCode === null) {
        child.stdin.end();
        child.kill();
      }
      await within(terminated, "native process close", 15000);
      const closedAt = performance.now();
      if (exitAt === undefined)
        throw new Error("Native process exit unconfirmed");
      if (process.env.ASTRLINK_NATIVE_TIMINGS === "1") {
        console.info("native shutdown (ms)", {
          exit: Math.round(exitAt - started),
          close: Math.round(closedAt - started),
        });
      }
    },
  };
}
