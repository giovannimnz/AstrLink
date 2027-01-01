import { spawn, type ChildProcess } from "node:child_process";
import { once } from "node:events";
import { appendFileSync } from "node:fs";
import { mkdtemp, mkdir, readFile, writeFile } from "node:fs/promises";
import { createConnection, createServer } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createHostClient } from "@getpaseo/client/node";

export const BOOT_BUDGET_MS = 210_000;

export async function within<T>(
  operation: Promise<T>,
  label: string,
  milliseconds = 10000,
): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    return await Promise.race([
      operation,
      new Promise<never>((_, reject) => {
        timer = setTimeout(
          () => reject(new Error(`${label} deadline`)),
          milliseconds,
        );
      }),
    ]);
  } finally {
    clearTimeout(timer);
  }
}

async function confirmProvider(
  client: ReturnType<typeof createHostClient>,
  started: number,
) {
  const id = "astrlink-composite";
  const deadline = performance.now() + 60_000;
  let state = "missing";
  try {
    while (performance.now() < deadline) {
      const plugins = await within(
        client.listPlugins(),
        "list plugins",
        Math.max(1, deadline - performance.now()),
      );
      const matches = plugins.filter((p) => p.id === id);
      if (matches.length > 1) throw new Error("Ambiguous plugin binding");
      const plugin = matches[0];
      state = plugin?.status ?? "missing";
      if (plugin) {
        // 0.14 exposes only running, disabled or failed. A failed load is terminal.
        if (!plugin.enabled || plugin.status !== "running")
          throw new Error("Plugin failed or disabled");
        const catalog = await within(
          client.listAvailableProviders(),
          "list providers",
          Math.max(1, deadline - performance.now()),
        );
        const entries = catalog.providers.filter((p) => p.provider === id);
        if (catalog.error || entries.length > 1)
          throw new Error("Invalid provider catalog");
        const provider = entries[0];
        if (provider) {
          if (provider.error || !provider.available)
            throw new Error("Provider unavailable");
          console.info(
            "isolated provider ready",
            id,
            "ms",
            Math.round(performance.now() - started),
          );
          return;
        }
        state = "running without provider";
      }
      await new Promise((resolve) => setTimeout(resolve, 500));
    }
    throw new Error("Plugin readiness deadline");
  } catch (error) {
    throw new Error(
      `Plugin ${id} ${state} after ${Math.round(performance.now() - started)}ms`,
      { cause: error },
    );
  }
}

export async function isolatedHost(
  config: string,
  pluginPath?: string,
  lifecycleFile?: string,
) {
  const home = await mkdtemp(join(tmpdir(), "astrlink-paseo-host-"));
  console.info("isolated test daemon home:", home);
  const resources = process.env.ASTRLINK_ISOLATED_PASEO_RESOURCES;
  if (!resources) throw new Error("Set isolated resources first");
  const cli = process.env.ASTRLINK_ISOLATED_PASEO_CLI;
  const executable = cli ? "node.exe" : join(resources, "../Paseo.exe");
  const args = [
    ...(cli
      ? [cli]
      : [
          join(
            resources,
            "app.asar.unpacked/dist/daemon/node-entrypoint-runner.js",
          ),
          "node-script",
          join(resources, "app.asar/node_modules/@getpaseo/cli/dist/index.js"),
        ]),
    "daemon",
    "run",
    "--home",
    home,
  ];
  const socket = createServer();
  socket.listen(0, "127.0.0.1");
  await once(socket, "listening");
  const port = (socket.address() as { port: number }).port;
  await new Promise<void>((resolve, reject) =>
    socket.close((error) => (error ? reject(error) : resolve())),
  );
  await mkdir(home, { recursive: true });
  await writeFile(
    join(home, "config.json"),
    JSON.stringify({
      pluginsEnabled: true,
      ...(pluginPath
        ? {
            plugins: {
              "astrlink-composite": {
                source: "directory",
                path: pluginPath,
                enabled: true,
              },
            },
          }
        : {}),
      daemon: { listen: `127.0.0.1:${port}`, relay: { enabled: false } },
      features: {
        dictation: { enabled: false, stt: { provider: "local" } },
        voiceMode: {
          enabled: false,
          stt: { provider: "local" },
          tts: { provider: "local" },
        },
      },
    }),
  );
  let child: ChildProcess;
  let diagnostics = "";
  let client: ReturnType<typeof createHostClient> | undefined;
  // The account tracer runs three boots in a single home. Capture exit and
  // stream closure at spawn time, before a shutdown RPC can race either.
  let boot = 0;
  let tracked:
    | { ready: boolean; stopping: boolean; done: Promise<boolean> }
    | undefined;
  const trace = (stage: string, fields: Record<string, unknown> = {}) => {
    if (lifecycleFile)
      appendFileSync(
        lifecycleFile,
        JSON.stringify({ stage, at: Date.now(), boot, ...fields }) + "\n",
      );
  };
  // Separate startup diagnostics from the strict seven-event lifecycle.
  // Only record timings and counts, never socket errors, paths or payloads.
  const startup = (stage: string, fields: Record<string, number> = {}) => {
    if (lifecycleFile)
      appendFileSync(
        lifecycleFile + ".startup",
        JSON.stringify({ boot, stage, at: Date.now(), ...fields }) + "\n",
      );
  };
  const probe = async (stage: string) => {
    let owner: number | null = null;
    try {
      const pid = JSON.parse(
        await readFile(join(home, "paseo.pid"), "utf8"),
      ).pid;
      if (!Number.isSafeInteger(pid) || pid <= 0)
        throw new Error("Invalid isolated supervisor lock");
      owner = pid;
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
    }
    const socket = createConnection({ host: "127.0.0.1", port });
    try {
      const listener = await within(
        new Promise<boolean>((resolve, reject) => {
          socket.once("connect", () => resolve(true));
          socket.once("error", (error: NodeJS.ErrnoException) => {
            if (error.code === "ECONNREFUSED") resolve(false);
            else reject(error);
          });
        }),
        "isolated listener state",
        5000,
      );
      trace(stage, { listener, owner, port });
      return { owner, listener };
    } finally {
      socket.destroy();
    }
  };
  async function forceOwned(deadline: number) {
    if (!child || child.exitCode !== null || child.signalCode !== null) return;
    const remaining = () =>
      Math.max(1, Math.min(30000, Math.floor(deadline - performance.now())));
    const closed = once(child, "close");
    trace("fallback", { pid: child.pid });
    if (process.platform === "win32" && child.pid) {
      const killer = spawn(
        "taskkill.exe",
        ["/PID", String(child.pid), "/T", "/F"],
        { windowsHide: true, stdio: "ignore" },
      );
      await within(
        once(killer, "exit"),
        "owned process tree stop",
        remaining(),
      );
    } else child.kill("SIGTERM");
    await within(closed, "host process close", remaining());
  }
  async function finishStop(running: typeof tracked, deadline: number) {
    if (running?.ready) {
      try {
        // One budget covers the request, client close, process termination
        // and final probes. Cleanup after a timeout cannot turn it into a pass.
        const remaining = (reserve = 0) => {
          const ms = Math.floor(deadline - performance.now() - reserve);
          if (ms <= 0) throw new Error("Isolated shutdown budget exhausted");
          return ms;
        };
        const closed = await within(
          running.done,
          "graceful isolated shutdown",
          remaining(5000),
        );
        const state = await within(
          probe("released"),
          "isolated endpoint release",
          remaining(),
        );
        // The daemon's own supervisor can fall back before its CLI exits 0.
        // This home is fresh for each test and reused only by its three boots.
        const log = await within(
          readFile(join(home, "daemon.log"), "utf8"),
          "isolated supervisor log",
          remaining(),
        );
        const forced = /forcing process tree kill/i.test(log);
        if (forced) trace("supervisor-fallback");
        if (forced || performance.now() >= deadline)
          throw new Error("Unconfirmed graceful supervisor shutdown");
        if (!closed || state.listener || state.owner !== null)
          throw new Error("Isolated host failed to release its home");
      } catch (error) {
        await forceOwned(deadline);
        throw error;
      } finally {
        tracked = undefined;
      }
    } else await forceOwned(deadline);
  }
  async function stop() {
    const deadline = performance.now() + 75000;
    const running = tracked;
    if (running?.ready) {
      running.stopping = true;
      trace("stop-request", { pid: child.pid });
    }
    const closing = client;
    client = undefined;
    try {
      await within(
        Promise.resolve(closing?.shutdownServer({ timeout: 5000 })),
        "host shutdown",
        5000,
      );
    } catch {
      /* An already disconnected worker cannot acknowledge shutdown. */
    }
    try {
      await within(Promise.resolve(closing?.close()), "client close", 5000);
    } finally {
      await finishStop(running, deadline);
    }
  }
  async function start() {
    const started = performance.now();
    boot++;
    if (lifecycleFile) {
      if (tracked) throw new Error("Cannot overlap monitored boots");
      const state = await probe("before-start");
      if (state.listener || state.owner !== null)
        throw new Error("Isolated host still owns its endpoint");
    }
    diagnostics = "";
    child = spawn(executable, args, {
      windowsHide: true,
      stdio: ["ignore", "pipe", "pipe"],
      env: {
        PATH: process.env.PATH,
        SystemRoot: process.env.SystemRoot,
        ComSpec: process.env.ComSpec,
        WINDIR: process.env.WINDIR,
        TEMP: process.env.TEMP,
        // No user or cross-run cache. Reuse compiled modules only for
        // successive boots of this one monitored daemon, inside its home.
        ...(lifecycleFile
          ? { NODE_COMPILE_CACHE: join(home, "node-compile-cache") }
          : {}),
        USERPROFILE: home,
        HOME: home,
        APPDATA: join(home, "AppData/Roaming"),
        LOCALAPPDATA: join(home, "AppData/Local"),
        ...(cli ? {} : { ELECTRON_RUN_AS_NODE: "1" }),
        PASEO_NODE_ENV: "production",
        PASEO_LISTEN: `127.0.0.1:${port}`,
        PASEO_RELAY_ENABLED: "false",
        ASTRLINK_PASEO_CONFIG: config,
        PASEO_HOME: home,
      },
    });
    if (lifecycleFile) {
      const processChild = child;
      const pid = processChild.pid;
      trace("spawn", { pid });
      const observation = {
        ready: false,
        stopping: false,
        done: Promise.resolve(false),
      };
      observation.done = new Promise<boolean>((resolve) => {
        let normalExit = false;
        processChild.once("exit", (code, signal) => {
          normalExit = observation.stopping && code === 0 && signal === null;
          trace("exit", { pid, code, signal, requested: observation.stopping });
        });
        processChild.once("close", (code, signal) => {
          trace("close", {
            pid,
            code,
            signal,
            requested: observation.stopping,
          });
          resolve(normalExit && code === 0 && signal === null);
        });
      });
      tracked = observation;
    }
    for (const stream of [child.stdout, child.stderr])
      stream?.on("data", (data) => {
        diagnostics = (diagnostics + String(data)).slice(-12000);
      });
    const deadline = Date.now() + BOOT_BUDGET_MS;
    while (true) {
      if (child.exitCode !== null)
        throw new Error(
          `Isolated host exited ${child.exitCode}: ${diagnostics}`,
        );
      try {
        const response = await fetch(`http://127.0.0.1:${port}/api/health`, {
          signal: AbortSignal.timeout(1000),
        });
        if (response.ok) break;
      } catch {
        /* The isolated listener has not bound yet. */
      }
      if (Date.now() > deadline) {
        const result = diagnostics;
        await stop().catch(() => {});
        throw new Error(`Isolated host readiness failed in ${home}: ${result}`);
      }
      await new Promise((resolve) => setTimeout(resolve, 100));
    }
    startup("health");
    let attempts = 0;
    let unavailable = 0;
    let connectionFailure: unknown;
    while (true) {
      client = createHostClient(`ws://127.0.0.1:${port}/ws`, {
        clientId: "astrlink-tracer",
        reconnect: { enabled: false },
        connectTimeoutMs: 5000,
      });
      try {
        attempts++;
        await client.connect();
        startup("connected", { attempts, unavailable });
        break;
      } catch (error) {
        connectionFailure = error;
        if (
          error instanceof Error &&
          /Unexpected server response: 503/.test(error.message)
        ) {
          if (++unavailable === 1) startup("first-503", { attempts });
        }
        await client.close();
        client = undefined;
        if (Date.now() > deadline || child.exitCode !== null) {
          startup("connection-failed", { attempts, unavailable });
          const result = diagnostics;
          await stop().catch(() => {});
          if (lifecycleFile)
            throw new Error(
              "Isolated WS failed on boot " +
                boot +
                " after " +
                attempts +
                " attempts (" +
                unavailable +
                " unavailable)",
            );
          throw new Error(
            `WS failed from ${home}: ${connectionFailure}; ${result}`,
          );
        }
        await new Promise((resolve) => setTimeout(resolve, 100));
      }
    }
    if (pluginPath) {
      try {
        await confirmProvider(client, started);
        startup("provider-ready");
      } catch (error) {
        await stop();
        throw error;
      }
    }
    if (tracked) {
      const state = await probe("ready");
      if (!state.listener || state.owner === null)
        throw new Error("Missing isolated supervisor or listener");
      tracked.ready = true;
    }
    return client;
  }
  return { home, start, stop, diagnostics: () => diagnostics };
}
