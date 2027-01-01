import { expect, test } from "bun:test";
import { createHash, randomUUID } from "node:crypto";
import { once } from "node:events";
import { spawn } from "node:child_process";
import { createReadStream, realpathSync } from "node:fs";
import { mkdtemp, mkdir, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import {
  CodexRuntimeAdapter,
  fingerprint,
  type CodexCheckpoint,
} from "../server/adapters/codex.js";
import {
  launchCodexTransport,
  type CodexLaunch,
} from "../server/adapters/codex-transport.js";
import { startResponses } from "./support/responses.js";

const pin = "1ced3037c27ab68bd7e53e7ef5801293fea743ec7474b6318d2788c8d0bbf9a2";
const answer = "local-turn-confirmed";
const prompt = "prove one local turn";
const cwdRoot = "C:\\PaseoCheck";

async function cliPid(command: string) {
  const shell = join(
    process.env.SystemRoot!,
    "System32/WindowsPowerShell/v1.0/powershell.exe",
  );
  const child = spawn(
    shell,
    [
      "-NoLogo",
      "-NoProfile",
      "-NonInteractive",
      "-WindowStyle",
      "Hidden",
      "-Command",
      "Get-CimInstance Win32_Process -Filter \"Name='codex.exe'\" | Where-Object ExecutablePath -eq $env:LOCAL_PROBE_CLI | Select-Object -ExpandProperty ProcessId",
    ],
    {
      cwd: cwdRoot,
      env: { ...process.env, LOCAL_PROBE_CLI: command },
      windowsHide: true,
      timeout: 20000,
      stdio: ["ignore", "pipe", "ignore"],
    },
  );
  let out = "";
  child.stdout.on("data", (b) => {
    out += String(b);
  });
  const [code] = await once(child, "close");
  if (code !== 0 || !/^\d+$/.test(out.trim()) || Number(out.trim()) < 1)
    throw Error("No unique test app-server PID");
  return Number(out.trim());
}

test("official Codex app-server persists one pinned loopback turn across process replacement", async () => {
  if (
    process.platform !== "win32" ||
    process.env.ASTRLINK_W4_TEST_GUEST !== "offline" ||
    resolve(import.meta.dir, "../..").toLowerCase() !== cwdRoot.toLowerCase()
  )
    throw Error("Requires the approved offline Windows test guest");
  const command = join(cwdRoot, "fixtures/codex.exe");
  expect(realpathSync.native(command).toLowerCase()).toBe(
    command.toLowerCase(),
  );
  const digest = createHash("sha256");
  for await (const chunk of createReadStream(command)) digest.update(chunk);
  expect(digest.digest("hex")).toBe(pin);
  const dir = await mkdtemp(join(tmpdir(), "app-server-probe-"));
  const home = join(dir, "native"),
    workspace = join(dir, "workspace");
  await mkdir(home);
  await mkdir(workspace);
  const supervisor = join(dir, "JobSupervisor.exe");
  const server = startResponses();
  const frames: string[] = [],
    pids: number[] = [],
    statuses: string[] = [],
    updates: string[] = [];
  const receipt = join(cwdRoot, "codex-proof.json");
  let phase = "supervisor",
    success = false,
    recovered = false,
    ack = false;
  const save = () =>
    writeFile(
      receipt,
      JSON.stringify({
        phase,
        success,
        ack,
        recovered,
        starts: frames.filter((m) => m === "turn/start").length,
        reads: frames.filter((m) => m === "thread/turns/list").length,
        creates: frames.filter((m) => m === "thread/start").length,
        initializations: frames.filter((m) => m === "initialize").length,
        catalogs: frames.filter((m) => m === "model/list").length,
        terminal: statuses.filter((s) => s === "turn/completed").length,
        pids,
        attempts: server.observed,
        streamed: updates.length,
        replyMatches: updates.at(-1) === answer,
      }),
    );
  try {
    const build = spawn(
      join(process.env.WINDIR!, "Microsoft.NET/Framework64/v4.0.30319/csc.exe"),
      [
        "/nologo",
        "/target:winexe",
        "/optimize+",
        "/out:" + supervisor,
        resolve(import.meta.dir, "../supervisor/JobSupervisor.cs"),
      ],
      { cwd: dir, windowsHide: true, stdio: "ignore", timeout: 30000 },
    );
    const [code] = await once(build, "close");
    expect(code).toBe(0);
    const launch = (o: CodexLaunch) => {
      expect(o.args.some((s) => s.includes(server.token))).toBe(false);
      const rpc = launchCodexTransport({
        ...o,
        onMessage(msg) {
          if (msg.method === "turn/completed" || msg.method === "turn/started")
            statuses.push(msg.method);
          o.onMessage(msg);
        },
      });
      return {
        ...rpc,
        async request(method: string, params: unknown) {
          frames.push(method);
          if (
            method === "turn/start" &&
            frames.filter((m) => m === method).length !== 1
          )
            throw Error("Duplicate native dispatch");
          const response = await rpc.request(method, params);
          phase = "received-" + method;
          return response;
        },
      };
    };
    const runtime = () =>
      new CodexRuntimeAdapter({
        profile: { command, supervisor, launch },
        home,
        cwd: workspace,
        target: {
          runtime: "codex",
          account: server.serviceId,
          model: "gpt-5.5",
          provider: "openai_codex",
        },
        connection: {
          baseUrl: server.baseUrl,
          headers: {
            Authorization: "Bearer " + server.token,
            "X-AstrLink-Service": server.serviceId,
          },
        },
        hooks: {
          stream(item) {
            if (item.type === "assistant_message") updates.push(item.text);
          },
          resolved() {},
        },
      });
    phase = "initialize";
    const first = runtime();
    let state: CodexCheckpoint;
    let nativeTurn = "";
    try {
      await first.initialize();
      phase = "identity";
      pids.push(await cliPid(command));
      phase = "open";
      const threadId = await first.open();
      state = {
        scope: fingerprint([dir, threadId]),
        version: "0.180.0",
        threadId,
        history: [],
        pending: {
          key: fingerprint(randomUUID()),
          offset: 0,
          clientId: randomUUID(),
          body: fingerprint(prompt),
        },
      };
      phase = "send";
      const result = await first.prompt(state, prompt, (id) => {
        nativeTurn = id;
        ack = true;
      });
      expect(result.status).toBe("completed");
      expect(result.turnId === nativeTurn).toBe(true);
      expect(
        result.items.filter(
          (i) => i.type === "assistant_message" && i.text === answer,
        ),
      ).toHaveLength(1);
      expect(updates.at(-1) === answer).toBe(true);
    } finally {
      await first.dispose();
    }
    phase = "reopen";
    const second = runtime();
    try {
      const n = frames.length;
      await second.initialize();
      pids.push(await cliPid(command));
      expect(new Set(pids).size).toBe(2);
      const prior = await second.recover(state, prompt);
      expect(prior.status).toBe("completed");
      expect(prior.turnId === nativeTurn).toBe(true);
      expect(
        prior.items.filter(
          (i) => i.type === "assistant_message" && i.text === answer,
        ),
      ).toHaveLength(1);
      expect(frames.slice(n)).not.toContain("turn/start");
      expect(frames.slice(n)).toContain("thread/read");
      expect(frames.slice(n)).toContain("thread/turns/list");
      recovered = true;
    } finally {
      await second.dispose();
    }
    expect(frames.filter((m) => m === "thread/start")).toHaveLength(1);
    expect(frames.filter((m) => m === "turn/start")).toHaveLength(1);
    expect(statuses.filter((m) => m === "turn/completed")).toHaveLength(1);
    expect(server.observed).toEqual([
      {
        authorized: true,
        pinned: true,
        modelMatches: true,
        hasPrompt: true,
        path: "/v1/responses",
      },
    ]);
    phase = "verified";
    success = true;
  } finally {
    server.close();
    await save();
  }
}, 420000);
