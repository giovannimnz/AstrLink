import { test, expect } from "bun:test";
import { mkdtemp, mkdir, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { createServer } from "node:http";
import { once } from "node:events";
import { launchAcpProfile } from "../server/acp-profile.js";
import { jsonlProcess } from "./support/jsonl.js";

function isolatedEnv(home: string): NodeJS.ProcessEnv {
  return {
    PATH: process.env.PATH,
    HTTP_PROXY: "http://127.0.0.1:1",
    HTTPS_PROXY: "http://127.0.0.1:1",
    NO_PROXY: "localhost,127.0.0.1",
    PI_SKIP_VERSION_CHECK: "1",
    SystemRoot: process.env.SystemRoot,
    TEMP: home,
    TMP: home,
    HOME: home,
    USERPROFILE: home,
    APPDATA: join(home, "appdata"),
    LOCALAPPDATA: join(home, "local"),
    CODEX_HOME: join(home, "codex"),
    PI_CODING_AGENT_DIR: join(home, "pi"),
  };
}

test("Codex app-server initializes without user credentials", async () => {
  const home = await mkdtemp(join(tmpdir(), "astrlink-native-codex-"));
  await mkdir(join(home, "codex"), { recursive: true });
  const rpc = jsonlProcess(
    join(
      process.env.USERPROFILE!,
      ".bun/install/global/node_modules/@openai/codex-win32-x64/vendor/x86_64-pc-windows-msvc/bin/codex.exe",
    ),
    ["app-server"],
    home,
    isolatedEnv(home),
  );
  try {
    const result = await rpc.request({
      method: "initialize",
      params: {
        clientInfo: {
          name: "astrlink-fixture",
          title: "fixture",
          version: "1.0.0",
        },
        capabilities: {},
      },
    });
    expect(result.error).toBeUndefined();
    expect(result.result).toMatchObject({
      userAgent: expect.stringMatching(/\S/),
      codexHome: join(home, "codex"),
      platformFamily: "windows",
      platformOs: "windows",
    });
  } finally {
    await rpc.close();
  }
}, 150000);

test("Antigravity ACP rejects a missing profile before spawn", () => {
  const profiles = new Map([["first", tmpdir()]]);
  let spawns = 0;
  expect(() =>
    launchAcpProfile(profiles, "missing", () => {
      spawns++;
    }),
  ).toThrow("Unknown or invalid ACP profile");
  expect(spawns).toBe(0);
});

test("Antigravity ACP initializes two processes with isolated profiles", async () => {
  const executable = join(process.env.LOCALAPPDATA!, "agy/bin/agy.exe");
  const first = await mkdtemp(join(tmpdir(), "astrlink-native-agy-a-"));
  const second = await mkdtemp(join(tmpdir(), "astrlink-native-agy-b-"));
  const profiles = new Map([
    ["first", first],
    ["second", second],
  ]);
  const launch = (home: string, args: string[]) =>
    jsonlProcess(executable, args, home, isolatedEnv(home));
  const processes: ReturnType<typeof jsonlProcess>[] = [];
  try {
    processes.push(launchAcpProfile(profiles, "first", launch));
    processes.push(launchAcpProfile(profiles, "second", launch));
    expect(first).not.toBe(second);
    expect(processes[0]!.pid).not.toBe(processes[1]!.pid);
    await Promise.all(
      processes.map(async (rpc, index) => {
        const home = index === 0 ? first : second;
        expect(rpc.spawnargs).toEqual([
          executable,
          "acp",
          "--stdio",
          "--process-per-session",
          "--gemini-dir",
          join(home, "gemini"),
          "--app-data-dir",
          join(home, "app"),
        ]);
        const result = await rpc.request({
          jsonrpc: "2.0",
          method: "initialize",
          params: {
            protocolVersion: 1,
            clientCapabilities: {},
            clientInfo: { name: "astrlink-fixture", version: "1.0.0" },
          },
        });
        expect(result.error).toBeUndefined();
        expect(result.result).toMatchObject({
          protocolVersion: 1,
          agentCapabilities: expect.any(Object),
        });
      }),
    );
  } finally {
    await Promise.all(processes.map((rpc) => rpc.close()));
  }
}, 150000);

test("Pi RPC accepts isolated synthetic provider configuration", async () => {
  const home = await mkdtemp(join(tmpdir(), "astrlink-native-pi-"));
  const config = join(home, "pi");
  await mkdir(config, { recursive: true });
  const requests: {
    path?: string;
    authorization?: string;
    pin?: string;
    body: string;
  }[] = [];
  const server = createServer(async (req, res) => {
    let body = "";
    for await (const chunk of req) body += chunk;
    requests.push({
      path: req.url,
      authorization: req.headers.authorization,
      pin: String(req.headers["x-astrlink-service"] ?? ""),
      body,
    });
    res.writeHead(200, { "content-type": "text/event-stream" });
    res.write(
      `data: ${JSON.stringify({ id: "fixture", object: "chat.completion.chunk", created: 1, model: "fixture-model", choices: [{ index: 0, delta: { role: "assistant", content: "fixture reply" }, finish_reason: null }] })}\n\n`,
    );
    res.write(
      `data: ${JSON.stringify({ id: "fixture", object: "chat.completion.chunk", created: 1, model: "fixture-model", choices: [{ index: 0, delta: {}, finish_reason: "stop" }] })}\n\n`,
    );
    res.end("data: [DONE]\n\n");
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  const port = (server.address() as { port: number }).port;
  await writeFile(
    join(config, "models.json"),
    JSON.stringify({
      providers: {
        fixture: {
          baseUrl: `http://127.0.0.1:${port}/v1`,
          api: "openai-completions",
          apiKey: "fixture-key",
          authHeader: true,
          headers: { "X-AstrLink-Service": "fixture-service" },
          models: [{ id: "fixture-model" }],
        },
      },
    }),
  );
  const rpc = jsonlProcess(
    process.execPath,
    [
      resolve(
        import.meta.dir,
        "../node_modules/@mariozechner/pi-coding-agent/dist/cli.js",
      ),
      "--mode",
      "rpc",
      "--no-session",
    ],
    home,
    isolatedEnv(home),
  );
  try {
    const model = await rpc.request({
      type: "set_model",
      provider: "fixture",
      modelId: "fixture-model",
    });
    expect(model).toMatchObject({
      type: "response",
      command: "set_model",
      success: true,
    });
    const messages = await rpc.request({ type: "get_messages" });
    expect(messages).toMatchObject({
      type: "response",
      command: "get_messages",
      success: true,
      data: { messages: [] },
    });
    const next = await rpc.request({ type: "new_session" });
    expect(next).toMatchObject({
      type: "response",
      command: "new_session",
      success: true,
    });
    const ended = rpc.wait(
      (event) => event.type === "agent_end",
      "fixture agent end",
    );
    const prompt = await rpc.request({
      type: "prompt",
      message:
        "Historical completed tool output: fixture-only. New instruction: reply.",
    });
    expect(prompt).toMatchObject({
      type: "response",
      command: "prompt",
      success: true,
    });
    await ended;
    expect(requests).toHaveLength(1);
    expect(requests[0]).toMatchObject({
      path: "/v1/chat/completions",
      authorization: "Bearer fixture-key",
      pin: "fixture-service",
    });
    expect(requests[0]!.body).toContain("Historical completed tool output");
  } finally {
    await rpc.close();
    await new Promise<void>((done, fail) =>
      server.close((error) => (error ? fail(error) : done())),
    );
  }
}, 150000);
