import { afterAll, beforeAll, expect, test } from "bun:test";
import { spawn } from "node:child_process";
import { createServer } from "node:http";
import { once } from "node:events";
import {
  copyFile,
  cp,
  mkdtemp,
  mkdir,
  readFile,
  rm,
  writeFile,
} from "node:fs/promises";
import { join, resolve } from "node:path";
import { tmpdir } from "node:os";
import type {
  ProviderEvent,
  ProviderInput,
} from "@getpaseo/plugin/server/provider";
import {
  PiRpcRuntime as DirectRuntime,
  requireProcessClose,
} from "../server/pi-rpc.js";
import { createCompositeProvider as directProvider } from "../index.server.js";

let PiRpcRuntime = DirectRuntime;
let createCompositeProvider = directProvider;
let stage: string | undefined;

// Load a private copy of the actual server modules with the same package
// hierarchy and dependencies. Never publish a test exe in the installed plugin.
beforeAll(async () => {
  if (process.platform !== "win32") return;
  const home = await mkdtemp(join(import.meta.dir, ".pi-win-"));
  stage = home;
  const root = resolve(import.meta.dir, "..");
  const folder = join(stage, "supervisor");
  await mkdir(folder);
  await cp(join(root, "server"), join(stage, "server"), {
    recursive: true,
    filter: (source) =>
      source === join(root, "server") || source.endsWith(".ts"),
  });
  await copyFile(join(root, "index.server.ts"), join(stage, "index.server.ts"));
  const staged = await import(join(stage, "server/pi-rpc.ts"));
  PiRpcRuntime = staged.PiRpcRuntime;
  // Even a valid Pi command must not be spawned directly if the helper is missing.
  expect(
    () =>
      new PiRpcRuntime(
        {
          kind: "pi-rpc",
          command: process.execPath,
          entrypoint: join(home, "absent.mjs"),
          agentDirectory: home,
          modelProvider: "fixture",
        },
        home,
        "fixture",
      ),
  ).toThrow("supervisor unavailable");
  const build = spawn(
    join(process.env.WINDIR!, "Microsoft.NET/Framework64/v4.0.30319/csc.exe"),
    [
      "/nologo",
      "/target:winexe",
      "/optimize+",
      `/out:${join(folder, "JobSupervisor.exe")}`,
      join(root, "supervisor/JobSupervisor.cs"),
    ],
    { windowsHide: true, shell: false, stdio: "pipe", timeout: 30000 },
  );
  let log = "";
  build.stdout.on("data", (s) => {
    log += s;
  });
  build.stderr.on("data", (s) => {
    log += s;
  });
  const [code] = await once(build, "close");
  if (code !== 0) throw new Error("Supervisor build failed: " + log);
  createCompositeProvider = (await import(join(stage, "index.server.ts")))
    .createCompositeProvider;
}, 45000);

afterAll(async () => {
  if (stage) await rm(stage, { recursive: true, force: true, maxRetries: 3 });
});

test(
  "composite provider sends each distinct message ID to Pi exactly once",
  async () => {
    const home = await mkdtemp(join(tmpdir(), "astrlink-pi-composite-"));
    const agentDirectory = join(home, "pi");
    await mkdir(agentDirectory, { recursive: true });
    const requests: {
      url?: string;
      pin?: string;
      authorization?: string;
      body: string;
    }[] = [];
    const gateway = createServer(async (req, res) => {
      let body = "";
      for await (const chunk of req) body += chunk;
      requests.push({
        url: req.url,
        pin: String(req.headers["x-astrlink-service"] ?? ""),
        authorization: req.headers.authorization,
        body,
      });
      if (body.includes("trigger fixture failure")) {
        res.writeHead(400, { "content-type": "application/json" });
        res.end(JSON.stringify({ error: { message: "synthetic failure" } }));
        return;
      }
      res.writeHead(200, { "content-type": "text/event-stream" });
      res.write(
        `data: ${JSON.stringify({ id: "fixture", object: "chat.completion.chunk", created: 1, model: "fixture-model", choices: [{ index: 0, delta: { role: "assistant", content: `reply-${requests.length}` }, finish_reason: null }] })}\n\n`,
      );
      res.write(
        `data: ${JSON.stringify({ id: "fixture", object: "chat.completion.chunk", created: 1, model: "fixture-model", choices: [{ index: 0, delta: {}, finish_reason: "stop" }] })}\n\n`,
      );
      res.end("data: [DONE]\n\n");
    });
    gateway.listen(0, "127.0.0.1");
    await once(gateway, "listening");
    const port = (gateway.address() as { port: number }).port;
    await writeFile(
      join(agentDirectory, "models.json"),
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
    const config = join(home, "targets.json");
    await writeFile(
      config,
      JSON.stringify({
        stateDirectory: join(home, "state"),
        defaultTargetId: "old",
        targets: [
          {
            id: "bad",
            runtime: "pi",
            provider: "fixture",
            account: "bad-account",
            model: "nonexistent-model",
            label: "Bad",
            contextBytes: 65536,
            transport: {
              kind: "pi-rpc",
              command: process.execPath,
              entrypoint: resolve(
                import.meta.dir,
                "../node_modules/@mariozechner/pi-coding-agent/dist/cli.js",
              ),
              agentDirectory,
              modelProvider: "fixture",
            },
          },
          {
            id: "old",
            runtime: "old",
            provider: "old-provider",
            account: "old-account",
            model: "old-model",
            label: "Old",
            contextBytes: 65536,
            transport: {
              kind: "jsonl",
              command: process.execPath,
              args: [resolve(import.meta.dir, "fixtures/runtime.mjs"), "old"],
            },
          },
          {
            id: "pi",
            runtime: "pi",
            provider: "fixture",
            account: "fixture-account",
            model: "fixture-model",
            label: "Fixture",
            contextBytes: 65536,
            transport: {
              kind: "pi-rpc",
              command: process.execPath,
              entrypoint: resolve(
                import.meta.dir,
                "../node_modules/@mariozechner/pi-coding-agent/dist/cli.js",
              ),
              agentDirectory,
              modelProvider: "fixture",
            },
          },
        ],
      }),
    );
    const previous = process.env.ASTRLINK_PASEO_CONFIG;
    process.env.ASTRLINK_PASEO_CONFIG = config;
    const connection = await createCompositeProvider().connect({
      versions: [1],
      capabilities: [
        "prompt.message",
        "session.configure",
        "session.persistence",
      ],
    });
    const events: ProviderEvent[] = [];
    connection.onEvent((event) => events.push(event));
    async function send(
      input: ProviderInput,
      done: (event: ProviderEvent) => boolean,
    ) {
      let unsubscribe = () => {};
      const waited = new Promise<void>((resolve, reject) => {
        const timer = setTimeout(
          () => {
            unsubscribe();
            reject(new Error("Event deadline"));
          },
          input.type === "session.prompt" && process.platform === "win32"
            ? 95000
            : 25000,
        );
        unsubscribe = connection.onEvent((event) => {
          if (
            event.type === "request.failed" ||
            (event.type === "session.turn" && event.state === "failed")
          ) {
            clearTimeout(timer);
            unsubscribe();
            reject(new Error("Composite operation failed"));
          } else if (done(event)) {
            clearTimeout(timer);
            unsubscribe();
            resolve();
          }
        });
      });
      await connection.send(input);
      await waited;
    }
    try {
      await send(
        {
          type: "session.open",
          requestId: "open",
          sessionId: "outer",
          config: {
            cwd: home,
            env: { PASEO_AGENT_ID: "agent" },
            mcpServers: {},
            settings: {},
            persist: true,
          },
          history: "replay",
        },
        (event) => event.type === "session.ready",
      );
      await send(
        {
          type: "session.prompt",
          sessionId: "outer",
          prompt: {
            clientMessageId: "historical",
            delivery: "auto",
            input: {
              type: "message",
              content: [{ type: "text", text: "earlier work" }],
            },
          },
        },
        (event) => event.type === "session.turn" && event.state === "completed",
      );
      await send(
        {
          type: "session.configure",
          requestId: "to-pi",
          sessionId: "outer",
          changes: {
            settings: {
              runtime: "pi",
              provider: "fixture",
              account: "fixture-account",
              model: "fixture-model",
            },
          },
        },
        (event) =>
          event.type === "request.completed" && event.requestId === "to-pi",
      );
      for (const [index, text] of ["first", "second"].entries())
        await send(
          {
            type: "session.prompt",
            sessionId: "outer",
            prompt: {
              clientMessageId: `msg-${index}`,
              delivery: "auto",
              input: { type: "message", content: [{ type: "text", text }] },
            },
          },
          (event) =>
            event.type === "session.turn" && event.state === "completed",
        );
      expect(requests).toHaveLength(2);
      expect(
        requests.every(
          (r) =>
            r.url === "/v1/chat/completions" &&
            r.pin === "fixture-service" &&
            r.authorization === "Bearer fixture-key",
        ),
      ).toBe(true);
      expect(requests[0]!.body).toContain("completed once");
      expect(requests[0]!.body).toContain("earlier work");
      expect(requests[1]!.body).toContain("first");
      expect(requests[1]!.body).toContain("reply-1");
      expect(requests[1]!.body).toContain("second");
      expect(
        events.flatMap((event) =>
          event.type === "timeline.item" &&
          event.item.type === "assistant_message"
            ? [event.item.text]
            : [],
        ),
      ).toEqual(["old: earlier work; history=0", "reply-1", "reply-2"]);

      // Wait for the next request on this serialized connection. A successful
      // prompt_result alone would race the actual Pi HTTP request.
      const repeat = (clientMessageId: string): ProviderInput => ({
        type: "session.prompt",
        sessionId: "outer",
        prompt: {
          clientMessageId,
          delivery: "auto",
          input: {
            type: "message",
            content: [{ type: "text", text: "second" }],
          },
        },
      });
      // The historical ID belongs to the previous JSONL runtime.
      for (const usedId of ["msg-1", "historical"]) {
        const replayStart = events.length;
        await connection.send(repeat(usedId));
        await send(
          {
            type: "session.configure",
            sessionId: "outer",
            requestId: "after-replay-" + usedId,
            changes: { settings: {} },
          },
          (event) =>
            event.type === "request.completed" &&
            event.requestId === "after-replay-" + usedId,
        );
        expect(requests.length).toBe(2);
        const replay = events.slice(replayStart);
        expect(
          replay.filter((event) => event.type === "session.prompt_result"),
        ).toMatchObject([
          {
            sessionId: "outer",
            clientMessageId: usedId,
            result: { type: "failed", error: { code: "DUPLICATE_MESSAGE" } },
          },
        ]);
        expect(
          replay.some(
            (event) =>
              event.type === "session.turn" ||
              event.type === "timeline.item" ||
              event.type === "session.persistence",
          ),
        ).toBe(false);
      }
      const freshStart = events.length;
      await send(
        repeat("msg-2"),
        (event) => event.type === "session.turn" && event.state === "completed",
      );
      expect(requests.length).toBe(3);
      const lastUser = (body: string) => JSON.parse(body).messages.at(-1);
      expect(lastUser(requests[1]!.body)).toMatchObject({ role: "user" });
      expect(lastUser(requests[2]!.body)).toEqual(lastUser(requests[1]!.body));
      expect(
        events
          .slice(freshStart)
          .flatMap((event) =>
            event.type === "timeline.item" ? [event.item] : [],
          ),
      ).toMatchObject([
        { type: "user_message", clientMessageId: "msg-2", text: "second" },
        { type: "assistant_message", text: "reply-3" },
      ]);

      await send(
        {
          type: "session.open",
          requestId: "bad-open",
          sessionId: "bad",
          config: {
            cwd: home,
            env: { PASEO_AGENT_ID: "bad-agent" },
            mcpServers: {},
            settings: {
              runtime: "pi",
              provider: "fixture",
              account: "bad-account",
              model: "nonexistent-model",
            },
            persist: true,
          },
          history: "replay",
        },
        (event) => event.type === "session.ready",
      );
      for (const id of ["bad-first", "bad-retry"]) {
        await expect(
          send(
            {
              type: "session.prompt",
              sessionId: "bad",
              prompt: {
                clientMessageId: id,
                delivery: "auto",
                input: {
                  type: "message",
                  content: [{ type: "text", text: "no default fallback" }],
                },
              },
            },
            (event) =>
              event.type === "session.turn" && event.state === "completed",
          ),
        ).rejects.toThrow("Composite operation failed");
      }
      expect(requests).toHaveLength(3);
      const beforeRestricted = events.length;
      await expect(
        send(
          {
            type: "session.open",
            requestId: "restricted",
            sessionId: "restricted",
            config: {
              cwd: home,
              env: { PASEO_AGENT_ID: "agent-2" },
              mcpServers: { external: { type: "stdio", command: "ignored" } },
              settings: {
                runtime: "pi",
                provider: "fixture",
                account: "fixture-account",
                model: "fixture-model",
              },
              persist: true,
            },
            history: "replay",
          },
          (event) => event.type === "session.ready",
        ),
      ).rejects.toThrow("Composite operation failed");
      expect(events.slice(beforeRestricted)).toMatchObject([
        {
          type: "request.failed",
          requestId: "restricted",
          error: { code: "COMPOSITE_REQUEST_FAILED" },
        },
      ]);
      expect(requests).toHaveLength(3);
      await expect(
        send(
          {
            type: "session.prompt",
            sessionId: "outer",
            prompt: {
              clientMessageId: "failure",
              delivery: "auto",
              input: {
                type: "message",
                content: [{ type: "text", text: "trigger fixture failure" }],
              },
            },
          },
          (event) =>
            event.type === "session.turn" && event.state === "completed",
        ),
      ).rejects.toThrow("Composite operation failed");
      expect(requests).toHaveLength(4);
    } finally {
      try {
        await connection.close();
      } finally {
        if (previous === undefined) delete process.env.ASTRLINK_PASEO_CONFIG;
        else process.env.ASTRLINK_PASEO_CONFIG = previous;
        await new Promise<void>((resolve, reject) =>
          gateway.close((error) => (error ? reject(error) : resolve())),
        );
      }
    }
    // On Windows the fixture starts one selected target and two rejected candidates.
  },
  process.platform === "win32" ? 240000 : 60000,
);

test("late Pi events cannot settle a later turn after deadline", async () => {
  const home = await mkdtemp(join(tmpdir(), "astrlink-pi-late-"));
  const script = join(home, "late.mjs");
  await writeFile(
    script,
    `import {createInterface} from 'node:readline'; import {writeFileSync} from 'node:fs'; for await (const line of createInterface({input:process.stdin})) { const m=JSON.parse(line); if(m.type==="prompt")writeFileSync("prompt.seen","received",{flag:"wx"}); process.stdout.write(JSON.stringify({type:'response',id:m.id,success:true})+'\\n'); if(m.type==='prompt') setTimeout(()=>process.stdout.write(JSON.stringify({type:'agent_end',messages:[{role:'assistant',content:[{type:'text',text:'stale'}]}]})+'\\n'),300); }`,
  );
  const runtime = new PiRpcRuntime(
    {
      kind: "pi-rpc",
      command: process.execPath,
      entrypoint: script,
      agentDirectory: home,
      modelProvider: "fixture",
    },
    home,
    "fixture-model",
    {
      open: process.platform === "win32" ? 60000 : 15000,
      command: 5000,
      turn: 80,
      close: 5000,
    },
  );
  await runtime.request("open", { history: [] });
  await expect(runtime.request("prompt", { text: "one" })).rejects.toThrow(
    "Pi turn deadline",
  );
  await expect(runtime.request("prompt", { text: "two" })).rejects.toThrow();
  await Promise.all([runtime.close(), runtime.close()]);
  expect(await readFile(join(home, "prompt.seen"), "utf8")).toBe("received");
}, 12000);

test.skipIf(process.platform !== "win32")(
  "an unexpected Pi exit cannot fake shutdown through stderr",
  async () => {
    const script = join(stage!, "early.mjs");
    await writeFile(
      script,
      "console.error('SUPERVISOR_STOPPED active=0');process.exit(0)",
    );
    const runtime = new PiRpcRuntime(
      {
        kind: "pi-rpc",
        command: process.execPath,
        entrypoint: script,
        agentDirectory: stage!,
        modelProvider: "fixture",
      },
      stage!,
      "fixture-model",
    );
    await expect(runtime.request("open", { history: [] })).rejects.toThrow();
    for (let i = 0; i < 2; i++)
      await expect(runtime.close()).rejects.toThrow("reconciliation required");
  },
  25000,
);

test("unconfirmed process closure blocks reconciliation", async () => {
  await expect(
    requireProcessClose(new Promise<void>(() => {}), 30),
  ).rejects.toThrow("shutdown not confirmed");
});
