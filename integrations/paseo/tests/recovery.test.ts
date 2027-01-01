import { afterEach, expect, test } from "bun:test";
import { createHash } from "node:crypto";
import {
  appendFileSync,
  existsSync,
  linkSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  rmSync,
  symlinkSync,
  unlinkSync,
  watch,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { createCompositeProvider } from "../server/provider.js";
import type { ProviderEvent } from "@getpaseo/plugin/server/provider";
import { ConversationJournal } from "../server/journal.js";
import { within } from "./support/host.js";

const roots: string[] = [];
afterEach(() => {
  for (const journal of handles.splice(0)) journal.close();
  for (const root of roots.splice(0))
    rmSync(root, { recursive: true, force: true });
});
function fixture() {
  const cwd = mkdtempSync(join(tmpdir(), "paseo-journal-"));
  roots.push(cwd);
  const stateDirectory = join(cwd, "state");
  mkdirSync(stateDirectory);
  const sessionId = "durable";
  const agentId = "agent";
  const base = join(
    stateDirectory,
    createHash("sha256").update(sessionId).digest("hex"),
  );
  return { scope: { stateDirectory, cwd, sessionId, agentId }, base };
}
const reply = (id: string, text = id) => ({
  type: "timeline.item" as const,
  sessionId: "durable",
  item: { type: "assistant_message" as const, id, text },
});
function legacy() {
  const { scope, base } = fixture();
  const manifest = {
    version: 1,
    sessionId: scope.sessionId,
    agentId: scope.agentId,
    cwd: scope.cwd,
    count: 1,
    generation: 0,
    targetId: "a",
  };
  writeFileSync(base + ".json", JSON.stringify(manifest));
  writeFileSync(base + ".jsonl", JSON.stringify(reply("first")) + "\n");
  return { scope, base, manifest };
}

test("v1 ignores an uncommitted valid event and torn tail, twice, without loading any runtime or audit", async () => {
  const { scope, base } = legacy();
  const previous = process.env.ASTRLINK_PASEO_CONFIG;
  const filename = join(scope.cwd, "config.json");
  writeFileSync(
    filename,
    JSON.stringify({
      stateDirectory: scope.stateDirectory,
      defaultTargetId: "a",
      targets: [
        {
          id: "a",
          runtime: "runtime",
          provider: "provider",
          account: "account",
          model: "model",
          label: "Model",
          transport: { kind: "jsonl", command: process.execPath, args: [] },
        },
      ],
    }),
  );
  appendFileSync(
    base + ".jsonl",
    JSON.stringify(reply("uncommitted")) + "\n" + '{"type":',
  );
  process.env.ASTRLINK_PASEO_CONFIG = filename;
  try {
    for (const transport of ["connection1", "connection2"]) {
      const connection = await createCompositeProvider().connect({
        versions: [1],
        capabilities: [
          "prompt.message",
          "session.configure",
          "session.persistence",
        ],
      });
      try {
        const events: ProviderEvent[] = [];
        const ready = new Promise<void>((resolve) => {
          connection.onEvent((event) => {
            events.push(event);
            if (
              event.type === "session.ready" ||
              event.type === "request.failed"
            )
              resolve();
          });
        });
        await connection.send({
          type: "session.open",
          requestId: "recover",
          sessionId: transport,
          history: "replay",
          config: {
            cwd: scope.cwd,
            env: { PASEO_AGENT_ID: scope.agentId },
            mcpServers: {},
            settings: {},
            persist: true,
          },
          persistence: {
            version: 1,
            data: { sessionId: scope.sessionId, generation: 0 },
          },
        });
        await ready;
        expect(events.some((e) => e.type === "session.ready")).toBe(true);
        expect(events.filter((e) => e.type === "timeline.item")).toEqual([
          { ...reply("first"), sessionId: transport },
        ]);
        expect(readFileSync(base + ".jsonl", "utf8")).toBe(
          JSON.stringify(reply("first")) + "\n",
        );
      } finally {
        await connection.close();
      }
    }
  } finally {
    if (previous === undefined) delete process.env.ASTRLINK_PASEO_CONFIG;
    else process.env.ASTRLINK_PASEO_CONFIG = previous;
  }
});

function instance(scope: ConstructorParameters<typeof ConversationJournal>[0]) {
  const journal = new ConversationJournal(scope);
  handles.push(journal);
  return journal;
}
const handles: ConversationJournal[] = [];
test("the target digest follows selection, survives a stale pointer, and cannot change on replay", async () => {
  const { scope } = fixture();
  const first = instance(scope);
  const a = "a".repeat(64),
    b = "b".repeat(64);
  expect((await first.create("a", a)).targetDigest).toBe(a);
  await expect(first.switchTarget(0, "bad", "b", "invalid")).rejects.toThrow();
  await expect(first.switchTarget(0, "missing", "b")).rejects.toThrow();
  expect(await first.switchTarget(0, "switch", "b", b)).toBe(1);
  first.close();
  const second = instance(scope);
  expect((await second.restore(0)).targetDigest).toBe(b);
  expect(await second.switchTarget(0, "switch", "b", b)).toBe(1);
  await expect(second.switchTarget(0, "switch", "b", a)).rejects.toThrow();
});

// Inject only in a separate process. Both fsync calls and the post-rename
// transition use the real filesystem. Exit bypasses the journal's finally.
async function crashAtReplace(
  scope: ReturnType<typeof fixture>["scope"],
  base: string,
  point: "before" | "after" | "create",
) {
  const code = [
    'import {mock} from "bun:test";',
    'import * as fs from "node:fs";',
    "const original={...fs};",
    "const fdPaths=new Map(), synced=new Set();",
    "const base=" +
      JSON.stringify(base) +
      ",scope=" +
      JSON.stringify(scope) +
      ",point=" +
      JSON.stringify(point) +
      ";",
    'mock.module("node:fs",()=>({...original,',
    "openSync(path,...args){const fd=original.openSync(path,...args);fdPaths.set(fd,path);return fd},",
    "fsyncSync(fd){original.fsyncSync(fd);synced.add(fdPaths.get(fd))},",
    "renameSync(src,dst){",
    'if(src!==base+".json.tmp"||dst!==base+".json")return original.renameSync(src,dst);',
    'if(!synced.has(src)||!synced.has(base+".jsonl"))process.exit(71);',
    'if(point!=="after")process.exit(81);',
    "original.renameSync(src,dst);process.exit(82);",
    "}}));",
    'const {ConversationJournal}=await import("./journal.ts");',
    "const j=new ConversationJournal(scope);",
    'if(point==="create"){await j.create("a")}else{await j.restore(0);await j.append(' +
      JSON.stringify(reply("b")) +
      ")}",
    "process.exit(72);",
  ].join("\n");
  const child = Bun.spawn([process.execPath, "-e", code], {
    cwd: resolve(import.meta.dir, "../server"),
    stdout: "ignore",
    stderr: "pipe",
    windowsHide: true,
  });
  expect(await child.exited).toBe(point === "after" ? 82 : 81);
}
for (const point of ["before", "after"] as const) {
  test(
    "abrupt process exit " +
      point +
      " manifest replacement keeps the flushed checkpoint across two restarts",
    async () => {
      const { scope, base } = fixture();
      const first = instance(scope);
      await first.create("a");
      await first.append(reply("a"));
      first.close();
      await crashAtReplace(scope, base, point);
      const expected = point === "before" ? ["a"] : ["a", "b"];
      expect(
        readFileSync(base + ".jsonl", "utf8")
          .trimEnd()
          .split("\n")
          .map((line) => JSON.parse(line).item.id),
      ).toEqual(["a", "b"]);
      expect(JSON.parse(readFileSync(base + ".json", "utf8")).count).toBe(
        expected.length,
      );
      expect(existsSync(base + ".json.tmp")).toBe(point === "before");
      for (let i = 0; i < 2; i++) {
        const opened = instance(scope);
        const state = await opened.restore(0);
        expect(state.events.map((e) => e.item.id)).toEqual(expected);
        expect([state.generation, state.targetId]).toEqual([0, "a"]);
        if (i === 1) await opened.append(reply("c"));
        opened.close();
      }
      expect(
        (await instance(scope).restore(0)).events.map((e) => e.item.id),
      ).toEqual([...expected, "c"]);
    },
    30000,
  );
}
test("interrupted create resumes only the identical empty staged conversation and never adopts an orphan transcript", async () => {
  const { scope, base } = fixture();
  await crashAtReplace(scope, base, "create");
  expect(existsSync(base + ".json")).toBe(false);
  expect(readFileSync(base + ".jsonl", "utf8")).toBe("");
  await expect(instance(scope).restore(0)).rejects.toThrow();
  await expect(
    instance({ ...scope, agentId: "other" }).create("a"),
  ).rejects.toThrow();
  await expect(instance(scope).create("b")).rejects.toThrow();
  const recovered = instance(scope);
  expect((await recovered.create("a")).events).toEqual([]);
  await recovered.append(reply("ok"));
  recovered.close();
  expect(
    (await instance(scope).restore(0)).events.map((e) => e.item.id),
  ).toEqual(["ok"]);
  const other = fixture();
  await crashAtReplace(other.scope, other.base, "create");
  const row = JSON.stringify(reply("unclaimed")) + "\n";
  appendFileSync(other.base + ".jsonl", row);
  await expect(instance(other.scope).create("a")).rejects.toThrow();
  expect(readFileSync(other.base + ".jsonl", "utf8")).toBe(row);
}, 30000);
test("restart checks the canonical workspace before replay even when the junction spelling is unchanged", async () => {
  const { scope, base } = fixture();
  const a = join(scope.cwd, "workspace-a"),
    b = join(scope.cwd, "workspace-b"),
    link = join(scope.cwd, "working");
  mkdirSync(a);
  mkdirSync(b);
  symlinkSync(a, link, "junction");
  const linked = { ...scope, cwd: link };
  const first = instance(linked);
  await first.create("a");
  await first.append(reply("only-a"));
  first.close();
  const control = instance(linked);
  expect((await control.restore(0)).events.map((e) => e.item)).toEqual([
    reply("only-a").item,
  ]);
  control.close();
  unlinkSync(link);
  symlinkSync(b, link, "junction");
  const manifest = readFileSync(base + ".json", "utf8");
  appendFileSync(base + ".jsonl", '{"partial":');
  const original = readFileSync(base + ".jsonl", "utf8");
  await expect(instance(linked).restore(0)).rejects.toThrow();
  await expect(instance(linked).deleteHistory(0)).rejects.toThrow();
  expect(readFileSync(base + ".jsonl", "utf8")).toBe(original);
  expect(readFileSync(base + ".json", "utf8")).toBe(manifest);
  unlinkSync(link);
  symlinkSync(a, link, "junction");
  expect((await instance(linked).restore(0)).events.map((e) => e.item)).toEqual(
    [reply("only-a").item],
  );
});
test("v1 without a canonical workspace cannot acquire an identity from a current junction", async () => {
  const { scope, base, manifest } = legacy();
  const destination = fixture().scope.cwd;
  const cwd = join(scope.cwd, "unverified");
  symlinkSync(destination, cwd, "junction");
  const bytes = JSON.stringify({ ...manifest, cwd });
  writeFileSync(base + ".json", bytes);
  await expect(instance({ ...scope, cwd }).restore(0)).rejects.toThrow();
  expect(readFileSync(base + ".json", "utf8")).toBe(bytes);
});
test("committed generation catches up an old pointer, with ordered segment-scoped replay and idempotent switch", async () => {
  const { scope, base } = fixture();
  const a = instance(scope);
  await a.create("a");
  const original = {
    ...reply("same", "  你好 \n AstrLink 🌎  "),
    attachments: ["sha256:" + "a".repeat(64)],
  };
  await expect(
    a.append({ ...original, attachments: ["../other"] }),
  ).rejects.toThrow();
  const ctx = { turnId: "turn1", segmentId: "first", eventId: "event1" };
  await expect(
    a.append({ ...original, sessionId: "another-conversation" }, ctx),
  ).rejects.toThrow();
  expect(await a.append(original, ctx)).toBe(true);
  expect(await a.append(original, ctx)).toBe(false);
  await expect(a.append(reply("same", "changed"), ctx)).rejects.toThrow();
  expect(await a.switchTarget(0, "switch1", "b")).toBe(1);
  await expect(
    a.append(original, { ...ctx, segmentId: "first" }),
  ).rejects.toThrow();
  expect(
    await a.append(reply("same", "reply2"), {
      ...ctx,
      turnId: "turn2",
      segmentId: "second",
    }),
  ).toBe(true);
  a.close();
  const b = instance(scope);
  const state = await b.restore(0);
  expect(state.generation).toBe(1);
  expect(state.targetId).toBe("b");
  expect(state.events[0]?.attachments).toEqual(original.attachments);
  expect(state.switches).toMatchObject([
    { operationId: "switch1", from: "a", to: "b", generation: 1 },
  ]);
  expect(
    state.events.map((e) => [e.seq, e.turnId, e.segmentId, e.item]),
  ).toEqual([
    [1, "turn1", "first", original.item],
    [2, "turn2", "second", reply("same", "reply2").item],
  ]);
  expect(await b.switchTarget(0, "switch1", "b")).toBe(1);
  await expect(b.switchTarget(0, "switch1", "c")).rejects.toThrow();
  await expect(b.switchTarget(0, "another", "c")).rejects.toThrow();
  expect(
    readFileSync(base + ".jsonl", "utf8")
      .trimEnd()
      .split("\n"),
  ).toHaveLength(2);
  expect(await b.switchTarget(1, "switch2", "a")).toBe(2);
  expect((await instance(scope).restore(0)).switches).toHaveLength(2);
});

test("disk compare-and-swap rejects stale positions in this process and after a different process exits", async () => {
  const { scope } = fixture();
  const first = instance(scope),
    second = instance(scope);
  await first.create("a");
  await second.restore(0);
  await first.append(reply("committed"));
  await expect(second.assertCurrent()).rejects.toThrow();
  await expect(second.append(reply("stale"))).rejects.toThrow();
  await expect(second.switchTarget(0, "stale-switch", "b")).rejects.toThrow();
  const child = Bun.spawn(
    [
      process.execPath,
      "-e",
      [
        'import {ConversationJournal} from "./journal.ts";',
        "const scope=" + JSON.stringify(scope) + ";",
        "const j=new ConversationJournal(scope);",
        "await j.restore(0);",
        "try {await new ConversationJournal(scope).deleteHistory(0);process.exit(7)} catch {}",
        'await j.switchTarget(0,"external","b");process.exit(90);',
      ].join("\n"),
    ],
    {
      cwd: resolve(import.meta.dir, "../server"),
      stdout: "ignore",
      stderr: "pipe",
      windowsHide: true,
    },
  );
  expect(await child.exited).toBe(90);
  await expect(first.append(reply("stale"))).rejects.toThrow();
  const restored = await instance(scope).restore(0);
  expect(restored.events.map((e) => e.item)).toEqual([reply("committed").item]);
  expect(restored.targetId).toBe("b");
}, 30000);

test("two independent homes share the workspace lease through a junction while a different workspace progresses", async () => {
  const ownerRoot = fixture().scope;
  const contenderRoot = fixture().scope;
  const alias = join(contenderRoot.cwd, "alias");
  symlinkSync(ownerRoot.cwd, alias, "junction");
  const settings = (temp: string) =>
    ({
      env: { ...process.env, TMP: temp, TEMP: temp, TMPDIR: temp },
      cwd: resolve(import.meta.dir, "../server"),
      stdout: "pipe",
      stderr: "pipe",
      windowsHide: true,
    }) as const;
  const script = 'import {withWorkspaceLease} from "./session.ts";\n';
  const owner = Bun.spawn(
    [
      process.execPath,
      "-e",
      script +
        [
          "const spec=" + JSON.stringify(ownerRoot) + ";",
          "await withWorkspaceLease(spec.stateDirectory,spec.cwd,async()=>{",
          "  console.log('OWNED');",
          "  await Bun.stdin.text();",
          "});",
        ].join("\n"),
    ],
    { ...settings(ownerRoot.cwd), stdin: "pipe" },
  );
  try {
    // Only the holder announces ownership. No release byte or EOF is sent
    // until the second OS process has attempted both canonical workspaces.
    const ready = await owner.stdout.getReader().read();
    expect(new TextDecoder().decode(ready.value).trim()).toBe("OWNED");
    const contender = Bun.spawn(
      [
        process.execPath,
        "-e",
        script +
          [
            "const spec=" + JSON.stringify(contenderRoot) + ";",
            "const alias=" + JSON.stringify(alias) + ";",
            "let entered=0, refused=false, independent=0;",
            "try{await withWorkspaceLease(spec.stateDirectory,alias,async()=>{entered++})}catch{refused=true}",
            "await withWorkspaceLease(spec.stateDirectory,spec.cwd,async()=>{independent++});",
            "console.log(JSON.stringify({entered,refused,independent}));",
          ].join("\n"),
      ],
      settings(contenderRoot.cwd),
    );
    expect(contender.pid).not.toBe(owner.pid);
    const output = await new Response(contender.stdout).text();
    expect(await contender.exited).toBe(0);
    expect(JSON.parse(output)).toEqual({
      entered: 0,
      refused: true,
      independent: 1,
    });
    expect(owner.exitCode).toBeNull();
  } finally {
    owner.stdin.end();
    await owner.exited;
  }
  expect(owner.exitCode).toBe(0);
  // A link rejected unconditionally would be a false positive above.
  const { withWorkspaceLease } = await import("../server/session.js");
  expect(
    await withWorkspaceLease(
      contenderRoot.stateDirectory,
      alias,
      async () => "admitted",
    ),
  ).toBe("admitted");
}, 30000);

// Exercise two independent SDK connections in different OS processes. The
// existing tool fixture records a real filesystem effect before waiting for
// "probe" and "release". Neither provider gets a special recovery verifier.
const providerChild = String.raw`
import {createCompositeProvider} from "./provider.ts";
const [role,workspace,other]=process.argv.slice(-3);
const conn=await createCompositeProvider().connect({
  versions:[1],capabilities:["prompt.message","session.configure","session.persistence"]
});
async function dispatch(input){
  const events=[];
  let unsubscribe;
  const done=new Promise(resolve=>{
    let turn;
    unsubscribe=conn.onEvent(e=>{
      events.push(e);
      if(input.type==="session.open"){
        if(e.requestId===input.requestId&&(e.type==="request.completed"||e.type==="request.failed"))resolve();
        return;
      }
      if(e.sessionId!==input.sessionId)return;
      if(e.type==="session.prompt_result"&&e.clientMessageId===input.prompt.clientMessageId){
        if(e.result.type==="turn")turn=e.result.turnId;
        else resolve();
      }
      if(e.type==="session.turn"&&e.turnId===turn&&e.state!=="started")resolve();
    });
  });
  await conn.send(input);
  await done;
  unsubscribe();
  return events;
}
async function open(sessionId,cwd){
  const events=await dispatch({type:"session.open",sessionId,requestId:"open-"+sessionId,history:"replay",
    config:{cwd,env:{PASEO_AGENT_ID:"agent-"+sessionId},mcpServers:{},settings:{},persist:true}});
  if(!events.some(e=>e.type==="session.ready")||events.at(-1).type!=="request.completed")throw Error("Open failed");
}
async function prompt(sessionId,id){
  const events=await dispatch({type:"session.prompt",sessionId,prompt:{clientMessageId:id,delivery:"auto",input:{type:"message",content:[{type:"text",text:id}]}}});
  const terminal=events.findLast(e=>e.type==="session.turn"&&e.sessionId===sessionId&&e.state!=="started");
  return {id,state:terminal?.state,code:terminal?.error?.code,items:events.filter(e=>e.type==="timeline.item").map(e=>e.item.type)};
}
try {
  await open(role,workspace);
  if(role==="a"){
    console.log(JSON.stringify(await prompt("a","owner")));
  } else {
    await open("other",other);
    const held=await prompt("b","while-held");
    const control=await prompt("other","independent");
    console.log("PROBED");
    await Bun.stdin.text();
    const after=await prompt("b","after-release");
    console.log(JSON.stringify({held,control,after}));
  }
}finally{ await conn.close(); }
`;

function startProvider(
  role: "a" | "b",
  home: ReturnType<typeof fixture>["scope"],
  workspace: string,
  other: string,
) {
  const config = join(home.cwd, "local-config.json");
  writeFileSync(
    config,
    JSON.stringify({
      stateDirectory: home.stateDirectory,
      defaultTargetId: role,
      targets: [
        {
          id: role,
          runtime: role,
          provider: "local",
          account: role,
          model: role,
          label: role,
          contextBytes: 65536,
          transport: {
            kind: "jsonl",
            command: process.execPath,
            args: [
              resolve(import.meta.dir, "fixtures/switch-boundary.mjs"),
              role,
              "tool",
            ],
          },
        },
      ],
    }),
  );
  return Bun.spawn(
    [process.execPath, "-e", providerChild, role, workspace, other],
    {
      cwd: resolve(import.meta.dir, "../server"),
      windowsHide: true,
      env: {
        ...process.env,
        ASTRLINK_PASEO_CONFIG: config,
        TEMP: home.cwd,
        TMP: home.cwd,
        TMPDIR: home.cwd,
      },
      stdin: "pipe",
      stdout: "pipe",
      stderr: "pipe",
    },
  );
}
function evidence(cwd: string) {
  const path = join(cwd, "events");
  return existsSync(path) ? readFileSync(path, "utf8").trim().split("\n") : [];
}
async function witness(cwd: string, signal: string) {
  let ready!: () => void;
  const observed = new Promise<void>((resolve) => (ready = resolve));
  const check = () => {
    if (existsSync(join(cwd, signal))) ready();
  };
  const watcher = watch(cwd, check);
  try {
    check();
    await within(observed, "waiting for owner " + signal, 15000);
  } finally {
    watcher.close();
  }
}
for (const termination of ["release", "kill"] as const) {
  test(
    "provider process " +
      termination +
      " preserves exclusion and a real effect across workspace aliases",
    async () => {
      const a = fixture().scope,
        b = fixture().scope;
      const workspace = join(a.cwd, "shared");
      const alias = join(b.cwd, "alias");
      const other = join(b.cwd, "independent");
      mkdirSync(workspace);
      mkdirSync(other);
      symlinkSync(workspace, alias, "junction");
      const owner = startProvider("a", a, workspace, other);
      let contender: ReturnType<typeof startProvider> | undefined;
      try {
        await witness(workspace, "held");
        const held = ["a:open", "a:dispatch:owner", "a:effect", "a:held:tool"];
        expect(evidence(workspace)).toEqual(held);
        contender = startProvider("b", b, alias, other);
        expect(contender.pid).not.toBe(owner.pid);
        const reader = contender.stdout.getReader();
        const ready = await within(reader.read(), "contender probes", 15000);
        expect(new TextDecoder().decode(ready.value).trim()).toBe("PROBED");

        expect(evidence(workspace)).toEqual(held);
        expect(evidence(other)).toEqual([
          "b:open",
          "b:dispatch:independent",
          "b:effect",
        ]);
        writeFileSync(join(workspace, "probe"), "go");
        await witness(workspace, "probed");
        expect(owner.exitCode).toBeNull();
        expect(evidence(workspace)).toEqual([...held, "a:probe"]);
        if (termination === "kill") {
          owner.kill("SIGKILL");
          expect(await within(owner.exited, "killed provider")).not.toBe(0);
        }
        // Also unblock the fixture if its parent is gone. A late response
        // must never substitute for a durable completion in the dead owner.
        writeFileSync(join(workspace, "release"), "go");
        if (termination === "release") {
          expect(await within(owner.exited, "released provider")).toBe(0);
          expect(JSON.parse(await new Response(owner.stdout).text())).toEqual({
            id: "owner",
            state: "completed",
            items: ["user_message", "tool_call", "assistant_message"],
          });
        }
        // Acquire the real lock independently, without claiming/clearing
        // anything. A refusal below cannot be a stale OS mutex.
        const { withWorkspaceLease } = await import("../server/session.js");
        const pending = await withWorkspaceLease(
          b.stateDirectory,
          alias,
          async (lease) => lease.pending(),
        );
        if (termination === "kill")
          expect(pending).toMatchObject({
            targetId: "a",
            clientMessageId: "owner",
            generation: 0,
          });
        else expect(pending).toBeUndefined();
        contender.stdin.end();
        expect(await within(contender.exited, "second admission", 15000)).toBe(
          0,
        );
        let output = "";
        for (
          let chunk = await reader.read();
          !chunk.done;
          chunk = await reader.read()
        )
          output += new TextDecoder().decode(chunk.value);
        const result = JSON.parse(output);
        const blocked = { state: "failed", code: "RUNTIME_FAILED", items: [] };
        const admitted = {
          state: "completed",
          items: ["user_message", "assistant_message"],
        };
        expect(result.held).toEqual({ id: "while-held", ...blocked });
        expect(result.control).toEqual({ id: "independent", ...admitted });
        expect(result.after).toEqual({
          id: "after-release",
          ...(termination === "kill" ? blocked : admitted),
        });
        const records = evidence(workspace);
        expect(records.filter((r) => r === "a:effect")).toHaveLength(1);
        expect(records.filter((r) => r.startsWith("b:"))).toEqual(
          termination === "kill"
            ? []
            : ["b:open", "b:dispatch:after-release", "b:effect"],
        );
        const after = await withWorkspaceLease(
          b.stateDirectory,
          workspace,
          async (lease) => lease.pending(),
        );
        expect(after).toEqual(pending);
      } finally {
        for (const name of ["probe", "release"])
          writeFileSync(join(workspace, name), "go");
        for (const child of [owner, contender])
          if (child && child.exitCode === null) {
            child.kill("SIGKILL");
            await child.exited;
          }
      }
    },
    60000,
  );
}

test("replacement failure, torn UTF-8 and an uncommitted valid row leave only the checkpoint across two opens", async () => {
  const { scope, base } = fixture();
  const writer = instance(scope);
  await writer.create("a");
  await writer.append(reply("ok"));
  const before = readFileSync(base + ".json", "utf8");
  mkdirSync(base + ".json.tmp");
  await expect(writer.switchTarget(0, "switch", "b")).rejects.toThrow();
  await expect(writer.append(reply("lost"))).rejects.toThrow();
  expect(readFileSync(base + ".json", "utf8")).toBe(before);
  rmSync(base + ".json.tmp", { recursive: true });
  writer.close();
  appendFileSync(base + ".jsonl", JSON.stringify(reply("ghost")) + "\n");
  appendFileSync(base + ".jsonl", Buffer.from([0x7b, 0x22, 0xf0, 0x9f]));
  const next = instance(scope);
  expect((await next.restore(0)).events.map((e) => e.item)).toEqual([
    reply("ok").item,
  ]);
  await next.append(reply("new"));
  next.close();
  const last = await instance(scope).restore(0);
  expect(last.events.map((e) => e.item)).toEqual([
    reply("ok").item,
    reply("new").item,
  ]);
  expect(last.targetId).toBe("a");
});

test("invalid version, future pointer, missing committed record and modified payload all fail closed", async () => {
  const { scope, base, manifest } = legacy();
  await expect(instance(scope).restore(1)).rejects.toThrow();
  for (const bad of [
    { ...manifest, version: 99 },
    { ...manifest, count: 2 },
    { ...manifest, sessionId: "other" },
    { ...manifest, agentId: "other" },
    { ...manifest, cwd: tmpdir() },
  ]) {
    writeFileSync(base + ".json", JSON.stringify(bad));
    await expect(instance(scope).restore(0)).rejects.toThrow();
  }
  writeFileSync(base + ".json", JSON.stringify(manifest));
  const restored = instance(scope);
  await restored.restore(0);
  await restored.append(reply("second"));
  expect(JSON.parse(readFileSync(base + ".v1", "utf8"))).toEqual(manifest);
  restored.close();
  const correct = readFileSync(base + ".jsonl", "utf8");
  writeFileSync(base + ".jsonl", correct.replace("first", "upset"));
  await expect(instance(scope).restore(0)).rejects.toThrow();
  writeFileSync(base + ".jsonl", correct.slice(0, -1));
  await expect(instance(scope).restore(0)).rejects.toThrow();
  expect(readFileSync(base + ".jsonl", "utf8")).toBe(correct.slice(0, -1));
});

test("external paths, junctions and links to another file are never followed", async () => {
  const { scope, base } = legacy();
  expect(() => instance({ ...scope, sessionId: "../other" })).toThrow();
  const other = fixture();
  const junction = join(scope.cwd, "junction");
  symlinkSync(other.scope.stateDirectory, junction, "junction");
  await expect(
    instance({ ...scope, stateDirectory: join(junction, "child") }).create("a"),
  ).rejects.toThrow();
  expect(existsSync(join(other.scope.stateDirectory, "child"))).toBe(false);
  const mirror = join(other.scope.stateDirectory, "mirror");
  linkSync(base + ".jsonl", mirror);
  const before = readFileSync(mirror, "utf8");
  await expect(instance(scope).restore(0)).rejects.toThrow();
  expect(readFileSync(mirror, "utf8")).toBe(before);
});

test("a live session prevents deletion, a tombstone blocks restoration even if a stale pointer is reused", async () => {
  const { scope, base } = fixture();
  const first = instance(scope),
    reader = instance(scope),
    cleaner = instance(scope);
  await first.create("a");
  await first.append(reply("keep"));
  await reader.restore(0);
  await expect(cleaner.deleteHistory(0)).rejects.toThrow();
  first.close();
  await expect(cleaner.deleteHistory(0)).rejects.toThrow();
  reader.close();
  await expect(cleaner.deleteHistory(1)).rejects.toThrow();
  expect(await cleaner.deleteHistory(0)).toBeNull();
  expect(existsSync(base + ".json")).toBe(false);
  expect(existsSync(base + ".jsonl")).toBe(false);
  await expect(instance(scope).restore(0)).rejects.toThrow();
  await expect(instance(scope).create("b")).rejects.toThrow();
});

test("journal never serializes extra runtime credentials or leaks their values in errors", async () => {
  const { scope, base } = fixture();
  const journal = instance(scope);
  const sentinel = "fixture-private-credential";
  await journal.create("a");
  const input = {
    ...reply("a"),
    subscriptionToken: sentinel,
    gatewayToken: sentinel,
  };
  await journal.append(input);
  await expect(
    journal.switchTarget(0, "token:" + sentinel, "b"),
  ).rejects.toThrow();
  await expect(
    journal.switchTarget(0, "next", "Bearer " + sentinel),
  ).rejects.toThrow(/^((?!fixture-private-credential).)*$/);
  for (const ext of [".json", ".jsonl"])
    expect(readFileSync(base + ext, "utf8")).not.toContain(sentinel);
});
