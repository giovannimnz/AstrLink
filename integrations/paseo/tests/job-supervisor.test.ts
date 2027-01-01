import { afterAll, beforeAll, describe, expect, test } from "bun:test";
import { dlopen, ptr } from "bun:ffi";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";

function deadline<T>(
  promise: Promise<T>,
  ms: number,
  label: string,
): Promise<T> {
  return new Promise((done, reject) => {
    const timer = setTimeout(() => reject(new Error(label + " timeout")), ms);
    promise.then(
      (value) => {
        clearTimeout(timer);
        done(value);
      },
      (error) => {
        clearTimeout(timer);
        reject(error);
      },
    );
  });
}

const WAIT_OBJECT_0 = 0;
const WAIT_TIMEOUT = 258;
const SYNCHRONIZE = 0x100000;
const PROCESS_QUERY_LIMITED_INFORMATION = 0x1000;

// The grandchild reports its own creation FILETIME, not just the parent's PID observation.
// Reopen the same process while live, then keep that handle until the supervisor exits.
function trackLiveProcess(pid: number, created: string) {
  const kernel = dlopen("kernel32.dll", {
    OpenProcess: { args: ["u32", "i32", "u32"], returns: "ptr" },
    GetProcessTimes: {
      args: ["ptr", "ptr", "ptr", "ptr", "ptr"],
      returns: "i32",
    },
    WaitForSingleObject: { args: ["ptr", "u32"], returns: "u32" },
    CloseHandle: { args: ["ptr"], returns: "i32" },
  });
  const k = kernel.symbols;
  const handle = k.OpenProcess(
    SYNCHRONIZE | PROCESS_QUERY_LIMITED_INFORMATION,
    0,
    pid,
  );
  if (!handle) {
    kernel.close();
    throw new Error("OpenProcess failed, cannot certify descendant exit");
  }
  const close = () => {
    k.CloseHandle(handle);
    kernel.close();
  };
  try {
    const times = new BigUint64Array(4);
    expect(
      k.GetProcessTimes(
        handle,
        ptr(times, 0),
        ptr(times, 8),
        ptr(times, 16),
        ptr(times, 24),
      ),
    ).toBe(1);
    expect(times[0].toString()).toBe(created);
    expect(k.WaitForSingleObject(handle, 0)).toBe(WAIT_TIMEOUT);
    return { close, wait: (ms: number) => k.WaitForSingleObject(handle, ms) };
  } catch (error) {
    close();
    throw error;
  }
}

const grandchild = `
  const { dlopen, ptr } = require("bun:ffi");
  const k = dlopen("kernel32.dll", {
    GetCurrentProcess: { args: [], returns: "i64" },
    GetProcessTimes: { args: ["i64","ptr","ptr","ptr","ptr"], returns:"i32" },
  }).symbols;
  const t = new BigUint64Array(4);
  if(!k.GetProcessTimes(k.GetCurrentProcess(),ptr(t),ptr(t,8),ptr(t,16),ptr(t,24))) process.exit(3);
  console.log(JSON.stringify({pid:process.pid,created:t[0].toString()}));
  setInterval(()=>{},1000);
`;

const primary = `
  const {spawn} = require('node:child_process');
  const c = spawn(process.execPath, ['-e',${JSON.stringify(grandchild)}], {
    stdio: ['ignore','pipe','ignore'], windowsHide:true,
  });
  c.stdout.pipe(process.stdout);
  console.error('SUPERVISOR_STOPPED active=0');
  process.stdin.on('data', data=>process.stdout.write(data));
  setInterval(()=>{},1000);
`;

// Close only the read end. The child must still be alive when the write fails.
const brokenPipe = `
  const k = require("bun:ffi").dlopen("kernel32.dll",{
    GetStdHandle:{args:["i32"],returns:"ptr"},
    CloseHandle:{args:["ptr"],returns:"i32"},
  }).symbols;
  if (!k.CloseHandle(k.GetStdHandle(-10))) process.exit(4);
  console.log("closed");
  setInterval(()=>{},1000);
`;

function launch(exe: string, args: string[]) {
  const child = spawn(exe, args, {
    windowsHide: true,
    stdio: ["pipe", "pipe", "pipe"],
  });
  const exited = once(child, "close");
  let out = "",
    err = "";
  child.stdout.setEncoding("utf8");
  child.stderr.setEncoding("utf8");
  child.stdout.on("data", (chunk: string) => {
    out += chunk;
  });
  child.stderr.on("data", (chunk: string) => {
    err += chunk;
  });
  return {
    child,
    stderr: () => err,
    async readUntil(marker: string) {
      while (!out.includes(marker)) {
        const received = await Promise.race([
          once(child.stdout, "data").then(() => true),
          exited.then(() => false),
        ]);
        if (!received && !out.includes(marker))
          throw new Error("Premature exit: " + err);
      }
      return out;
    },
    async exit() {
      return deadline(exited, 15000, "supervisor exit");
    },
    async cleanup() {
      if (child.exitCode === null && child.signalCode === null) {
        child.stdin.end();
        child.kill();
      }
      await deadline(exited, 10000, "fixture cleanup");
    },
  };
}

describe.skipIf(process.platform !== "win32")("Windows JobSupervisor", () => {
  let scratch: string;
  let exe: string;
  beforeAll(async () => {
    scratch = await mkdtemp(join(tmpdir(), "astrlink-job-fixture-"));
    exe = join(scratch, "supervisor.exe");
    const compiler = join(
      process.env.WINDIR!,
      "Microsoft.NET/Framework64/v4.0.30319/csc.exe",
    );
    const build = spawn(
      compiler,
      [
        "/nologo",
        "/target:winexe",
        "/optimize+",
        `/out:${exe}`,
        resolve(import.meta.dir, "../supervisor/JobSupervisor.cs"),
      ],
      { windowsHide: true, stdio: "pipe" },
    );
    let log = "";
    build.stdout.on("data", (s) => {
      log += s;
    });
    build.stderr.on("data", (s) => {
      log += s;
    });
    try {
      const [code] = await deadline(once(build, "close"), 30000, "compiler");
      if (code !== 0) throw new Error("Supervisor build failed: " + log);
    } finally {
      if (build.exitCode === null && build.signalCode === null) build.kill();
    }
  }, 40000);
  afterAll(async () => {
    if (scratch)
      await rm(scratch, { force: true, recursive: true, maxRetries: 3 });
  });

  for (const action of ["eof", "kill"] as const) {
    test(
      "supervised tree exits on " + action + " with redirected grandchild",
      async () => {
        const run = launch(exe, [process.execPath, "-e", primary]);
        let observed: ReturnType<typeof trackLiveProcess> | undefined;
        try {
          const first = (
            await deadline(run.readUntil("\n"), 15000, "grandchild identity")
          ).split("\n")[0];
          const { pid, created } = JSON.parse(first);
          expect(pid).toBeGreaterThan(0);
          observed = trackLiveProcess(pid, created);
          run.child.stdin.write("fixture-rpc\n");
          await deadline(run.readUntil("fixture-rpc"), 5000, "stdio echo");
          expect(run.stderr()).toContain("SUPERVISOR_STOPPED active=0");
          expect(run.child.exitCode).toBeNull();
          expect(observed.wait(0)).toBe(WAIT_TIMEOUT);
          if (action === "eof") run.child.stdin.end();
          else expect(run.child.kill()).toBe(true);
          const [code, signal] = await run.exit();
          if (action === "eof") expect([code, signal]).toEqual([0, null]);
          else expect([code, signal]).not.toEqual([0, null]);
          expect(observed.wait(action === "eof" ? 0 : 5000)).toBe(
            WAIT_OBJECT_0,
          );
        } finally {
          observed?.close();
          await run.cleanup();
        }
      },
      45000,
    );
  }
  test("EOF confirms all live job members, including sibling processes", async () => {
    const siblings = `
      const {spawn} = require("node:child_process");
      const {createInterface} = require("node:readline");
      const ready = [];
      for (let i = 0; i < 2; i++) {
        const child = spawn(process.execPath, ["-e", ${JSON.stringify(grandchild)}], {
          windowsHide: true, stdio: ["ignore", "pipe", "ignore"]
        });
        createInterface({input: child.stdout}).once("line", line => {
          ready.push(JSON.parse(line));
          if (ready.length === 2) console.log(JSON.stringify(ready));
        });
      }
    `;
    const run = launch(exe, [process.execPath, "-e", siblings]);
    const handles: ReturnType<typeof trackLiveProcess>[] = [];
    try {
      const line = await deadline(run.readUntil("\n"), 15000, "siblings ready");
      const identities = JSON.parse(line.split("\n")[0]) as {
        pid: number;
        created: string;
      }[];
      expect(identities).toHaveLength(2);
      expect(new Set(identities.map((child) => child.pid)).size).toBe(2);
      for (const { pid, created } of identities)
        handles.push(trackLiveProcess(pid, created));
      for (const handle of handles) expect(handle.wait(0)).toBe(WAIT_TIMEOUT);
      run.child.stdin.end();
      expect(await run.exit()).toEqual([0, null]);
      for (const handle of handles) expect(handle.wait(0)).toBe(WAIT_OBJECT_0);
    } finally {
      for (const handle of handles) handle.close();
      await run.cleanup();
    }
  }, 45000);

  test("invalid executable fails closed before readiness", async () => {
    const run = launch(exe, [join(scratch, "missing.exe")]);
    try {
      run.child.stdin.end();
      expect(await run.exit()).toEqual([1, null]);
      expect(run.stderr()).toContain("SUPERVISOR_ERROR");
      expect(run.stderr()).not.toContain("SUPERVISOR_READY");
    } finally {
      await run.cleanup();
    }
  }, 25000);

  test("drive-relative executable is rejected before CreateProcess", async () => {
    const run = launch(exe, ["C:missing-fixture.exe"]);
    try {
      run.child.stdin.end();
      expect(await run.exit()).toEqual([2, null]);
      expect(run.stderr()).toContain("invalid executable");
    } finally {
      await run.cleanup();
    }
  }, 25000);

  for (const exitCode of [0, 7]) {
    test(
      "forged stderr and unexpected exit " +
        exitCode +
        " with stdin open cannot certify stop",
      async () => {
        const run = launch(exe, [
          process.execPath,
          "-e",
          "console.error('SUPERVISOR_STOPPED active=0');process.exit(" +
            exitCode +
            ")",
        ]);
        try {
          expect(await run.exit()).toEqual([1, null]);
          expect(run.child.stdin.writableEnded).toBe(false);
          expect(run.stderr()).toContain("SUPERVISOR_STOPPED active=0");
          expect(run.stderr()).toContain("SUPERVISOR_ERROR");
        } finally {
          await run.cleanup();
        }
      },
      25000,
    );
  }
  for (const end of [false, true]) {
    test(
      "failed child pipe write must fail even when host EOF is " + end,
      async () => {
        const run = launch(exe, [process.execPath, "-e", brokenPipe]);
        try {
          await deadline(run.readUntil("closed"), 12000, "reader closure");
          if (end) run.child.stdin.end("undeliverable\n");
          else run.child.stdin.write("undeliverable\n");
          expect(await run.exit()).toEqual([1, null]);
          expect(run.child.stdin.writableEnded).toBe(end);
          expect(run.stderr()).toContain("SUPERVISOR_ERROR stdin write failed");
        } finally {
          await run.cleanup();
        }
      },
      35000,
    );
  }
});
