import { expect, test } from "bun:test";
import { mkdtemp, rm, cp, copyFile } from "node:fs/promises";
import { join, resolve, isAbsolute } from "node:path";
import { tmpdir } from "node:os";

test("the production directory entry exports a setup function after Paseo 0.14 CommonJS conversion", async () => {
  const server = process.env.ASTRLINK_PASEO_SERVER_ROOT;
  const node = Bun.which("node");
  if (!server || !isAbsolute(server) || !node)
    throw new Error(
      "Provide Node and the absolute @getpaseo/server 0.14.0 directory via ASTRLINK_PASEO_SERVER_ROOT",
    );
  const root = await mkdtemp(join(tmpdir(), "paseo-directory-"));
  try {
    const source = resolve(import.meta.dir, "..");
    const directory = join(root, "plugin");
    await cp(join(source, "server"), join(directory, "server"), {
      recursive: true,
    });
    for (const name of ["package.json", "paseo-plugin.json", "index.server.ts"])
      await copyFile(join(source, name), join(directory, name));
    const env: Record<string, string> = {
      HOME: root,
      USERPROFILE: root,
      TEMP: root,
      TMP: root,
      TMPDIR: root,
      APPDATA: root,
      LOCALAPPDATA: root,
      PATH: root,
      GOMAXPROCS: "1",
    };
    for (const key of ["SystemRoot", "WINDIR"])
      if (process.env[key]) env[key] = process.env[key]!;
    if (process.platform === "win32") {
      env.ESBUILD_BINARY_PATH = join(root, "esbuild.exe");
      await copyFile(
        resolve(server, "../../@esbuild/win32-x64/esbuild.exe"),
        env.ESBUILD_BINARY_PATH,
      );
    }
    const child = Bun.spawn(
      [
        node,
        "--no-global-search-paths",
        join(import.meta.dir, "fixtures/directory-bundle.mjs"),
        server,
        directory,
      ],
      {
        cwd: root,
        env,
        stdin: "ignore",
        stdout: "pipe",
        stderr: "pipe",
        windowsHide: true,
      },
    );
    const [code, out, err] = await Promise.all([
      child.exited,
      new Response(child.stdout).text(),
      new Response(child.stderr).text(),
    ]);
    const lines = out.trim().split(/\r?\n/);
    if (out.trim()) console.info("Paseo bundle", lines[0]);
    if (code !== 0)
      throw new Error(
        err.includes("Plugin server bundle must default export a function")
          ? "Plugin server bundle must default export a function"
          : "Paseo compiler or evaluator failed: " + err.slice(0, 360),
      );
    expect(JSON.parse(lines.at(-1)!)).toEqual({
      id: "astrlink-composite",
      defaultExport: "function",
      registrations: ["astrlink-composite"],
      cleaned: true,
    });
  } finally {
    await rm(root, { recursive: true, force: true, maxRetries: 3 });
  }
}, 120000);
