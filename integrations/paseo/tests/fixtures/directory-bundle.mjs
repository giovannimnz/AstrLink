// Use the actual Node worker and the same evaluator as the Paseo daemon.
// Loading the module checks its default export without launching a provider.
import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { pathToFileURL } from "node:url";

const [server, directory] = process.argv.slice(2);
const { version, name } = JSON.parse(
  readFileSync(join(server, "package.json"), "utf8"),
);
if (version !== "0.14.0" || name !== "@getpaseo/server")
  throw new Error("Expected @getpaseo/server 0.14.0");
const file = (name) =>
  pathToFileURL(join(server, "dist/server/server/plugins", name)).href;
const { compileDirectoryPlugin } = await import(file("compiler.js"));
const { evaluateBundle } = await import(file("bundle-evaluator.js"));
const { manifest, serverBundle } = await compileDirectoryPlugin(
  directory,
  version,
);
if (manifest.id !== "astrlink-composite" || !serverBundle)
  throw new Error("Unexpected directory plugin");
const sha = createHash("sha256").update(serverBundle).digest("hex");
console.log(
  JSON.stringify({
    sha,
    eager: serverBundle.includes("value: from[key]"),
    copiedAt: serverBundle.indexOf("module.exports = __toCommonJS("),
    invokedAt: serverBundle.lastIndexOf("= createServerEntry();"),
  }),
);
const setup = evaluateBundle(serverBundle);
const registrations = [];
const cleanup = setup({
  registerProvider(provider) {
    registrations.push(provider.id);
  },
});
if (typeof cleanup !== "function")
  throw new Error("Plugin did not return cleanup");
await cleanup();
console.log(
  JSON.stringify({
    id: manifest.id,
    defaultExport: typeof setup,
    registrations,
    cleaned: true,
  }),
);
