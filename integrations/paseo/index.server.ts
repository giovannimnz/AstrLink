import type { PluginServerContext } from "@getpaseo/plugin/server";
import { createCompositeProvider } from "./server/provider.js";
export { createCompositeProvider };
// Only the trusted server bootstrap supplies capabilities. A directory
// install without bindings cannot obtain access from client settings.
export function createServerEntry(
  bindings: Parameters<typeof createCompositeProvider>[0] = {},
) {
  return function contribute(server: PluginServerContext) {
    server.registerProvider(createCompositeProvider(bindings));
    return () => {};
  };
}
// Paseo 0.14 copies CommonJS exports before evaluating top-level calls.
// Keep the directory entry hoisted and trusted bindings opt-in.
export default function contribute(server: PluginServerContext) {
  return createServerEntry()(server);
}
