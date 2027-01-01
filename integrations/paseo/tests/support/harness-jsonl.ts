import type { PluginServerContext } from "@getpaseo/plugin/server";
import { readFile } from "node:fs/promises";
import { dirname, join } from "node:path";
import { createCompositeProvider } from "../../server/provider.js";

// This entrypoint is copied only into the isolated protocol tracer. Normal
// plugin registration has no authority to resolve an ambiguous JSONL effect.
export default function contribute(server: PluginServerContext) {
  const state = dirname(process.env.ASTRLINK_PASEO_CONFIG!);
  server.registerProvider(
    createCompositeProvider({
      verifyRecovery: async (proof) => {
        const permit = JSON.parse(
          await readFile(join(state, "allow-new.json"), "utf8"),
        );
        return (
          proof.workspace === state &&
          proof.targetId === "harness" &&
          proof.generation === 0 &&
          permit.previousKey === proof.clientMessageId &&
          permit.previousTurn === proof.turnId &&
          permit.previousDigest === proof.bodyDigest &&
          permit.nextKey === proof.nextId &&
          permit.nextDigest === proof.nextBodyDigest &&
          proof.clientMessageId !== proof.nextId
        );
      },
    }),
  );
  return () => {};
}
