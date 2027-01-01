import type { PluginServerContext } from "@getpaseo/plugin/server";
import { createHash } from "node:crypto";
import { appendFile, readFile } from "node:fs/promises";
import { dirname, join } from "node:path";
import { createCompositeProvider } from "../../server/provider.js";
import { OperationJournal } from "../../server/operation-journal.js";
import { HarnessClient } from "../../server/harness-client.js";

// Test plugin only. The isolated daemon supplies this directory. No gateway
// capability comes from user messages, session settings or plugin source.
export default function contribute(server: PluginServerContext) {
  const state = dirname(process.env.ASTRLINK_PASEO_CONFIG!);
  let opening: Promise<OperationJournal> | undefined;
  const audit = async (stage: string) =>
    appendFile(
      join(state, "resolver.jsonl"),
      JSON.stringify({ stage, pid: process.pid }) + "\n",
    );
  server.registerProvider(
    createCompositeProvider({
      harness: async (scope) => {
        await audit("resolve");
        const pin = JSON.parse(
          await readFile(join(state, "binding.json"), "utf8"),
        );
        const token = await readFile(
          join(state, "gateway", "fixture-token"),
          "utf8",
        );
        if (
          scope.agentId !== pin.agentId ||
          scope.workspace !== join(state, "workspace") ||
          scope.targetId !== "harness" ||
          !scope.conversationId
        )
          throw new Error("Untrusted fixture scope");
        const store = await (opening ??= OperationJournal.open(
          join(state, "operations"),
          "recover",
        ));
        await audit("store-open");
        const origin = {
          ...scope,
          sessionId: "paseo-local-tracer",
          baseUrl: pin.proxy,
          token,
          deviceId: "local-paseo-tracer",
        };
        const digest = createHash("sha256")
          .update(JSON.stringify({ prompt: "fixture-complete-after-effect" }))
          .digest("hex");
        return {
          store,
          client: new HarnessClient(store, origin, async (grant) => {
            const allow =
              grant.clientMessageId === pin.messageId &&
              grant.bodyDigest === digest &&
              grant.checkpoint === 0;
            if (allow) await audit("first-claim");
            return allow;
          }),
          async verifyEffect(proof) {
            if (
              proof.name !== "fixture-write" ||
              proof.toolCallId !== "fixture-write" ||
              proof.bodyDigest !== digest
            )
              return false;
            const req = async (path: string) => {
              const result = await fetch(pin.proxy + path, {
                headers: {
                  authorization: "Bearer " + token,
                  "X-Fixture-Evidence": "1",
                },
                redirect: "error",
                signal: AbortSignal.timeout(10000),
              });
              if (result.status !== 200)
                throw new Error("No independent receipt");
              return (await result.json()) as Record<string, unknown>;
            };
            const [counts, turn] = await Promise.all([
              req("/_fixture/receipts"),
              req("/sessions/" + origin.sessionId + "/turns/" + proof.key),
            ]);
            const ok =
              counts.dispatches === 1 &&
              counts.effects === 1 &&
              turn.status === "completed" &&
              turn.turnId === proof.turnId &&
              turn.bodyDigest === digest &&
              Array.isArray(turn.events) &&
              turn.events.some(
                (e) =>
                  String(e.id) === proof.eventId &&
                  e.eventType === "tool_call" &&
                  e.data?.turnId === proof.turnId &&
                  e.data?.toolCallId === proof.toolCallId,
              );
            if (ok) await audit("effect-verified");
            return ok;
          },
        };
      },
    }),
  );
  return () => {
    void opening?.then((store) => store.close()).catch(() => {});
  };
}
