import type { HandoffCapabilities } from "./handoff.js";
import {
  type VerifyRecovery,
  capabilities,
  CompositeSession,
  ConfirmedTurnFailure,
  ConfirmedCancel,
  ContextRequired,
} from "./session.js";
import { TargetCatalog, type AccountBindings } from "./targets.js";
import { requireProcessClose } from "./pi-rpc.js";
import {
  identifier,
  displayId,
  displayLabel,
  uniqueSelections,
} from "./contracts.js";
export type {
  NativeSegment,
  RuntimeAdapter,
  RuntimeCapabilities,
  TargetSelection,
  PortableEvent,
  RestoreManifest,
} from "./contracts.js";
import {
  negotiateProviderCapabilities,
  ProviderEventSchema,
  ProviderInputSchema,
  requireProviderCapabilities,
  type ProviderConnection,
  type ProviderEvent,
  type ProviderRegistration,
} from "@getpaseo/plugin/server/provider";
import { spawn } from "node:child_process";
import { readFile } from "node:fs/promises";
import { isAbsolute } from "node:path";
import { createInterface } from "node:readline";
import { z } from "zod";

const publicRef = displayId.refine((id) => !/^astr_/i.test(id));
const targetSchema = z
  .object({
    id: publicRef,
    runtime: publicRef,
    provider: publicRef,
    account: publicRef,
    model: publicRef,
    label: displayLabel,
    gateway: z
      .object({ serviceId: publicRef, gatewayTokenRef: publicRef })
      .strict()
      .optional(),
    nativeProfileRef: publicRef.optional(),
    // An explicit server-owned envelope in UTF-8 byte units for the local
    // transports. Null denotes an unknown limit and blocks projection.
    contextBytes: z
      .number()
      .int()
      .positive()
      .max(1024 * 1024)
      .nullable()
      .optional(),
    transport: z.discriminatedUnion("kind", [
      z.object({ kind: z.literal("harness") }).strict(),
      z.object({ kind: z.literal("codex") }).strict(),
      z
        .object({
          kind: z.literal("jsonl"),
          command: z.string().refine(isAbsolute),
          args: z.array(z.string()),
          recoverOnOpen: z.boolean().optional(),
        })
        .strict(),
      z
        .object({
          kind: z.literal("pi-rpc"),
          command: z.string().refine(isAbsolute),
          entrypoint: z.string().refine(isAbsolute),
          agentDirectory: z.string().refine(isAbsolute),
          modelProvider: identifier,
        })
        .strict(),
    ]),
  })
  .strict();
const configurationSchema = z
  .object({
    stateDirectory: z.string().refine(isAbsolute),
    defaultTargetId: identifier,
    targets: z.array(targetSchema).min(1),
  })
  .strict()
  .superRefine((config, context) => {
    const ids = config.targets.map((target) => target.id);
    if (
      new Set(ids).size !== ids.length ||
      !uniqueSelections(config.targets) ||
      !ids.includes(config.defaultTargetId)
    ) {
      context.addIssue({
        code: "custom",
        message: "Target IDs must be unique and include the configured default",
      });
    }
  });
export type Configuration = z.infer<typeof configurationSchema>;
export type Target = Configuration["targets"][number];
async function configuration(): Promise<Configuration> {
  const path = process.env.ASTRLINK_PASEO_CONFIG;
  if (!path || !isAbsolute(path))
    throw new Error("Configure a server-owned ASTRLINK_PASEO_CONFIG file");
  try {
    return configurationSchema.parse(JSON.parse(await readFile(path, "utf8")));
  } catch {
    throw new Error("Invalid server-owned runtime configuration");
  }
}

/** A trusted server-side JSONL transport, not a provider-native protocol adapter. */
export class JsonLinesRuntime {
  private child;
  private sequence = 0;
  private requests = new Map<
    number,
    { resolve(value: unknown): void; reject(error: Error): void }
  >();
  readonly exited: Promise<void>;
  private closed = false;
  constructor(
    target: Target,
    cwd: string,
    private readonly promptMs: number,
  ) {
    if (target.transport.kind !== "jsonl")
      throw new Error("Invalid fixture transport");
    this.child = spawn(target.transport.command, target.transport.args, {
      cwd,
      windowsHide: true,
      shell: false,
      stdio: ["pipe", "pipe", "pipe"],
      env: {
        PATH: process.env.PATH,
        SystemRoot: process.env.SystemRoot,
        TEMP: process.env.TEMP,
      },
    });
    this.child.stderr.resume();
    this.child.stdin.on("error", () =>
      this.stop(new Error("JSONL input closed")),
    );
    const lines = createInterface({ input: this.child.stdout });
    lines.on("line", (line) => {
      try {
        const message = JSON.parse(line);
        const pending = this.requests.get(message.id);
        if (!pending) return;
        this.requests.delete(message.id);
        if (message.error) pending.reject(new Error("Runtime request failed"));
        else pending.resolve(message.result);
      } catch {
        this.stop(new Error("Invalid runtime protocol response"));
      }
    });
    this.exited = new Promise((resolve) => {
      this.child.once("error", () => {
        this.fail(new Error("Runtime process failed"));
      });
      this.child.once("close", () => {
        lines.close();
        this.closed = true;
        this.fail(new Error("Runtime process closed"));
        resolve();
      });
    });
  }
  private fail(error: Error) {
    for (const request of this.requests.values()) request.reject(error);
    this.requests.clear();
  }
  private stop(error: Error) {
    if (this.closed) return;
    this.closed = true;
    this.fail(error);
    this.child.stdin.end();
    this.child.kill();
  }
  request(method: string, params: unknown): Promise<unknown> {
    if (this.closed)
      return Promise.reject(new Error("Runtime process is closed"));
    const id = ++this.sequence;
    const budget = method === "open" ? 60_000 : this.promptMs;
    const deadline = performance.now() + budget;
    let timer: ReturnType<typeof setTimeout>;
    const expired = () => {
      if (!this.requests.has(id)) return;
      const remaining = deadline - performance.now();
      if (remaining > 0) timer = setTimeout(expired, remaining);
      else this.stop(new Error("JSONL request deadline"));
    };
    return new Promise<unknown>((resolve, reject) => {
      this.requests.set(id, {
        resolve(value) {
          if (performance.now() >= deadline)
            reject(new Error("Late JSONL reply"));
          else if (
            method === "prompt" &&
            z
              .object({
                status: z.literal("canceled"),
                quiescent: z.literal(true),
                clientMessageId: z.literal(
                  (params as { clientMessageId: string }).clientMessageId,
                ),
                turnId: z.string().min(1),
              })
              .strict()
              .safeParse(value).success
          )
            reject(new ConfirmedCancel("Runtime quiescent"));
          else if (
            method === "prompt" &&
            z
              .object({
                status: z.literal("failed"),
                clientMessageId: z.string().min(1),
                turnId: z.string().min(1),
              })
              .strict()
              .safeParse(value).success &&
            (value as { clientMessageId: string }).clientMessageId ===
              (params as { clientMessageId: string }).clientMessageId
          )
            reject(new ConfirmedTurnFailure("Runtime confirmed turn failure"));
          else resolve(value);
        },
        reject,
      });
      timer = setTimeout(expired, budget);
      this.child.stdin.write(
        JSON.stringify({ id, method, params }) + "\n",
        (error) => {
          if (error) this.stop(new Error("Runtime write failed"));
        },
      );
    }).finally(() => clearTimeout(timer));
  }
  async close() {
    this.stop(new Error("Runtime shutdown requested"));
    await requireProcessClose(this.exited, 10_000, "JSONL");
  }
}

export function createCompositeProvider(
  bindings: AccountBindings & {
    jsonlPromptMs?: number;
    verifyRecovery?: VerifyRecovery;
    resolveLimits?: (targetId: string) => HandoffCapabilities | undefined;
  } = {},
): ProviderRegistration {
  const catalog = new TargetCatalog(bindings);
  return {
    id: "astrlink-composite",
    label: "AstrLink runtimes",
    command: [process.execPath],
    async status() {
      try {
        const configured = await catalog.discover(await configuration());
        if (
          configured.targets.some((t) => t.transport.kind === "harness") &&
          !bindings.harness
        )
          return { available: false, diagnostic: "Missing Harness binding" };
        return { available: true };
      } catch {
        return {
          available: false,
          diagnostic: "Configure valid server-owned runtime targets",
        };
      }
    },
    async connect(request): Promise<ProviderConnection> {
      if (!request.versions.includes(1))
        throw new Error("Provider protocol version 1 required");
      const options = await catalog.discover(await configuration());
      const negotiated = negotiateProviderCapabilities(
        request.capabilities,
        options.targets.some((t) => t.transport.kind === "codex")
          ? [...capabilities, "permission"]
          : capabilities,
      );
      const listeners = new Set<(event: ProviderEvent) => void>();
      const sessions = new Map<string, CompositeSession>();
      const children = new Set<JsonLinesRuntime>();
      const launchJsonl = (target: Target, cwd: string) => {
        if (closed) throw new Error("Composite connection closed");
        const timeout = z
          .number()
          .int()
          .positive()
          .max(300_000)
          .parse(bindings.jsonlPromptMs ?? 60_000);
        const child = new JsonLinesRuntime(target, cwd, timeout);
        children.add(child);
        void child.exited.then(() => children.delete(child));
        return child;
      };
      const fences = new Map<string, { generation: number; failed: boolean }>();
      let closed = false,
        pending = Promise.resolve();
      const emit = (event: ProviderEvent) => {
        ProviderEventSchema.parse(event);
        if (!closed) for (const listener of listeners) listener(event);
      };
      const session = (id: string) => {
        const found = sessions.get(id);
        if (!found) throw new Error("Unknown composite session");
        return found;
      };
      async function dispatch(
        input: ReturnType<typeof ProviderInputSchema.parse>,
        fence?: { generation: number; failed: boolean },
      ) {
        switch (input.type) {
          case "catalog":
            emit({
              type: "catalog",
              requestId: input.requestId,
              catalog: {
                models: [
                  ...new Set(options.targets.map((target) => target.model)),
                ].map((id) => ({ id, label: id })),
                modes: [],
              },
            });
            return;
          case "session.open": {
            if (sessions.has(input.sessionId))
              throw new Error("Duplicate outer session");
            const opened = new CompositeSession(
              input.sessionId,
              input.config,
              options,
              emit,
              launchJsonl,
              catalog,
              bindings.verifyRecovery,
              bindings.resolveLimits,
              negotiated.includes("permission"),
            );
            try {
              await opened.open(
                input.persistence,
                input.history,
                input.requestId,
              );
            } catch (error) {
              await opened.close();
              throw error;
            }
            sessions.set(input.sessionId, opened);
            break;
          }
          case "session.configure":
            await session(input.sessionId).configure(
              input.changes,
              input.requestId,
              fence?.generation,
            );
            break;
          case "session.prompt":
            await session(input.sessionId).prompt(
              input.prompt,
              !!fence?.failed,
            );
            return;
          case "session.close":
            await session(input.sessionId).close();
            sessions.delete(input.sessionId);
            emit({ type: "session.closed", sessionId: input.sessionId });
            break;
          case "session.interrupt":
            throw new Error("Interrupt requires an active turn");
          default:
            throw new Error("Unsupported composite operation");
        }
        if ("requestId" in input)
          emit({ type: "request.completed", requestId: input.requestId });
      }
      return {
        version: 1,
        capabilities: negotiated,
        async send(raw) {
          if (closed) throw new Error("Composite connection closed");
          const input = ProviderInputSchema.parse(raw);
          if (
            input.type === "session.prompt" &&
            input.prompt.input.type === "message" &&
            input.prompt.input.content.some((p) => p.type !== "text")
          ) {
            emit({
              type: "session.prompt_result",
              sessionId: input.sessionId,
              clientMessageId: input.prompt.clientMessageId,
              result: {
                type: "failed",
                error: {
                  code: "context_required",
                  message: "Unsupported attachment",
                },
              },
            });
            return;
          }
          requireProviderCapabilities(negotiated, input);
          // A native turn waits for the decision. Never enqueue its answer
          // behind that same turn, and never reuse a stale permission ID.
          if (input.type === "session.permission") {
            if (
              !sessions
                .get(input.sessionId)
                ?.answer(input.permissionId, input.response)
            )
              throw new Error("No matching active permission");
            return;
          }
          if (input.type === "session.interrupt") {
            const active = sessions.get(input.sessionId);
            if (active?.interrupt()) {
              void active.interrupted().then((canceled) =>
                emit(
                  canceled
                    ? {
                        type: "request.completed",
                        requestId: input.requestId,
                      }
                    : {
                        type: "request.failed",
                        requestId: input.requestId,
                        error: {
                          code: "INTERRUPT_UNCONFIRMED",
                          message: "No confirmed cancellation",
                        },
                      },
                ),
              );
              return;
            }
          }
          // Capture the generation and preceding switch at ingress. This is
          // also a failure barrier for prompts already queued behind a switch.
          const current =
            "sessionId" in input ? sessions.get(input.sessionId) : undefined;
          const gate =
            input.type === "session.configure" && current
              ? { generation: current.version, failed: false }
              : undefined;
          if (input.type === "session.configure" && gate) {
            fences.set(input.sessionId, gate);
            current?.announce(input.changes);
          }
          const fence =
            input.type === "session.prompt"
              ? fences.get(input.sessionId)
              : gate;
          pending = pending
            .then(() => {
              if (!closed) return dispatch(input, fence);
            })
            .catch((error) => {
              if (gate) gate.failed = true;
              if ("requestId" in input)
                emit({
                  type: "request.failed",
                  requestId: input.requestId,
                  error: {
                    code:
                      error instanceof ContextRequired
                        ? "context_required"
                        : "COMPOSITE_REQUEST_FAILED",
                    message: "Composite request rejected",
                  },
                });
            })
            .finally(() => {
              if (
                input.type === "session.configure" &&
                gate &&
                fences.get(input.sessionId) === gate
              )
                fences.delete(input.sessionId);
            });
        },
        onEvent(listener) {
          listeners.add(listener);
          return () => {
            listeners.delete(listener);
          };
        },
        async close() {
          closed = true;
          for (const opened of sessions.values()) opened.abortCodex();
          // An opening adapter is not yet in the session. Reject its requests
          // and confirm process closure before waiting for serialized dispatch.
          await Promise.all([
            pending,
            ...Array.from(children, (child) => child.close()),
          ]);
          for (const opened of sessions.values()) await opened.close();
          sessions.clear();
          listeners.clear();
        },
      };
    },
  };
}
