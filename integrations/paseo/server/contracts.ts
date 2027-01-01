import type { HandoffContext } from "./handoff.js";
import type {
  ProviderConfigChanges,
  ProviderEvent,
  ProviderSessionConfig,
  ProviderTimelineItem,
} from "@getpaseo/plugin/server/provider";
import { z } from "zod";
import { isAbsolute } from "node:path";

// These are labels and local IDs. Credentials and launch parameters belong to server configuration.
function safeDisplay(value: string) {
  return !/(?:^|[\s:=])(?:bearer\s|sk-|gh[pousr]_|github_pat_|eyJ[\w-]+\.[\w-]+\.|AKIA[A-Z0-9]{16}|(?:api[_ -]?key|token|password|secret)\s*[:=])|[\p{Cc}\p{Cf}@\\/]/iu.test(
    value,
  );
}
export const identifier = z
  .string()
  .regex(/^[a-zA-Z0-9][a-zA-Z0-9._-]{0,127}$/);
export const displayId = identifier.refine(safeDisplay);
export const displayLabel = z
  .string()
  .trim()
  .min(1)
  .max(120)
  .refine(safeDisplay);
export const fields = ["runtime", "provider", "account", "model"] as const;
export type TargetSelection = Readonly<Record<(typeof fields)[number], string>>;
export type PortableEvent = Extract<ProviderEvent, { type: "timeline.item" }>;
export const manifestSchema = z
  .object({
    version: z.literal(1),
    sessionId: identifier,
    agentId: identifier,
    cwd: z.string().refine(isAbsolute),
    generation: z.number().int().nonnegative(),
    targetId: identifier,
    count: z.number().int().nonnegative(),
  })
  .strict();
export type RestoreManifest = z.infer<typeof manifestSchema>;

export function selectionOf(target: TargetSelection): TargetSelection {
  const { runtime, provider, account, model } = target;
  return { runtime, provider, account, model };
}
export function uniqueSelections(targets: readonly TargetSelection[]) {
  return (
    new Set(targets.map((t) => JSON.stringify(selectionOf(t)))).size ===
    targets.length
  );
}
export function validateOpen(config: ProviderSessionConfig) {
  if (
    config.mode != null ||
    config.thinkingOption != null ||
    Object.keys(config.providerOptions ?? {}).length ||
    Object.keys(config.mcpServers).length ||
    config.toolPolicy?.preapproved.length
  )
    throw new Error("Unsupported native runtime options");
}
export function resolveSelection<T extends TargetSelection>(
  catalog: readonly T[],
  effective: T,
  requested: TargetSelection | undefined,
  changes: ProviderConfigChanges,
) {
  const settings = changes.settings ?? {};
  if (
    changes.mode != null ||
    changes.thinkingOption != null ||
    Object.keys(settings).some((k) => !fields.some((f) => f === k)) ||
    (changes.model != null &&
      "model" in settings &&
      settings.model !== changes.model)
  )
    throw new Error("Unsupported target settings");
  const next = {
    ...selectionOf(effective),
    ...requested,
    ...settings,
    ...(changes.model !== undefined
      ? { model: changes.model ?? effective.model }
      : {}),
  };
  for (const field of fields) {
    if (
      !displayId.safeParse(next[field]).success ||
      !catalog.some((t) => t[field] === next[field])
    )
      throw new Error("Target selection is not advertised");
  }
  const match = catalog.find((t) => fields.every((f) => t[f] === next[f]));
  if (
    !match &&
    fields.every(
      (f) =>
        Object.hasOwn(settings, f) || (f === "model" && changes.model != null),
    )
  )
    throw new Error("Target combination is not advertised");
  return { requested: next, effective: match };
}

export type NativeSegment = Readonly<{
  durableId: string;
  transportId: string;
  generation: number;
  targetId: string;
}>;
export type RuntimeCapabilities = Readonly<{
  interrupt: boolean;
  pendingTools: boolean;
  nativeRestore: boolean;
}>;
const completedReply = z
  .object({
    text: z.string(),
    tools: z
      .array(z.object({ name: identifier, output: z.string() }).strict())
      .default([]),
  })
  .strict();
export type TerminalReply = z.infer<typeof completedReply>;
export interface RuntimeAdapter {
  readonly segment: NativeSegment;
  capabilities(): RuntimeCapabilities;
  seedHistory(items: readonly ProviderTimelineItem[]): void;
  open(target: TargetSelection): Promise<void>;
  restore(target: TargetSelection): Promise<void>;
  prompt(text: string, clientMessageId: string): Promise<TerminalReply>;
  interrupt(): Promise<void>;
  pendingTools(): "unknown" | "pending" | "none";
  dispose(): Promise<void>;
}
type Transport = {
  request(method: string, params: unknown): Promise<unknown>;
  close(): Promise<void>;
};

// JSONL adapters can explicitly advertise interrupt. Neither transport can
// resume a native session or enumerate running tools.
export class RequestAdapter implements RuntimeAdapter {
  readonly segment: NativeSegment;
  private history: readonly ProviderTimelineItem[] = [];
  private state: "new" | "opening" | "ready" | "busy" | "closed" = "new";
  private closing?: Promise<void>;
  private canInterrupt = false;
  private recovered?: string;
  get recoveryTurn() {
    return this.recovered;
  }
  private currentId?: string;
  constructor(
    private readonly transport: Transport,
    segment: NativeSegment,
    private readonly handoff?: HandoffContext,
    private readonly recovery?: { clientMessageId: string; text: string },
  ) {
    this.segment = Object.freeze({ ...segment });
  }
  capabilities() {
    return {
      interrupt: this.canInterrupt,
      pendingTools: false,
      nativeRestore: false,
    };
  }
  seedHistory(items: readonly ProviderTimelineItem[]) {
    if (this.state !== "new") throw new Error("Segment already opened");
    this.history = structuredClone(items);
  }
  async open(target: TargetSelection) {
    if (this.state !== "new") throw new Error("Segment already opened");
    this.state = "opening";
    const result = await this.transport.request("open", {
      sessionId: this.segment.transportId + "." + this.segment.generation,
      target: selectionOf(target),
      history: this.handoff ? [] : this.history,
      ...(this.handoff && { handoff: this.handoff }),
      ...(this.recovery && { recovery: this.recovery }),
    });
    this.history = [];
    if (
      this.closing ||
      !z.object({ ready: z.literal(true) }).safeParse(result).success
    )
      throw new Error("Runtime not ready");
    if (this.recovery)
      this.recovered = z
        .object({
          ready: z.literal(true),
          reconciled: z
            .object({
              clientMessageId: z.literal(this.recovery.clientMessageId),
              turnId: identifier,
            })
            .strict(),
        })
        .strict()
        .parse(result).reconciled.turnId;
    this.canInterrupt = z
      .object({ interrupt: z.literal(true) })
      .safeParse(result).success;
    this.state = "ready";
  }
  // Restore conversation history in a fresh segment. Never claim native resume.
  restore(target: TargetSelection) {
    return this.open(target);
  }
  async prompt(text: string, clientMessageId: string) {
    if (this.state !== "ready") throw new Error("Segment is not ready");
    this.state = "busy";
    this.currentId = clientMessageId;
    try {
      const reply = await this.transport.request("prompt", {
        text,
        clientMessageId,
      });
      if (this.closing) throw new Error("Late runtime reply");
      return completedReply.parse(reply);
    } finally {
      this.currentId = undefined;
      if (!this.closing) this.state = "ready";
    }
  }
  async interrupt(): Promise<void> {
    if (!this.canInterrupt || !this.currentId)
      throw new Error("Interrupt unsupported");
    const id = this.currentId;
    z.object({ clientMessageId: z.literal(id), accepted: z.literal(true) })
      .strict()
      .parse(
        await this.transport.request("interrupt", { clientMessageId: id }),
      );
  }
  pendingTools() {
    return "unknown" as const;
  }
  dispose() {
    this.state = "closed";
    return (this.closing ??= this.transport.close());
  }
}
