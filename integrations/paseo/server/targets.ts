import { createHash } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { isAbsolute, join } from "node:path";
import { CodexRuntimeAdapter, type CodexProfile } from "./adapters/codex.js";
import { isDeepStrictEqual } from "node:util";
import type {
  AstrLinkConnectionResolver,
  GatewayConnection,
  GatewaySelection,
} from "./astrlink-client.js";
import type { Configuration, Target } from "./provider.js";
import type { TargetSelection } from "./contracts.js";
import type { HarnessResolver } from "./harness-provider.js";

export type NativeProfile = Readonly<{
  runtime: string;
  provider: string;
  models: readonly string[];
  command: string;
  args: readonly string[];
}>;
export type AccountBindings = {
  astrlink?: AstrLinkConnectionResolver;
  codex?: CodexProfile;
  // Must return the original operation journal without provisioning a client.
  historyStore?: (
    scope: Parameters<HarnessResolver>[0],
  ) => Promise<Awaited<ReturnType<HarnessResolver>>["store"]>;
  nativeProfiles?: ReadonlyMap<string, NativeProfile>;
  harness?: (
    scope: Parameters<HarnessResolver>[0],
    connection?: GatewayConnection,
  ) => ReturnType<HarnessResolver>;
};

function unavailable(): never {
  throw new Error("Account or model unavailable");
}

function selection(target: Target): GatewaySelection {
  if (
    !target.gateway ||
    (target.transport.kind !== "harness" &&
      target.transport.kind !== "codex") ||
    target.account !== target.gateway.serviceId ||
    target.nativeProfileRef
  )
    unavailable();
  return { ...target.gateway, model: target.model, provider: target.provider };
}

export class TargetCatalog {
  // Bind each configuration snapshot separately. A later catalog refresh
  // must not silently change the identity used by an open conversation.
  private readonly inactive = new WeakMap<Configuration, Map<string, Target>>();
  private readonly subjects = new WeakMap<Target, string>();
  constructor(private readonly bindings: AccountBindings) {}

  private pin(target: Target) {
    return {
      ...selection(target),
      expectedIdentity: this.subjects.get(target),
    };
  }

  private native(target: Target) {
    if (!target.nativeProfileRef) return;
    const profile = this.bindings.nativeProfiles?.get(target.nativeProfileRef);
    if (
      !profile ||
      target.account !== target.nativeProfileRef ||
      target.gateway ||
      target.transport.kind !== "jsonl" ||
      target.runtime !== profile.runtime ||
      target.provider !== profile.provider ||
      !profile.models.includes(target.model) ||
      target.transport.command !== profile.command ||
      !isDeepStrictEqual(target.transport.args, profile.args)
    )
      unavailable();
  }

  // Configured tuples are an allowlist, not evidence that a service exists.
  async discover(
    config: Configuration,
    signal?: AbortSignal,
  ): Promise<Configuration> {
    const { astrlink, harness } = this.bindings;
    const targets: Target[] = [];
    const archived = new Map<string, Target>();
    if (
      config.targets.some((t) => t.gateway && t.transport.kind === "harness") &&
      !harness
    )
      unavailable();
    const gateway = config.targets.some((t) => t.gateway);
    if (gateway && !astrlink) unavailable();
    const services = gateway ? await astrlink!.discover(signal) : [];
    for (const target of config.targets) {
      signal?.throwIfAborted();
      if (
        target.transport.kind === "codex" &&
        (!target.gateway ||
          target.nativeProfileRef ||
          target.runtime !== "codex" ||
          target.provider !== "openai_codex" ||
          !this.bindings.codex)
      )
        continue;
      if (target.gateway) {
        const pin = selection(target);
        const service = services.find((s) => s.serviceId === pin.serviceId);
        if (
          !service ||
          (service.provider ?? service.kind) !== pin.provider ||
          !service.models.includes(target.model)
        )
          continue;
        try {
          if (service.provider) {
            const identity = astrlink!.identityFor(service);
            if (!identity) unavailable();
            this.subjects.set(target, identity);
          }
          await this.validate(target, signal);
        } catch {
          signal?.throwIfAborted();
          if (
            target.transport.kind !== "codex" &&
            this.subjects.has(target) &&
            this.bindings.historyStore
          )
            archived.set(target.id, target);
          continue;
        }
      } else {
        try {
          this.native(target);
        } catch {
          continue;
        }
      }
      targets.push(target);
    }
    // Revoking a default must not strand a conversation explicitly on B.
    // The session constructor never substitutes the first surviving account.
    if (!targets.length && !archived.size) unavailable();
    const result = { ...config, targets };
    this.inactive.set(result, archived);
    return result;
  }

  archivedTarget(config: Configuration, id: string) {
    return this.inactive.get(config)?.get(id);
  }

  async readHistory(target: Target, scope: Parameters<HarnessResolver>[0]) {
    const { astrlink, historyStore } = this.bindings;
    if (
      !astrlink ||
      !historyStore ||
      !target.gateway ||
      target.id !== scope.targetId
    )
      unavailable();
    await astrlink.verifyHistoricalIdentity(this.pin(target));
    return historyStore(scope);
  }

  async validate(target: Target, signal?: AbortSignal) {
    if (!target.gateway) return this.native(target);
    const service = await this.bindings.astrlink?.resolve(
      this.pin(target),
      signal,
    );
    if (
      !service ||
      service.serviceId !== target.account ||
      (service.provider ?? service.kind) !== target.provider ||
      !service.models.includes(target.model)
    )
      unavailable();
    if (target.transport.kind === "codex") {
      const home = await mkdtemp(join(tmpdir(), "paseo-codex-discover-"));
      try {
        await this.useCodex(
          target,
          async (profile, connection) => {
            const adapter = new CodexRuntimeAdapter({
              profile,
              connection,
              cwd: home,
              home,
              target,
            });
            try {
              await adapter.initialize();
            } finally {
              await adapter.dispose();
            }
          },
          signal,
        );
      } finally {
        await rm(home, { recursive: true, force: true, maxRetries: 3 });
      }
    }
  }

  async useCodex<T>(
    target: Target,
    work: (profile: CodexProfile, connection: GatewayConnection) => Promise<T>,
    signal?: AbortSignal,
  ): Promise<T> {
    const { astrlink, codex } = this.bindings;
    if (
      !astrlink ||
      !codex ||
      !isAbsolute(codex.command) ||
      target.transport.kind !== "codex" ||
      !this.subjects.has(target)
    )
      unavailable();
    return astrlink.withConnection(
      this.pin(target),
      (connection) => work(codex, connection),
      signal,
    );
  }

  // Keep credentials inside the server callback for the lifetime of this
  // operation. Neither a cached menu nor a previous turn grants authority.
  async useHarness<T>(
    target: Target,
    scope: Parameters<HarnessResolver>[0],
    work: (binding: Awaited<ReturnType<HarnessResolver>>) => Promise<T>,
  ): Promise<T> {
    const { astrlink, harness } = this.bindings;
    if (
      !harness ||
      target.id !== scope.targetId ||
      target.transport.kind !== "harness"
    )
      unavailable();
    const invoke = async (connection?: GatewayConnection) => {
      const binding = await harness(scope, connection);
      binding.client.assertBinding(binding.store, scope);
      return work(binding);
    };
    if (!target.gateway) return invoke();
    if (!astrlink) unavailable();
    return astrlink.withConnection(this.pin(target), invoke);
  }

  serviceBinding(target: Target) {
    if (!target.gateway) return;
    const principal = this.subjects.get(target);
    if (!principal) return;
    // Multiple models and target IDs on one service share the same owner.
    const slot = createHash("sha256")
      .update(
        JSON.stringify([
          this.bindings.astrlink!.authorityId,
          target.gateway.serviceId,
        ]),
      )
      .digest("hex");
    return { slot, principal };
  }
  async preflight(target: Target) {
    if (!target.gateway) return this.native(target);
    if (!this.bindings.astrlink) unavailable();
    await this.bindings.astrlink.withConnection(
      this.pin(target),
      () => undefined,
    );
  }
  // Preserve the v2 digest of legacy targets. A rotating bearer is never
  // identity, whereas moving a service to a different Core is a rebind.
  digest(target: Target) {
    const identity: unknown[] = [
      target.runtime,
      target.provider,
      target.account,
      target.model,
      target.transport.kind,
    ];
    if (target.gateway)
      identity.push(
        "gateway",
        target.gateway.serviceId,
        this.bindings.astrlink!.authorityId,
        this.subjects.get(target),
      );
    if (target.transport.kind === "codex") {
      identity.push(
        "0.180.0",
        this.bindings.codex?.command,
        this.bindings.codex?.rules,
      );
    }
    if (target.nativeProfileRef && target.transport.kind === "jsonl")
      identity.push(
        "native",
        target.nativeProfileRef,
        target.transport.command,
        target.transport.args,
      );
    return createHash("sha256").update(JSON.stringify(identity)).digest("hex");
  }
}

export function pathLabel(target: Target) {
  if (target.gateway)
    return "Via AstrLink (path=gateway, " + target.account + ")";
  if (target.nativeProfileRef)
    return "Login nativo (path=native, " + target.account + ")";
  return target.account;
}

export function modelsFor(
  targets: readonly Target[],
  selection: TargetSelection,
) {
  return [
    ...new Set(
      targets
        .filter(
          (t) =>
            t.runtime === selection.runtime &&
            t.provider === selection.provider &&
            t.account === selection.account,
        )
        .map((t) => t.model),
    ),
  ];
}

export function accountOption(
  targets: readonly Target[],
  visible: TargetSelection,
  account: string,
) {
  const matching = targets.filter(
    (t) =>
      t.account === account &&
      t.runtime === visible.runtime &&
      t.provider === visible.provider,
  );
  const exact = matching.find((t) => t.model === visible.model);
  if (exact) return pathLabel(exact);
  const labels = new Set(
    (matching.length
      ? matching
      : targets.filter((t) => t.account === account)
    ).map(pathLabel),
  );
  return labels.size === 1 ? [...labels][0]! : account;
}
