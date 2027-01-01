import { createHash } from "node:crypto";
import { request } from "node:http";
import { z } from "zod";
import { displayId } from "./contracts.js";

export type GatewaySelection = {
  serviceId: string;
  model: string;
  provider?: string;
  expectedIdentity?: string;
  // The non-secret AccessTokenID, never an access token or a package ID.
  gatewayTokenRef: string;
};
export type GatewayService = {
  serviceId: string;
  models: string[];
  kind: string;
  label: string;
  provider?: string;
};
export type GatewayConnection = {
  baseUrl: string;
  headers: Record<string, string>;
};
export type AstrLinkConnectionOptions = {
  controlUrl: string;
  gatewayUrl: string;
  daemonHostId: string;
  controlHostId: string;
  controlTokenRef: string;
  // Trusted host binding indexed by ID. The control API never exports secrets.
  credential(ref: string): Promise<string>;
  timeoutMs?: number;
  cacheMs?: number;
};

const resourceId = z.string().regex(/^[a-z][a-z0-9_-]{2,95}$/);
const publicId = displayId.refine((id) => !/^astr_/i.test(id));
const serviceSchema = z.object({
  id: resourceId.pipe(publicId),
  enabled: z.literal(true),
  kind: resourceId.pipe(publicId),
  models: z.array(z.string()).max(2000),
  subscription: z
    .object({
      provider: publicId,
      status: z.literal("connected"),
      provider_account_id: z.string().min(1).max(4096).optional(),
      // A suspended account never resumes by time. Only a completed cooling
      // period may pass through a risk-bearing subscription record.
      risk: z
        .object({
          state: z.literal("cooling"),
          paused_until: z.iso.datetime({ offset: true }),
        })
        .nullish(),
    })
    .nullish(),
});
const subscriptions = new Map([
  ["codex_subscription", "openai_codex"],
  ["claude_subscription", "claude_code"],
  ["grok_subscription", "xai_grok"],
  ["antigravity_subscription", "antigravity"],
  ["copilot_subscription", "github_copilot"],
  ["droid_subscription", "factory_droid"],
]);
// Mirror contract.ServiceKind.Valid. A package, or a kind introduced by a
// newer Core without a known identity contract, is not a service selection.
const httpKinds = new Set([
  "opencode_go",
  "opencode_zen",
  "kimi_coding",
  "glm_coding",
  "minimax_coding",
  "newapi",
  "magpie",
  "openai",
  "anthropic",
  "gemini",
  "vertex",
  "openai_compatible",
  "deepseek",
  "qwen",
  "moonshot",
  "glm",
  "minimax",
  "doubao",
  "xai",
  "custom",
  "plugin",
]);
const pageSchema = z.object({
  items: z.array(z.unknown()),
  next_cursor: z.string().min(1).max(512).nullish(),
});
const tokenSchema = z.object({
  id: resourceId,
  service_scope: z.string(),
  service_ids: z.array(resourceId).max(200).nullish(),
  hint: z.string().optional(),
});
const selectionSchema = z
  .object({
    serviceId: resourceId.pipe(publicId),
    gatewayTokenRef: resourceId.pipe(publicId),
    model: publicId,
    provider: publicId.optional(),
    expectedIdentity: z
      .string()
      .regex(/^[a-f0-9]{64}$/)
      .optional(),
  })
  .strict();

function denied(): never {
  throw new Error("AstrLink connection unavailable");
}

// Do not copy upstream labels, account hints, credential references, HTTP
// configuration or provider error objects into catalog entries.
function publicService(
  raw: unknown,
  authority: string,
  identities: WeakMap<GatewayService, string>,
): GatewayService | undefined {
  const result = serviceSchema.safeParse(raw);
  if (!result.success) return;
  const { id, kind, subscription, models } = result.data;
  if (
    subscription?.risk &&
    !(Date.parse(subscription.risk.paused_until) <= Date.now())
  )
    return;
  const provider = subscription?.provider;
  if (!subscriptions.has(kind) && !httpKinds.has(kind)) return;
  if (subscriptions.get(kind) !== provider) return;
  const safe = [
    ...new Set(models.filter((m) => publicId.safeParse(m).success)),
  ];
  if (!safe.length) return;
  const service = {
    serviceId: id,
    kind,
    label: "Gateway",
    models: safe,
    ...(provider && { provider }),
  };
  const subject = subscription?.provider_account_id;
  if (subject?.trim()) {
    const digest = createHash("sha256")
      .update(JSON.stringify([authority, id, provider, subject]))
      .digest("hex");
    identities.set(service, digest);
  }
  return service;
}

function loopback(value: string, path: string) {
  // Accept only the literal local listener addresses emitted by Core. Avoid
  // URL parser aliases (userinfo, numeric IPv4, path traversal) and DNS.
  const match =
    /^http:\/\/(127\.0\.0\.1|localhost|\[::1\]):([1-9]\d{0,4})(\/[^?#]*)?$/.exec(
      value,
    );
  if (
    !match ||
    Number(match[2]) > 65535 ||
    !["", "/", path, path + "/"].includes(match[3] ?? "")
  )
    denied();
  const host = match[1] === "localhost" ? "127.0.0.1" : match[1];
  return new URL("http://" + host + ":" + match[2]).origin;
}

// node:http with a private socket does not delegate loopback authorization
// to an ambient proxy agent, follow redirects or attach browser cookies.
function readControl(
  url: string,
  bearer: string,
  signal: AbortSignal,
): Promise<unknown> {
  return new Promise((resolve, reject) => {
    const req = request(
      url,
      {
        method: "GET",
        signal,
        agent: false,
        headers: {
          Authorization: "Bearer " + bearer,
          Accept: "application/json",
        },
      },
      (response) => {
        const chunks: Buffer[] = [];
        let size = 0;
        response.on("error", reject);
        if (response.statusCode !== 200) {
          response.destroy();
          reject(new Error("Control request rejected"));
          return;
        }
        response.on("data", (chunk: Buffer) => {
          size += chunk.length;
          if (size > 8 * 1024 * 1024)
            response.destroy(new Error("Control response too large"));
          else chunks.push(chunk);
        });
        response.on("end", () => {
          try {
            resolve(JSON.parse(Buffer.concat(chunks).toString("utf8")));
          } catch {
            reject(new Error("Invalid control response"));
          }
        });
      },
    );
    req.on("error", reject);
    req.end();
  });
}

export class AstrLinkConnectionResolver {
  readonly authorityId: string;
  readonly #identities = new WeakMap<GatewayService, string>();
  readonly #control: string;
  readonly #gateway: string;
  readonly #options: Readonly<AstrLinkConnectionOptions>;
  #cache?: { expires: number; services: GatewayService[] };

  constructor(options: AstrLinkConnectionOptions) {
    const { daemonHostId, controlHostId, controlTokenRef } = options;
    if (
      !daemonHostId?.trim() ||
      daemonHostId !== controlHostId ||
      !controlTokenRef?.trim()
    )
      denied();
    this.#control = loopback(options.controlUrl, "/control/v1");
    this.#gateway = loopback(options.gatewayUrl, "/v1");
    this.authorityId = createHash("sha256")
      .update(
        JSON.stringify([
          daemonHostId,
          controlHostId,
          this.#control,
          this.#gateway,
        ]),
      )
      .digest("hex");
    this.#options = Object.freeze({ ...options });
  }

  async #credential(ref: string, signal: AbortSignal) {
    signal.throwIfAborted();
    let abort: (() => void) | undefined;
    try {
      const value = await Promise.race([
        this.#options.credential(ref),
        new Promise<never>((_, reject) => {
          abort = () => reject(new Error("Credential unavailable"));
          signal.addEventListener("abort", abort, { once: true });
        }),
      ]);
      if (typeof value !== "string" || !/^[\x21-\x7e]{1,8192}$/.test(value))
        denied();
      return value;
    } finally {
      if (abort) signal.removeEventListener("abort", abort);
    }
  }

  #deadline(signal?: AbortSignal) {
    const deadline = AbortSignal.timeout(this.#options.timeoutMs ?? 5000);
    return signal ? AbortSignal.any([deadline, signal]) : deadline;
  }

  // Server-side binding only. The raw subject and its digest must never be
  // enumerable catalog fields. Older accounts may have no authoritative ID.
  identityFor(service: GatewayService): string | undefined {
    return this.#identities.get(service);
  }

  #copy(services: GatewayService[]): GatewayService[] {
    return services.map((service) => {
      const clone = { ...service, models: [...service.models] };
      const identity = this.identityFor(service);
      if (identity) this.#identities.set(clone, identity);
      return clone;
    });
  }

  async discover(signal?: AbortSignal): Promise<GatewayService[]> {
    try {
      const budget = this.#deadline(signal);
      budget.throwIfAborted();
      if (this.#cache && performance.now() < this.#cache.expires)
        return this.#copy(this.#cache.services);
      const bearer = await this.#credential(
        this.#options.controlTokenRef,
        budget,
      );
      const services = new Map<string, GatewayService>();
      const cursors = new Set<string>();
      let cursor: string | undefined;
      do {
        const query = cursor ? "?cursor=" + encodeURIComponent(cursor) : "";
        const page = pageSchema.parse(
          await readControl(
            this.#control + "/control/v1/services" + query,
            bearer,
            budget,
          ),
        );
        for (const row of page.items) {
          const service = publicService(
            row,
            this.authorityId,
            this.#identities,
          );
          if (!service) continue;
          if (services.has(service.serviceId)) denied();
          services.set(service.serviceId, service);
        }
        cursor = page.next_cursor ?? undefined;
        if (cursor) {
          if (cursors.has(cursor) || cursors.size >= 127) denied();
          cursors.add(cursor);
        }
      } while (cursor);
      budget.throwIfAborted();
      const results = Array.from(services.values());
      this.#cache = {
        expires: performance.now() + (this.#options.cacheMs ?? 5000),
        services: results,
      };
      return this.#copy(results);
    } catch {
      return denied();
    }
  }

  // Discovery is advisory. Every activation and dispatch rechecks both the
  // service itself and the chosen token's selected-service scope.
  async #readService(raw: GatewaySelection, signal: AbortSignal) {
    const input = selectionSchema.parse(raw);
    const { serviceId, model, gatewayTokenRef } = input;
    if (gatewayTokenRef === this.#options.controlTokenRef) denied();
    const control = await this.#credential(
      this.#options.controlTokenRef,
      signal,
    );
    const service = publicService(
      await readControl(
        this.#control + "/control/v1/services/" + serviceId,
        control,
        signal,
      ),
      this.authorityId,
      this.#identities,
    );
    if (
      !service ||
      service.serviceId !== serviceId ||
      !service.models.includes(model)
    )
      denied();
    if (
      input.provider !== undefined &&
      input.provider !== (service.provider ?? service.kind)
    )
      denied();
    if (
      input.expectedIdentity !== undefined &&
      this.identityFor(service) !== input.expectedIdentity
    )
      denied();
    return { service, control, input };
  }

  // This check only authorizes showing already committed local history.
  // It never grants a connection or reads the revoked gateway credential.
  async verifyHistoricalIdentity(raw: GatewaySelection, signal?: AbortSignal) {
    if (!raw.expectedIdentity) denied();
    try {
      await this.#readService(raw, this.#deadline(signal));
    } catch {
      denied();
    }
  }

  async #validate(raw: GatewaySelection, signal: AbortSignal) {
    const { service, control, input } = await this.#readService(raw, signal);
    const { gatewayTokenRef, serviceId } = input;
    const page = pageSchema.parse(
      await readControl(
        this.#control + "/control/v1/access-tokens",
        control,
        signal,
      ),
    );
    if (page.next_cursor) denied();
    const matches = page.items
      .map((t) => tokenSchema.parse(t))
      .filter((t) => t.id === gatewayTokenRef);
    const token = matches[0];
    if (
      !token ||
      matches.length !== 1 ||
      token.service_scope !== "selected" ||
      !token.service_ids?.includes(serviceId) ||
      new Set(token.service_ids).size !== token.service_ids.length
    )
      denied();
    signal.throwIfAborted();
    return { service, token, control };
  }

  async resolve(
    selection: GatewaySelection,
    signal?: AbortSignal,
  ): Promise<GatewayService> {
    try {
      return (await this.#validate(selection, this.#deadline(signal))).service;
    } catch {
      return denied();
    }
  }

  async withConnection<T>(
    selection: GatewaySelection,
    fn: (connection: GatewayConnection) => T | Promise<T>,
    signal?: AbortSignal,
  ): Promise<T> {
    try {
      const budget = this.#deadline(signal);
      const { service, token, control } = await this.#validate(
        selection,
        budget,
      );
      const value = await this.#credential(token.id, budget);
      if (
        value === control ||
        (token.hint !== undefined && token.hint !== "astr_…" + value.slice(-6))
      )
        denied();
      budget.throwIfAborted();
      const headers: Record<string, string> = {
        Authorization: "Bearer " + value,
        "X-AstrLink-Service": service.serviceId,
      };
      try {
        return await fn({ baseUrl: this.#gateway + "/v1", headers });
      } finally {
        delete headers.Authorization;
      }
    } catch {
      return denied();
    }
  }
}
