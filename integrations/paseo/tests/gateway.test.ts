import { expect, test } from "bun:test";
import { createHash } from "node:crypto";
import { AstrLinkConnectionResolver } from "../server/astrlink-client.js";
import {
  startWave3Core,
  type Side,
  type Wave3Core,
} from "./support/wave3-core.js";

const requestID = "client-generated-id";
const hash = (body: string) => createHash("sha256").update(body).digest("hex");

function payload(core: Wave3Core, previous?: string) {
  return {
    model: core.accounts.A.model,
    input: [{ role: "user", content: core.prompt }],
    stream: false,
    metadata: { test: "local-metadata" },
    previous_response_id: previous,
  };
}

function probes(headers: Record<string, string>) {
  return {
    ...headers,
    "Content-Type": "application/json",
    "X-AstrLink-Test": "inbound-only",
    "X-Request-Id": requestID,
    "User-Agent": "synthetic-untrusted-client",
    originator: "untrusted",
    "X-Stainless-Lang": "probe",
    Via: "private",
    "ChatGPT-Account-ID": "untrusted-subject",
  };
}

function observeHTTP(core: Wave3Core, side: Side, previous?: string) {
  const resolver = new AstrLinkConnectionResolver(core.options);
  return resolver.withConnection(
    core.accounts[side],
    async ({ baseUrl, headers }) => {
      const res = await fetch(baseUrl + "/responses", {
        method: "POST",
        headers: probes(headers),
        body: JSON.stringify(payload(core, previous)),
        redirect: "error",
        signal: AbortSignal.timeout(12000),
      });
      const text = await res.text();
      core.assertNoLeak(text);
      if (!res.ok) return { status: res.status, id: "", reply: "" };
      const body = JSON.parse(text);
      return {
        status: res.status,
        id: String(body.id),
        reply: body.output?.[0]?.content?.[0]?.text,
      };
    },
  );
}

function observeWS(core: Wave3Core, side: Side) {
  const resolver = new AstrLinkConnectionResolver(core.options);
  return resolver.withConnection(
    core.accounts[side],
    async ({ baseUrl, headers }) =>
      new Promise<string>((resolve, reject) => {
        const socket = new WebSocket(
          baseUrl.replace(/^http:/, "ws:") + "/responses",
          { headers: probes(headers) },
        );
        const timeout = setTimeout(() => finish(undefined), 12000);
        function finish(reply: string | undefined) {
          clearTimeout(timeout);
          socket.onclose = null;
          socket.onerror = null;
          socket.onmessage = null;
          socket.close();
          if (reply) resolve(reply);
          else reject(new Error("No completed frame for the pinned account"));
        }
        socket.onopen = () =>
          socket.send(
            JSON.stringify({ type: "response.create", ...payload(core) }),
          );
        socket.onerror = () => finish(undefined);
        socket.onclose = () => finish(undefined);
        socket.onmessage = (event) => {
          try {
            core.assertNoLeak(String(event.data));
            const frame = JSON.parse(String(event.data));
            if (frame.type === "response.completed")
              finish(frame.response?.output?.[0]?.content?.[0]?.text);
            else if (frame.type === "error" || frame.type === "response.failed")
              finish(undefined);
          } catch {
            finish(undefined);
          }
        };
      }),
  );
}

test("actual Core isolates the selected services, credentials, continuations and upstream wire identities", async () => {
  const core = await startWave3Core();
  try {
    const { A, B } = core.accounts;
    const resolver = new AstrLinkConnectionResolver(core.options);
    const rawA = await core.service("A"),
      rawB = await core.service("B");
    expect(rawA.bindingVerified && rawB.bindingVerified).toBe(true);
    expect(rawA.label).toBe(rawB.label);
    expect(rawA.model).toBe(rawB.model);
    expect(rawA.serviceId).not.toBe(rawB.serviceId);
    const found = await resolver.discover();
    core.assertNoLeak(JSON.stringify(found));
    const selectedA = found.find((s) => s.serviceId === A.serviceId)!;
    const selectedB = found.find((s) => s.serviceId === B.serviceId)!;
    const bindingA = resolver.identityFor(selectedA);
    const bindingB = resolver.identityFor(selectedB);
    expect(!!bindingA && !!bindingB && bindingA !== bindingB).toBe(true);
    expect(
      [bindingA, bindingB].some(
        (b) => !!b && JSON.stringify(found).includes(b),
      ),
    ).toBe(false);
    await expect(
      resolver.resolve({ ...A, expectedIdentity: bindingB }),
    ).rejects.toThrow("unavailable");
    expect(
      (await resolver.resolve({ ...A, expectedIdentity: bindingA })).serviceId,
    ).toBe(A.serviceId);
    expect(found.map((x) => x.serviceId).sort()).toEqual([
      A.serviceId,
      B.serviceId,
    ]);
    for (const selection of [A, B]) {
      const read = await resolver.resolve({
        ...selection,
        provider: "openai_codex",
      });
      core.assertNoLeak(JSON.stringify(read));
      expect(read.serviceId).toBe(selection.serviceId);
      expect(read.provider).toBe("openai_codex");
      expect(read.models).toEqual([selection.model]);
    }
    await expect(
      resolver.resolve({ ...A, gatewayTokenRef: B.gatewayTokenRef }),
    ).rejects.toThrow("unavailable");
    await expect(resolver.resolve({ ...A, model: "unlisted" })).rejects.toThrow(
      "unavailable",
    );
    expect(await core.observations()).toHaveLength(0);
    const first = await observeHTTP(core, "A");
    expect(first.status).toBe(200);
    expect(first.reply).toBe("accepted A");
    expect(first.id).toMatch(/^resp_/);
    await core.expire("A");
    const next = await observeHTTP(core, "A", first.id);
    expect(next.status).toBe(200);
    expect(next.reply).toBe("accepted A");
    expect(next.id).not.toBe(first.id);
    expect((await core.service("A")).refreshed).toBe(true);
    expect((await core.service("B")).refreshed).toBe(false);
    expect((await observeHTTP(core, "B", first.id)).status).toBe(409);
    const b = await observeHTTP(core, "B");
    expect(b.reply).toBe("accepted B");
    expect(await observeWS(core, "A")).toBe("accepted A");
    const attempts = () => core.attempts().filter((a) => a.kind === "ws");
    expect(attempts().map((a) => a.side)).toEqual(["A"]);
    expect(await observeWS(core, "B")).toBe("accepted B");
    expect(attempts().map((a) => a.side)).toEqual(["A", "B"]);
    expect(
      attempts().every(
        (a) => a.authorized && a.identity && a.clean && a.overlay,
      ),
    ).toBe(true);
    const records = await core.requestRecords();
    core.assertNoLeak(JSON.stringify(records));
    const successes = records.filter((row) => row.status === "succeeded");
    expect(successes).toHaveLength(5);
    expect(new Set(successes.map((row) => row.id)).size).toBe(5);
    for (const side of ["A", "B"] as const) {
      const service = core.accounts[side];
      const selected = successes.filter(
        (r) => r.serviceId === service.serviceId,
      );
      expect(selected).toHaveLength(side === "A" ? 3 : 2);
      expect(
        selected.every(
          (r) =>
            r.localAccessTokenId === service.gatewayTokenRef &&
            r.selected === "client_pin",
        ),
      ).toBe(true);
    }
    const events = await core.observations();
    core.assertNoLeak(JSON.stringify(events));
    expect(
      events.map((e) => [
        e.side,
        e.kind,
        e.generation,
        e.previousResponseIdPresent,
      ]),
    ).toEqual([
      ["A", "http", 1, false],
      ["A", "refresh", 2, false],
      ["A", "http", 2, true],
      ["B", "http", 1, false],
      ["A", "ws", 2, false],
      ["B", "ws", 1, false],
    ]);
    for (const e of events) {
      expect(e.serviceId).toBe(core.accounts[e.side].serviceId);
      expect(e.accepted).toBe(true);
      expect(e.identity).toBe(true);
      expect(e.clean).toBe(true);
      if (e.kind === "refresh") continue;
      expect(e.bearerSide).toBe(e.side);
      expect(e.subjectSide).toBe(e.side);
      expect(e.overlay).toBe(true);
      expect(e.preservesPrompt).toBe(true);
      expect(e.redacted).toBe(true);
      expect(e.metadataAbsent).toBe(true);
      expect(e.model).toBe(A.model);
      expect(e.requestId).toBe(hash(requestID));
    }
  } finally {
    await core.close();
  }
}, 120000);

test("upstream failure, scope violation, timeout, invalid grant and local token revocation do not select a backup", async () => {
  const core = await startWave3Core();
  try {
    const { A, B } = core.accounts;
    // Use the service B pin with token A. This passes through Core directly
    // to verify its access boundary independently of the resolver's preflight.
    const token = await core.credential(A.gatewayTokenRef);
    const post = (id: string) =>
      fetch(core.address + "/v1/responses", {
        method: "POST",
        redirect: "error",
        signal: AbortSignal.timeout(10000),
        headers: {
          Authorization: "Bearer " + token,
          "X-AstrLink-Service": id,
          "Content-Type": "application/json",
        },
        body: JSON.stringify(payload(core)),
      });
    const denied = await post(B.serviceId);
    expect(denied.status).toBeGreaterThanOrEqual(400);
    core.assertNoLeak(await denied.text());
    expect(await core.observations()).toHaveLength(0);
    await core.fail("A");
    expect((await observeHTTP(core, "A")).status).toBe(503);
    expect(
      (await core.observations()).map((e) => [e.side, e.kind, e.accepted]),
    ).toEqual([["A", "http", false]]);
    await core.unauthorized("A");
    expect((await observeHTTP(core, "A")).status).toBe(401);
    await core.waitForRotation("A");
    await core.recover("A");
    expect((await observeHTTP(core, "A")).reply).toBe("accepted A");
    expect((await core.service("A")).refreshed).toBe(true);
    expect((await core.service("B")).refreshed).toBe(false);
    await core.timeout("A");
    expect((await observeHTTP(core, "A")).status).toBeGreaterThanOrEqual(400);
    expect((await core.service("A")).status).toBe("connected");
    await core.revoke("A");
    expect((await observeHTTP(core, "A")).status).toBeGreaterThanOrEqual(400);
    expect((await core.service("A")).status).toBe("needs_reauth");
    await expect(observeHTTP(core, "A")).rejects.toThrow("unavailable");
    const events = await core.observations();
    expect(events.map((e) => [e.side, e.kind, e.accepted])).toEqual([
      ["A", "http", false],
      ["A", "http", false],
      ["A", "refresh", true],
      ["A", "http", true],
      ["A", "refresh", false],
      ["A", "refresh", false],
    ]);
    expect(events.every((e) => e.identity && e.clean)).toBe(true);
    await core.revokeGateway("A");
    const expired = await post(A.serviceId);
    expect(expired.status).toBe(401);
    core.assertNoLeak(await expired.text());
    expect(await core.observations()).toEqual(events);
    expect((await observeHTTP(core, "B")).reply).toBe("accepted B");
    expect(
      (await core.observations()).filter((e) => e.side === "B"),
    ).toHaveLength(1);
  } finally {
    await core.close();
  }
}, 120000);

test("refresh returning the other subject is blocked before inference", async () => {
  const core = await startWave3Core();
  try {
    const beforeA = await core.service("A");
    const beforeB = await core.service("B");
    expect(beforeA.bindingVerified && beforeB.bindingVerified).toBe(true);
    await core.mismatch("A");
    const result = await observeHTTP(core, "A");
    const events = await core.observations();
    expect(
      events.map(({ side, kind, bearerSide, subjectSide }) => ({
        side,
        kind,
        bearerSide,
        subjectSide,
      })),
    ).toEqual([
      {
        side: "A",
        kind: "refresh",
        bearerSide: undefined,
        subjectSide: undefined,
      },
    ]);
    expect(result.status).toBeGreaterThanOrEqual(400);
    expect(core.attempts()).toEqual([]);
    expect(await core.service("A")).toEqual(beforeA);
    expect(await core.service("B")).toEqual(beforeB);
    expect((await observeHTTP(core, "B")).reply).toBe("accepted B");
  } finally {
    await core.close();
  }
}, 120000);

test("a failed A upgrade is counted before any frame and never reaches B", async () => {
  const core = await startWave3Core();
  try {
    await core.fail("A");
    await expect(observeWS(core, "A")).rejects.toThrow();
    const attempts = core.attempts();
    expect(attempts.map((a) => [a.side, a.kind])).toEqual([["A", "ws"]]);
    expect(attempts[0]).toMatchObject({
      authorized: true,
      clean: true,
      identity: true,
      overlay: true,
    });
    expect(await core.observations()).toHaveLength(0);
  } finally {
    await core.close();
  }
}, 120000);

test("two expirations consume successive refresh credentials and preserve both principals", async () => {
  const core = await startWave3Core();
  try {
    const a = await core.service("A");
    const b = await core.service("B");
    expect(a.bindingVerified && b.bindingVerified).toBe(true);
    for (const generation of [2, 3]) {
      await core.expire("A");
      expect((await observeHTTP(core, "A")).reply).toBe("accepted A");
      const fresh = await core.service("A");
      expect(fresh).toEqual({ ...a, refreshed: true });
      expect(await core.service("B")).toEqual(b);
      const rows = await core.observations();
      expect(rows.at(-1)).toMatchObject({
        kind: "http",
        side: "A",
        generation,
        accepted: true,
        bearerSide: "A",
        subjectSide: "A",
      });
    }
    const records = await core.observations();
    expect(records.map((r) => [r.kind, r.side, r.generation])).toEqual([
      ["refresh", "A", 2],
      ["http", "A", 2],
      ["refresh", "A", 3],
      ["http", "A", 3],
    ]);
    const refresh = records.filter((row) => row.kind === "refresh");
    expect(
      refresh.every((row) => row.accepted && row.clean && row.identity),
    ).toBe(true);
    expect(new Set(refresh.map((row) => row.digest)).size).toBe(2);
    expect(core.attempts().map((a) => a.side)).toEqual(["A", "A"]);
    expect((await observeHTTP(core, "B")).reply).toBe("accepted B");
    expect((await core.observations()).at(-1)).toMatchObject({
      side: "B",
      generation: 1,
      accepted: true,
      bearerSide: "B",
      subjectSide: "B",
    });
  } finally {
    await core.close();
  }
}, 120000);

test("a selected token that covers both services never turns an A failure into a B dispatch", async () => {
  const core = await startWave3Core();
  try {
    const gatewayTokenRef = await core.issueShared();
    const resolver = new AstrLinkConnectionResolver(core.options);
    const send = (side: Side) =>
      resolver.withConnection(
        { ...core.accounts[side], gatewayTokenRef },
        async ({ baseUrl, headers }) => {
          const response = await fetch(baseUrl + "/responses", {
            method: "POST",
            headers: probes(headers),
            body: JSON.stringify(payload(core)),
            redirect: "error",
            signal: AbortSignal.timeout(12000),
          });
          const body = await response.text();
          core.assertNoLeak(body);
          return response.status;
        },
      );
    await core.fail("A");
    expect(await send("A")).toBe(503);
    expect(core.attempts().map((a) => a.side)).toEqual(["A"]);
    expect(await send("B")).toBe(200);
    expect(core.attempts().map((a) => a.side)).toEqual(["A", "B"]);
    expect(
      (await core.observations()).map((e) => [e.side, e.accepted]),
    ).toEqual([
      ["A", false],
      ["B", true],
    ]);
  } finally {
    await core.close();
  }
}, 120000);
