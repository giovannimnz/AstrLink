import { expect, test } from "bun:test";
import { createServer } from "node:http";
import { once } from "node:events";
import { lookupHarnessOutcome } from "../server/harness-lookup.js";

test("lookup normalizes a scoped terminal and rejects mismatched or uncertain results", async () => {
  const digest = "a".repeat(64);
  let responseBody: object = {
    turnId: "turn-a",
    idempotencyKey: "key-a",
    status: "completed",
    events: [
      { id: 1, eventType: "turn_completed", data: { turnId: "turn-a" } },
    ],
    cursor: 1,
    checkpoint: 1,
    bodyDigest: digest,
  };
  const seen: string[] = [];
  const server = createServer((request, response) => {
    seen.push(`${request.method} ${request.url}`);
    if (request.headers.authorization !== "Bearer fixture-token") {
      response.writeHead(401).end();
      return;
    }
    response
      .writeHead(200, { "content-type": "application/json" })
      .end(JSON.stringify(responseBody));
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  const port = (server.address() as { port: number }).port;
  const args = {
    baseUrl: `http://127.0.0.1:${port}`,
    sessionId: "session-a",
    key: "key-a",
    bodyDigest: digest,
    token: "fixture-token",
  };
  try {
    expect(await lookupHarnessOutcome(args)).toMatchObject({
      sessionId: "session-a",
      cursor: "1",
      events: [{ id: "1" }],
    });
    responseBody = { ...responseBody, bodyDigest: "b".repeat(64) };
    await expect(lookupHarnessOutcome(args)).rejects.toThrow(
      "binding mismatch",
    );
    responseBody = { ...responseBody, bodyDigest: digest, status: "uncertain" };
    await expect(lookupHarnessOutcome(args)).rejects.toThrow();
    responseBody = {
      ...responseBody,
      status: "completed",
      events: [
        { id: 1, eventType: "turn_completed", data: { turnId: "turn-a" } },
        { id: 2, eventType: "turn_completed", data: { turnId: "turn-a" } },
      ],
      cursor: 2,
    };
    await expect(lookupHarnessOutcome(args)).rejects.toThrow(
      "terminal sequence",
    );
    expect(seen).toEqual(Array(4).fill("GET /sessions/session-a/turns/key-a"));
    await expect(
      lookupHarnessOutcome({ ...args, baseUrl: "https://example.com" }),
    ).rejects.toThrow("loopback");
    await expect(
      lookupHarnessOutcome({ ...args, sessionId: ".." }),
    ).rejects.toThrow("invalid scope");
  } finally {
    await new Promise<void>((resolve, reject) =>
      server.close((error) => (error ? reject(error) : resolve())),
    );
  }
});

test("lookup rejects dot segments, blank credentials, partial HTTP and conflicting terminals", async () => {
  let calls = 0;
  const wire = {
    turnId: "t",
    idempotencyKey: "key",
    status: "completed",
    cursor: 2,
    checkpoint: 1,
    bodyDigest: "a".repeat(64),
    events: [
      { id: 1, eventType: "turn_failed", data: { turnId: "t" } },
      { id: 2, eventType: "turn_completed", data: { turnId: "t" } },
    ],
  };
  const server = createServer((_req, res) => {
    calls++;
    res
      .writeHead(calls === 1 ? 206 : 200, {
        "Content-Type": "application/json",
      })
      .end(JSON.stringify(wire));
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  const args = {
    baseUrl: "http://127.0.0.1:" + (server.address() as { port: number }).port,
    sessionId: "s",
    key: "key",
    bodyDigest: wire.bodyDigest,
    token: "fixture",
  };
  try {
    for (const override of [{ sessionId: ".." }, { key: "." }, { token: "" }])
      await expect(
        lookupHarnessOutcome({ ...args, ...override }),
      ).rejects.toThrow();
    expect(calls).toBe(0);
    for (let i = 0; i < 2; i++)
      await expect(lookupHarnessOutcome(args)).rejects.toThrow();
    expect(calls).toBe(2);
  } finally {
    server.closeAllConnections();
    server.close();
  }
});
