import { randomBytes } from "node:crypto";

type Observation = {
  authorized: boolean;
  pinned: boolean;
  modelMatches: boolean;
  hasPrompt: boolean;
  path: string;
};

const prompt = "prove one local turn";
const answer = "local-turn-confirmed";

function object(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

function matchesPrompt(input: unknown): boolean {
  if (typeof input === "string") return input === prompt;
  if (!Array.isArray(input)) return false;
  // Never accept a match in tool output, instructions or an older turn.
  const last: unknown = input.at(-1);
  if (!object(last) || last.role !== "user") return false;
  if (last.type !== undefined && last.type !== "message") return false;
  if (typeof last.content === "string") return last.content === prompt;
  if (!Array.isArray(last.content) || last.content.length !== 1) return false;
  const part: unknown = last.content[0];
  return object(part) && part.type === "input_text" && part.text === prompt;
}

function streamResponse(model: string): Response {
  const created = Math.floor(Date.now() / 1000);
  const response = {
    id: "resp_" + randomBytes(16).toString("hex"),
    object: "response",
    created_at: created,
    status: "in_progress",
    model,
    output: [],
    error: null,
    incomplete_details: null,
    usage: null,
    tools: [],
    tool_choice: "none",
    parallel_tool_calls: false,
    store: false,
    metadata: {},
  };
  const item = {
    id: "msg_" + randomBytes(16).toString("hex"),
    type: "message",
    role: "assistant",
    phase: "final_answer",
    status: "in_progress",
    content: [],
  };
  const part = { type: "output_text", text: "", annotations: [], logprobs: [] };
  const donePart = { ...part, text: answer };
  const doneItem = { ...item, status: "completed", content: [donePart] };
  const position = { output_index: 0, item_id: item.id, content_index: 0 };
  const completed = {
    ...response,
    status: "completed",
    completed_at: created,
    output: [doneItem],
    usage: {
      input_tokens: 4,
      input_tokens_details: { cached_tokens: 0 },
      output_tokens: 4,
      output_tokens_details: { reasoning_tokens: 0 },
      total_tokens: 8,
    },
  };
  const events = [
    { type: "response.created", response },
    { type: "response.in_progress", response },
    { type: "response.output_item.added", output_index: 0, item },
    { type: "response.content_part.added", ...position, part },
    {
      type: "response.output_text.delta",
      ...position,
      delta: answer.slice(0, 11),
      logprobs: [],
    },
    {
      type: "response.output_text.delta",
      ...position,
      delta: answer.slice(11),
      logprobs: [],
    },
    {
      type: "response.output_text.done",
      ...position,
      text: answer,
      logprobs: [],
    },
    { type: "response.content_part.done", ...position, part: donePart },
    { type: "response.output_item.done", output_index: 0, item: doneItem },
    { type: "response.completed", response: completed },
  ];
  const encoder = new TextEncoder();
  let index = 0;
  return new Response(
    new ReadableStream<Uint8Array>({
      pull(controller) {
        const event = events[index]!;
        const body = JSON.stringify({ ...event, sequence_number: index++ });
        controller.enqueue(
          encoder.encode("event: " + event.type + "\ndata: " + body + "\n\n"),
        );
        if (index === events.length) controller.close();
      },
    }),
    {
      headers: {
        "Content-Type": "text/event-stream; charset=utf-8",
        "Cache-Control": "no-store",
      },
    },
  );
}

export function startResponses() {
  const token = "astr_" + randomBytes(16).toString("hex");
  const serviceId = "svc_codex" as const;
  const observed: Observation[] = [];
  const server = Bun.serve({
    hostname: "127.0.0.1",
    port: 0,
    maxRequestBodySize: 4 * 1024 * 1024,
    development: false,
    async fetch(request) {
      const { pathname } = new URL(request.url);
      const headers = request.headers;
      const attempt: Observation = {
        authorized: headers.get("authorization") === "Bearer " + token,
        pinned: headers.get("x-astrlink-service") === serviceId,
        modelMatches: false,
        hasPrompt: false,
        // Keep neither arbitrary URL parameters nor credentials in receipts.
        path: /^\/(?:v1\/)*(?:responses|models)$/.test(pathname)
          ? pathname
          : "/other",
      };
      observed.push(attempt);
      if (headers.has("upgrade") || headers.has("sec-websocket-key"))
        return new Response(null, { status: 400 });
      if (pathname !== "/v1/responses")
        return new Response(null, { status: 404 });
      if (request.method !== "POST")
        return new Response(null, { status: 405, headers: { Allow: "POST" } });
      if (
        !attempt.authorized ||
        headers.has("x-api-key") ||
        headers.has("api-key")
      )
        return new Response(null, { status: 401 });
      if (!attempt.pinned) return new Response(null, { status: 403 });
      if ((headers.get("content-encoding") ?? "identity") !== "identity")
        return new Response(null, { status: 415 });
      let body: unknown;
      try {
        body = await request.json();
      } catch {
        return new Response(null, { status: 400 });
      }
      if (!object(body)) return new Response(null, { status: 400 });
      attempt.modelMatches = body.model === "gpt-5.5";
      attempt.hasPrompt = matchesPrompt(body.input);
      if (!attempt.hasPrompt || body.stream !== true || !attempt.modelMatches)
        return new Response(null, { status: 422 });
      return streamResponse("gpt-5.5");
    },
    error: () => new Response(null, { status: 500 }),
  });
  return {
    baseUrl: "http://127.0.0.1:" + server.port + "/v1",
    token,
    serviceId,
    observed,
    close(): void {
      void server.stop(true);
    },
  };
}
