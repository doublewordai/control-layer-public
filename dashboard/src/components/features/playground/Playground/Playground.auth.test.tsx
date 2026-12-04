import { describe, it, expect, vi, beforeEach, afterEach } from "vitest";
import OpenAI from "openai";
import { createPlaygroundClient } from "./client";

describe("Playground OpenAI Client Authentication", () => {
  let fetchSpy: any;
  let originalFetch: typeof fetch;

  beforeEach(() => {
    originalFetch = globalThis.fetch;
    fetchSpy = vi
      .spyOn(globalThis, "fetch")
      .mockImplementation(async (url, _init) => {
        if (url.toString().includes("/chat/completions")) {
          const encoder = new TextEncoder();
          const stream = new ReadableStream({
            async start(controller) {
              controller.enqueue(
                encoder.encode(
                  'data: {"choices":[{"delta":{"content":"test"}}]}\n\n',
                ),
              );
              controller.enqueue(encoder.encode("data: [DONE]\n\n"));
              controller.close();
            },
          });

          return new Response(stream, {
            status: 200,
            headers: { "Content-Type": "text/event-stream" },
          });
        }

        return new Response("{}", {
          status: 200,
          headers: { "Content-Type": "application/json" },
        });
      });
  });

  afterEach(() => {
    fetchSpy.mockRestore();
    globalThis.fetch = originalFetch;
  });

  it("sends playground requests to the same-origin proxy without a bearer token", async () => {
    const openai = createPlaygroundClient();
    await openai.chat.completions.create({
      model: "test-model",
      messages: [{ role: "user", content: "test" }],
      stream: true,
    });

    expect(fetchSpy).toHaveBeenCalledTimes(1);
    const [url, init] = fetchSpy.mock.calls[0];
    expect(url.toString()).toBe(`${window.location.origin}/admin/api/v1/ai/v1/chat/completions`);
    expect(new Headers(init.headers).has("Authorization")).toBe(false);
  });

  it("sends Authorization header when apiKey is provided", async () => {
    const openai = new OpenAI({
      baseURL: "http://localhost:3000/admin/api/v1/ai/v1",
      apiKey: "test-api-key",
      dangerouslyAllowBrowser: true,
    });

    try {
      await openai.chat.completions.create({
        model: "test-model",
        messages: [{ role: "user", content: "test" }],
        stream: true,
      });
    } catch {
    }

    expect(fetchSpy).toHaveBeenCalled();

    const openaiCalls = fetchSpy.mock.calls.filter((call: any) =>
      call[0]?.toString().includes("/chat/completions"),
    );

    expect(openaiCalls.length).toBeGreaterThan(0);

    const [_url, requestInit] = openaiCalls[0] as [
      unknown,
      RequestInit | undefined,
    ];
    const headers = new Headers(requestInit?.headers);

    expect(headers.has("Authorization")).toBe(true);
    expect(headers.get("Authorization")).toBe("Bearer test-api-key");
  });
});
