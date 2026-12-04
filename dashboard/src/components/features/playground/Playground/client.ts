import OpenAI from "openai";

export function createPlaygroundClient() {
  return new OpenAI({
    baseURL: `${window.location.origin}/admin/api/v1/ai/v1`,
    apiKey: "session-cookie",
    dangerouslyAllowBrowser: true,
    defaultHeaders: { Authorization: null },
  });
}
