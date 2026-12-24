import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { cleanup, fireEvent, render, screen, waitFor } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { I18nProvider } from "../i18n";
import { SessionProvider } from "../session";
import { OutputCapsPanel } from "./OutputCapsPanel";

const json = (body: unknown) =>
  new Response(JSON.stringify(body), {
    status: 200,
    headers: { "Content-Type": "application/json" },
  });

const learnedCap = {
  channel_id: 24,
  channel_name: "靴貓公益站",
  model: "deepseek-v4.1-flash",
  cap_tokens: 4096,
  source: "relay",
  observations: 3,
  first_seen: "2026-12-24T10:00:00Z",
  last_seen: "2026-12-24T12:00:00Z",
};

function setup(payload: unknown, calls: string[]) {
  vi.stubGlobal(
    "fetch",
    vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = new URL(String(input), "http://localhost");
      calls.push(`${init?.method ?? "GET"} ${url.pathname}${url.search}`);
      if (url.pathname === "/admin/channel-output-caps" && init?.method === "DELETE") {
        return json({
          deleted: true,
          channel_id: Number(url.searchParams.get("channel_id")),
          model: url.searchParams.get("model"),
        });
      }
      if (url.pathname === "/admin/channel-output-caps") return json(payload);
      return new Response(JSON.stringify({ error: `unexpected ${url.pathname}` }), { status: 500 });
    }),
  );
  const client = new QueryClient({
    defaultOptions: { queries: { retry: false }, mutations: { retry: false } },
  });
  return render(
    <QueryClientProvider client={client}>
      <I18nProvider>
        <SessionProvider>
          <OutputCapsPanel />
        </SessionProvider>
      </I18nProvider>
    </QueryClientProvider>,
  );
}

describe("learned output caps panel", () => {
  const calls: string[] = [];

  beforeEach(() => {
    calls.length = 0;
    localStorage.setItem("meta-gateway.admin-token", "test-token");
    localStorage.setItem("meta-gateway.locale", "zh-CN");
  });

  afterEach(() => {
    cleanup();
    vi.unstubAllGlobals();
    localStorage.clear();
  });

  it("lists a learned ceiling and forgets it with the model name intact", async () => {
    setup({ items: [learnedCap], count: 1 }, calls);
    await waitFor(() => expect(screen.getByText("deepseek-v4.1-flash")).toBeInTheDocument());
    expect(screen.getByText("共 1 条已学上限")).toBeInTheDocument();
    expect(screen.getByText(/4096 tokens/)).toBeInTheDocument();
    expect(screen.getByText(/靴貓公益站 \(#24\)/)).toBeInTheDocument();
    expect(screen.getByText(/已观测 3 次/)).toBeInTheDocument();

    fireEvent.click(screen.getByRole("button", { name: "清除" }));
    await waitFor(() =>
      expect(screen.getByText("已清除渠道 #24 的 deepseek-v4.1-flash 上限。")).toBeInTheDocument(),
    );
    expect(calls).toContain(
      "DELETE /admin/channel-output-caps?channel_id=24&model=deepseek-v4.1-flash",
    );
  });

  it("encodes model names that contain a slash", async () => {
    setup({ items: [{ ...learnedCap, model: "openai/gpt-5" }], count: 1 }, calls);
    await waitFor(() => expect(screen.getByText("openai/gpt-5")).toBeInTheDocument());
    fireEvent.click(screen.getByRole("button", { name: "清除" }));
    await waitFor(() => expect(calls.some((c) => c.startsWith("DELETE "))).toBe(true));
    expect(calls).toContain("DELETE /admin/channel-output-caps?channel_id=24&model=openai%2Fgpt-5");
  });

  it("says nothing is learned when the list is empty", async () => {
    setup({ items: [], count: 0 }, calls);
    await waitFor(() => expect(screen.getByText(/没有已学到的输出上限/)).toBeInTheDocument());
  });
});
