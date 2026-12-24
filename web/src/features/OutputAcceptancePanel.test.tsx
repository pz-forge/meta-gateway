import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { cleanup, fireEvent, render, screen, waitFor } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { I18nProvider } from "../i18n";
import { SessionProvider } from "../session";
import { OutputAcceptancePanel } from "./OutputAcceptancePanel";

const json = (body: unknown) =>
  new Response(JSON.stringify(body), {
    status: 200,
    headers: { "Content-Type": "application/json" },
  });

const failedVerdict = {
  member_id: 928,
  channel_id: 24,
  channel_name: "靴貓公益站",
  route_id: 12,
  model: "deepseek-v4.1-flash",
  upstream_model: "watermelon-deepseek-v4.1-flash",
  ok: false,
  completion_tokens: 512,
  cap_tokens: 0,
  detail: "upstream status 500: internal error",
  checked_at: "2026-12-24T12:00:00Z",
  attempts: 3,
  next_retry_at: "2026-12-24T12:08:00Z",
};

function setup(payload: unknown, calls: string[]) {
  vi.stubGlobal(
    "fetch",
    vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = new URL(String(input), "http://localhost");
      calls.push(`${init?.method ?? "GET"} ${url.pathname}${url.search}`);
      if (url.pathname === "/admin/output-acceptance" && init?.method === "DELETE") {
        return json({ deleted: true, member_id: Number(url.searchParams.get("member_id")) });
      }
      if (url.pathname === "/admin/output-acceptance") return json(payload);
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
          <OutputAcceptancePanel />
        </SessionProvider>
      </I18nProvider>
    </QueryClientProvider>,
  );
}

describe("output acceptance panel", () => {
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

  it("lists failing verdicts with their reason and drops the verdict on re-check", async () => {
    setup({ items: [failedVerdict], count: 5, failed: 1 }, calls);
    await waitFor(() => expect(screen.getByText("deepseek-v4.1-flash")).toBeInTheDocument());
    expect(screen.getByText("5 条结论里有 1 条未通过")).toBeInTheDocument();
    expect(screen.getByText(/watermelon-deepseek-v4\.1-flash/)).toBeInTheDocument();
    expect(screen.getByText(/靴貓公益站 \(#24\)/)).toBeInTheDocument();
    expect(screen.getByText(/upstream status 500: internal error/)).toBeInTheDocument();

    fireEvent.click(screen.getByRole("button", { name: "重新验收" }));
    await waitFor(() => expect(screen.getByText("成员 #928 已重新排队。")).toBeInTheDocument());
    expect(calls).toContain("DELETE /admin/output-acceptance?member_id=928");
    expect(calls).toContain("GET /admin/output-acceptance?ok=0&limit=20");
  });

  it("reports all clear when every verdict passed", async () => {
    setup({ items: [], count: 4, failed: 0 }, calls);
    await waitFor(() =>
      expect(screen.getByText("所有路由成员的长输出验收都已通过。")).toBeInTheDocument(),
    );
  });

  it("explains that the sweep queues new members on its own when there is no verdict yet", async () => {
    setup({ items: [], count: 0, failed: 0 }, calls);
    await waitFor(() => expect(screen.getByText(/还没有验收结论/)).toBeInTheDocument());
  });

  it("names the channel and shows how many members are still queued for a run", async () => {
    setup({ items: [], count: 3, failed: 0, pending: 2 }, calls);
    await waitFor(() =>
      expect(screen.getByText("还有 2 个成员在排队等长输出验收。")).toBeInTheDocument(),
    );
    expect(screen.getByText("所有路由成员的长输出验收都已通过。")).toBeInTheDocument();
  });
});
