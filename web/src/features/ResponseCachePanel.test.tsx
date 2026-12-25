import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { cleanup, render, screen, waitFor } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { I18nProvider } from "../i18n";
import { SessionProvider } from "../session";
import { ResponseCachePanel } from "./ResponseCachePanel";

const json = (body: unknown) =>
  new Response(JSON.stringify(body), {
    status: 200,
    headers: { "Content-Type": "application/json" },
  });

const stats = (overrides: Record<string, unknown> = {}) => ({
  enabled: true,
  entries: 3,
  max_entries: 512,
  ttl_seconds: 3600,
  hits: 2,
  misses: 12,
  hit_rate: 0.14,
  coalesced: 0,
  saved_prompt_tokens: 40,
  saved_completion_tokens: 12,
  saved_total_tokens: 52,
  allow_sampling: false,
  skipped_path: 0,
  skipped_sampling: 2,
  skipped_no_store: 0,
  skipped_invalid: 0,
  skipped_total: 2,
  unstored_error: 1,
  unstored_status: 2,
  unstored_overflow: 3,
  unstored_canceled: 4,
  unstored_incomplete: 1,
  unstored_total: 11,
  stored: 20,
  replaced: 2,
  evicted_expired: 9,
  evicted_capacity: 6,
  evicted_total: 15,
  cleared: 0,
  bytes: 32768,
  max_body_bytes: 262144,
  since: "2026-12-21T20:50:46Z",
  ...overrides,
});

function setup(payload: Record<string, unknown>) {
  vi.stubGlobal(
    "fetch",
    vi.fn(async (input: RequestInfo | URL) => {
      const path = new URL(String(input), "http://localhost").pathname;
      if (path === "/admin/response-cache/stats") return json(payload);
      return new Response(JSON.stringify({ error: `unexpected ${path}` }), { status: 500 });
    }),
  );
  const client = new QueryClient({
    defaultOptions: { queries: { retry: false }, mutations: { retry: false } },
  });
  return render(
    <QueryClientProvider client={client}>
      <I18nProvider>
        <SessionProvider>
          <ResponseCachePanel />
        </SessionProvider>
      </I18nProvider>
    </QueryClientProvider>,
  );
}

describe("response cache panel", () => {
  beforeEach(() => {
    localStorage.setItem("meta-gateway.admin-token", "test-token");
    localStorage.setItem("meta-gateway.locale", "zh-CN");
  });

  afterEach(() => {
    cleanup();
    vi.unstubAllGlobals();
    localStorage.clear();
  });

  it("shows why cache-eligible misses were not stored", async () => {
    setup(stats());
    await waitFor(() =>
      expect(
        screen.getByText(
          "上游错误 1 · 非 2xx 2 · 正文超限 3 · 客户端取消 4 · 响应未完整 1",
        ),
      ).toBeInTheDocument(),
    );
    expect(screen.getByText("未落缓存")).toBeInTheDocument();
    expect(screen.getByText("11")).toBeInTheDocument();
  });

  it("explains entry churn so misses vs. entries can be reconciled", async () => {
    setup(stats());
    await waitFor(() =>
      expect(
        screen.getByText("写入 20 · 覆盖 2 · 过期淘汰 9 · 容量淘汰 6 · 手动清空 0"),
      ).toBeInTheDocument(),
    );
    expect(screen.getByText("条目周转")).toBeInTheDocument();
    expect(
      screen.getByText("正文占用 32 KB · 单条上限 256 KB（超限不落缓存）"),
    ).toBeInTheDocument();
  });

  it("keeps the skipped breakdown in sync with the sampling knobs", async () => {
    setup(stats());
    await waitFor(() =>
      expect(
        screen.getByText("采样参数 2 · no-store 0 · 非缓存接口 0 · 无效 0"),
      ).toBeInTheDocument(),
    );
  });
});
