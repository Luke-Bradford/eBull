import { render, screen } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";

import type { ConfigResponse } from "@/api/types";
import { TestConfigProvider } from "@/lib/ConfigContext";
import { StatusBar } from "@/layout/StatusBar";

vi.mock("@/api/calendar", () => ({
  fetchCalendarEvents: vi.fn().mockResolvedValue({
    scope: "portfolio",
    as_of: "2026-12-04",
    market_status: [
      {
        profile: "us_equity",
        label: "US",
        timezone: "America/New_York",
        holidays_modelled: true,
        week: [{ date: "2026-12-04", day_type: "open", reason: null }],
      },
    ],
    ex_dividends: [],
    expected_filings: [],
  }),
}));
vi.mock("@/api/system", () => ({
  fetchSystemStatus: vi.fn().mockResolvedValue({
    layers: [{ layer: "x", status: "ok", latest: new Date().toISOString(), max_age_seconds: null, age_seconds: null, detail: "" }],
    kill_switch: { active: false },
  }),
}));

function config(kill: boolean, live: boolean): ConfigResponse {
  return {
    runtime: { enable_live_trading: live },
    kill_switch: { active: kill },
  } as unknown as ConfigResponse;
}

describe("StatusBar", () => {
  it("shows market, sync, kill switch off and demo", async () => {
    render(
      <TestConfigProvider value={{ data: config(false, false) }}>
        <StatusBar />
      </TestConfigProvider>,
    );
    expect(await screen.findByText("US OPEN")).toBeInTheDocument();
    expect(await screen.findByText(/SYNC just now/)).toBeInTheDocument();
    expect(screen.getByTestId("status-kill")).toHaveTextContent("KILL OFF");
    expect(screen.getByTestId("demo-live-pill")).toHaveAttribute("data-live", "false");
  });

  it("shows kill switch on and live", async () => {
    render(
      <TestConfigProvider value={{ data: config(true, true) }}>
        <StatusBar />
      </TestConfigProvider>,
    );
    expect(screen.getByTestId("status-kill")).toHaveTextContent("KILL ON");
    expect(screen.getByTestId("demo-live-pill")).toHaveAttribute("data-live", "true");
    await screen.findByText("US OPEN");
  });
});

describe("StatusBar market error", () => {
  it("shows MKT ERR when the calendar fetch fails", async () => {
    const { fetchCalendarEvents } = await import("@/api/calendar");
    vi.mocked(fetchCalendarEvents).mockRejectedValueOnce(new Error("x"));
    render(
      <TestConfigProvider value={{ data: config(false, false) }}>
        <StatusBar />
      </TestConfigProvider>,
    );
    expect(await screen.findByText("MKT ERR")).toBeInTheDocument();
  });
});
