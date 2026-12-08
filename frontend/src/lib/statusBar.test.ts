import { describe, expect, it } from "vitest";

import type { CalendarEvents, LayerHealthResponse } from "@/api/types";
import { lastSyncAt, marketStatusView } from "@/lib/statusBar";

function cal(day_type: "open" | "half_day" | "closed" | "not_modelled"): CalendarEvents {
  return {
    scope: "portfolio",
    as_of: "2026-12-04",
    market_status: [
      {
        profile: "us_equity",
        label: "US",
        timezone: "America/New_York",
        holidays_modelled: true,
        week: [{ date: "2026-12-04", day_type, reason: null }],
      },
    ],
    ex_dividends: [],
    expected_filings: [],
  };
}

const layer = (latest: string | null): LayerHealthResponse => ({
  layer: "x",
  status: "ok",
  latest,
  max_age_seconds: null,
  age_seconds: null,
  detail: "",
});

describe("marketStatusView", () => {
  it("open day is open", () => {
    expect(marketStatusView(cal("open"))).toEqual({ label: "US OPEN", tone: "open" });
  });
  it("closed day is closed", () => {
    expect(marketStatusView(cal("closed")).tone).toBe("closed");
  });
  it("missing payload is unknown", () => {
    expect(marketStatusView(null).tone).toBe("unknown");
  });
});

describe("lastSyncAt", () => {
  it("returns the newest layer timestamp", () => {
    expect(lastSyncAt([layer("2026-12-01T00:00:00Z"), layer(null), layer("2026-12-03T00:00:00Z")])).toBe(
      "2026-12-03T00:00:00Z",
    );
  });
  it("is null with no timestamps", () => {
    expect(lastSyncAt([layer(null)])).toBeNull();
  });
});
