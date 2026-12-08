import { render, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { MemoryRouter, Route, Routes } from "react-router-dom";
import { describe, expect, it, vi } from "vitest";

import { fetchHeatmap, type HeatmapItem, type HeatmapResponse } from "@/api/heatmap";
import { HeatmapPage } from "./HeatmapPage";

function item(over: Partial<HeatmapItem>): HeatmapItem {
  return {
    instrument_id: 1,
    symbol: "AAPL",
    company_name: "Apple Inc",
    gics_sector: "Information Technology",
    market_cap: 3e12,
    pct_change: 0.012,
    pct_source: "close",
    price: 190,
    currency: "USD",
    total_score: 0.8,
    data_completeness: 0.9,
    ...over,
  };
}

const sample: HeatmapResponse = {
  scope: "universe",
  model_version: "m",
  scored_at: null,
  items: [
    item({}),
    item({ instrument_id: 2, symbol: "JPM", company_name: "JPMorgan", gics_sector: "Financials", market_cap: 6e11 }),
    item({ instrument_id: 3, symbol: "NODATA", company_name: "No Data Co", gics_sector: null, market_cap: 2e11, pct_change: null, pct_source: null }),
  ],
  total_in_scope: 5,
  omitted_count: 2,
  without_market_cap: 0,
};

vi.mock("@/api/heatmap", async (orig) => ({
  ...(await orig<typeof import("@/api/heatmap")>()),
  fetchHeatmap: vi.fn(() => Promise.resolve(sample)),
}));

function renderPage() {
  return render(
    <MemoryRouter initialEntries={["/heatmap"]}>
      <Routes>
        <Route path="/heatmap" element={<HeatmapPage />} />
        <Route path="/instrument/:symbol" element={<div>instrument page</div>} />
      </Routes>
    </MemoryRouter>,
  );
}

describe("HeatmapPage", () => {
  it("draws a cell per instrument inside sector blocks, and says how many were left out", async () => {
    renderPage();
    await waitFor(() => expect(screen.getByTestId("heat-cell-AAPL")).toBeInTheDocument());
    expect(screen.getByTestId("heat-cell-JPM")).toBeInTheDocument();
    expect(screen.getByText("Information Technology")).toBeInTheDocument();
    expect(screen.getByText("Financials")).toBeInTheDocument();
    expect(screen.getByText("Unclassified")).toBeInTheDocument();
    expect(screen.getByTestId("heatmap-summary").textContent).toContain("Showing 3 of 5");
    expect(screen.getByTestId("heatmap-summary").textContent).toContain("2 smallest by market cap left out");
  });

  it("paints a cell with no day change grey", async () => {
    renderPage();
    const cell = await screen.findByTestId("heat-cell-NODATA");
    expect(cell.querySelector("rect")?.getAttribute("fill")).toBe("#6b7280");
    expect(screen.getByTestId("heat-cell-AAPL").querySelector("rect")?.getAttribute("fill")).not.toBe("#6b7280");
  });

  it("opens the instrument page on click", async () => {
    renderPage();
    await userEvent.click(await screen.findByTestId("heat-cell-JPM"));
    expect(await screen.findByText("instrument page")).toBeInTheDocument();
  });

  it("refetches when the scope changes", async () => {
    renderPage();
    await screen.findByTestId("heat-cell-AAPL");
    expect(fetchHeatmap).toHaveBeenLastCalledWith("universe");
    await userEvent.click(screen.getByRole("button", { name: "Portfolio" }));
    await waitFor(() => expect(fetchHeatmap).toHaveBeenLastCalledWith("portfolio"));
  });
});
