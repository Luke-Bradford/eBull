/**
 * Tests for PortfolioPage after the #324 unified drill-in revert.
 *
 * Behaviour pinned:
 *   - Position row click → navigates to /instrument/:symbol?tab=positions.
 *   - Mirror row click   → navigates to /copy-trading/:mirrorId.
 *   - Row Add / Close buttons open modals without drilling.
 *   - Keyboard: `/` focuses search, `j`/`k` moves focus ring, Enter drills
 *     the focused row, Esc blurs + clears search.
 *   - Search + pagination still work and clamp correctly.
 */
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { MemoryRouter, Route, Routes, useLocation } from "react-router-dom";

import { PortfolioPage } from "@/pages/PortfolioPage";
import type {
  BrokerPositionItem,
  ConfigResponse,
  PortfolioMirrorItem,
  PortfolioResponse,
  PositionItem,
} from "@/api/types";

vi.mock("@/api/portfolio", () => ({
  fetchPortfolio: vi.fn(),
  fetchPortfolioExposure: vi.fn(() => Promise.resolve({ total_market_value: "0", top_five_concentration: null, sectors: [] })),
  fetchPortfolioRiskMetrics: vi.fn(() => Promise.resolve({ status: "insufficient_history", observations: 0, aligned_observations: 0, beta: null, volatility: null, max_drawdown: null, sharpe: null })),
  fetchInstrumentPositions: vi.fn(),
  fetchActivity: vi.fn(),
  // PortfolioPage now mounts PortfolioValueChart (#1594); reject so the
  // chart silent-hides and these tests stay focused on the positions grid.
  fetchValueHistory: vi.fn(() => Promise.reject(new Error("noop"))),
}));
vi.mock("@/api/orders", () => ({ placeOrder: vi.fn(), closePosition: vi.fn() }));

import { TestConfigProvider } from "@/lib/ConfigContext";
import {
  fetchPortfolio,
  fetchInstrumentPositions,
  fetchActivity,
} from "@/api/portfolio";

const mockedFetchPortfolio = vi.mocked(fetchPortfolio);
const mockedFetchInstrumentPositions = vi.mocked(fetchInstrumentPositions);
const mockedFetchActivity = vi.mocked(fetchActivity);

// ---------------------------------------------------------------------------
// Fixtures
// ---------------------------------------------------------------------------

function demoConfig(): ConfigResponse {
  return {
    app_env: "dev",
    etoro_env: "demo",
    runtime: {
      enable_auto_trading: false,
      enable_live_trading: false,
      display_currency: "GBP",
      llm_provider: "openai_compatible",
      llm_base_url: "http://localhost:11434/v1",
      llm_model_writer: "qwen3:14b",
      llm_model_critic: "qwen3:14b",
      updated_at: "2026-04-18T00:00:00Z",
      updated_by: "system",
      reason: "",
    },
    kill_switch: {
      active: false,
      activated_at: null,
      activated_by: null,
      reason: null,
    },
  };
}

function trade(
  positionId: number,
  overrides: Partial<BrokerPositionItem> = {},
): BrokerPositionItem {
  return {
    position_id: positionId,
    is_buy: true,
    units: 2,
    amount: 260,
    open_rate: 130,
    open_date_time: "2026-01-01T10:00:00Z",
    current_price: 140,
    market_value: 280,
    unrealized_pnl: 20,
    stop_loss_rate: null,
    take_profit_rate: null,
    is_tsl_enabled: false,
    leverage: 1,
    total_fees: 0,
    investment_type: null,
    is_underlying: null,
    currency: "GBP",
    ...overrides,
  };
}

function position(
  instrumentId: number,
  symbol: string,
  overrides: Partial<PositionItem> = {},
): PositionItem {
  return {
    instrument_id: instrumentId,
    symbol,
    company_name: `${symbol} Inc.`,
    open_date: "2026-01-01",
    avg_cost: 130,
    current_price: 140,
    current_units: 2,
    cost_basis: 260,
    market_value: 280,
    unrealized_pnl: 20,
    valuation_source: "quote",
    source: "broker",
    updated_at: "2026-04-18T00:00:00Z",
    currency: "GBP",
    trades: [trade(100 + instrumentId)],
    ...overrides,
  };
}

function mirror(
  mirrorId: number,
  parentUsername: string,
  overrides: Partial<PortfolioMirrorItem> = {},
): PortfolioMirrorItem {
  return {
    mirror_id: mirrorId,
    parent_username: parentUsername,
    active: true,
    funded: 1000,
    mirror_equity: 1200,
    unrealized_pnl: 200,
    closed_pnl: 0,
    position_count: 5,
    started_copy_date: "2026-01-01",
    ...overrides,
  };
}

function portfolioWith(
  positions: PositionItem[],
  mirrors: PortfolioMirrorItem[] = [],
): PortfolioResponse {
  return {
    positions,
    mirrors,
    position_count: positions.length,
    total_aum:
      positions.reduce((s, p) => s + p.market_value, 0) +
      mirrors.reduce((s, m) => s + m.mirror_equity, 0),
    cash_balance: 5000,
    mirror_equity: mirrors.reduce((s, m) => s + m.mirror_equity, 0),
    display_currency: "GBP",
    cash_currency: "GBP",
    fx_rates_used: {},
    // Mirrors the backend: any position left in a non-display currency marks the
    // totals as mixed (this fixture has no USD cash/mirror degrade to model).
    fx_incomplete: positions.some((p) => p.currency !== "GBP"),
    live_quote_instrument_ids: positions.map((p) => p.instrument_id),
  };
}

// Location probe rendered alongside PortfolioPage so tests can assert
// the current URL after a navigation without needing a real router.
function LocationProbe() {
  const loc = useLocation();
  return (
    <>
      <div data-testid="location">{loc.pathname}</div>
      <div data-testid="location-search">{loc.search}</div>
    </>
  );
}

function renderPage() {
  return render(
    <TestConfigProvider value={{ data: demoConfig(), loading: false }}>
      <MemoryRouter initialEntries={["/portfolio"]}>
        <Routes>
          <Route
            path="/portfolio"
            element={
              <>
                <PortfolioPage />
                <LocationProbe />
              </>
            }
          />
          <Route path="/instrument/:symbol" element={<LocationProbe />} />
          <Route path="/copy-trading/:id" element={<LocationProbe />} />
        </Routes>
      </MemoryRouter>
    </TestConfigProvider>,
  );
}

beforeEach(() => {
  // Modals fetch per-instrument detail — give them a default stub so
  // the promise chain resolves even when the modal never opens.
  mockedFetchInstrumentPositions.mockResolvedValue({
    instrument_id: 7,
    symbol: "AAPL",
    company_name: "AAPL Inc.",
    currency: "USD",
    current_price: 140,
    total_units: 2,
    avg_entry: 130,
    total_invested: 260,
    total_value: 280,
    total_pnl: 20,
    trades: [
      {
        position_id: 107,
        is_buy: true,
        units: 2,
        amount: 260,
        open_rate: 130,
        open_date_time: "2026-01-01T10:00:00Z",
        current_price: 140,
        market_value: 280,
        unrealized_pnl: 20,
        stop_loss_rate: null,
        take_profit_rate: null,
        is_tsl_enabled: false,
        leverage: 1,
        total_fees: 0,
        investment_type: null,
        is_underlying: null,
      },
    ],
  });
});

afterEach(() => {
  vi.clearAllMocks();
});

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

describe("PortfolioPage — unified drill-in", () => {
  it("position row click navigates to /instrument/:symbol (tab=positions via query)", async () => {
    mockedFetchPortfolio.mockResolvedValue(portfolioWith([position(7, "AAPL")]));
    const user = userEvent.setup();
    renderPage();

    const row = await screen.findByTestId("position-row-7");
    await user.click(row);

    await waitFor(() => {
      expect(screen.getByTestId("location").textContent).toBe("/instrument/AAPL");
      expect(screen.getByTestId("location-search").textContent).toBe(
        "?tab=positions",
      );
    });
  });

  it("FX-degraded position renders its native currency + badge + mixed-total warning (#2129)", async () => {
    // display_currency is GBP; this position's FX rate was missing so the backend
    // left it in native USD (currency=USD). The row must show $ (not £) and be
    // badged, and the totals must warn about mixing currencies.
    mockedFetchPortfolio.mockResolvedValue(
      portfolioWith([
        position(7, "AAPL", { currency: "USD", market_value: 280, cost_basis: 260 }),
      ]),
    );
    renderPage();

    const row = await screen.findByTestId("position-row-7");
    // Native USD magnitude rendered with the $ symbol, never £.
    expect(row.textContent).toContain("$280.00");
    expect(row.textContent).not.toContain("£280");
    // The unconverted badge shows the native code.
    expect(within(row).getByTitle(/Not converted to GBP/i).textContent).toBe("USD");
    // Totals warn they may mix currencies.
    expect(screen.getByText(/mixed currencies/i)).toBeTruthy();
  });

  it("all-converted portfolio shows no mixed-currency warning (#2129)", async () => {
    mockedFetchPortfolio.mockResolvedValue(portfolioWith([position(7, "AAPL")]));
    renderPage();
    await screen.findByTestId("position-row-7");
    expect(screen.queryByText(/mixed currencies/i)).toBeNull();
  });

  it("mirror row click navigates to /copy-trading/:mirrorId", async () => {
    mockedFetchPortfolio.mockResolvedValue(
      portfolioWith([], [mirror(42, "@gurutrader")]),
    );
    const user = userEvent.setup();
    renderPage();

    const row = await screen.findByTestId("mirror-row-42");
    await user.click(row);

    await waitFor(() => {
      expect(screen.getByTestId("location").textContent).toBe("/copy-trading/42");
    });
  });

  // #3084 — a mirror row's INVESTED/VALUE/P&L cannot reconcile without the closed
  // half, because `unrealized_pnl` deliberately excludes realised profit (#226).
  it.each([
    { label: "positive closed beside a negative unrealised", closed: 615.38, unrealised: -226.09 },
    { label: "negative closed beside a positive unrealised", closed: -1514.74, unrealised: 350.68 },
    { label: "both negative", closed: -50, unrealised: -25 },
    { label: "zero closed still renders", closed: 0, unrealised: 200 },
  ])("mirror row shows its closed P&L — $label", async ({ closed, unrealised }) => {
    mockedFetchPortfolio.mockResolvedValue(
      portfolioWith(
        [],
        [mirror(42, "@gurutrader", { closed_pnl: closed, unrealized_pnl: unrealised })],
      ),
    );
    renderPage();

    const cell = await screen.findByTestId("mirror-closed-pnl-42");
    expect(cell.textContent).toMatch(/closed P&L/);
    // Its OWN sign, not the unrealised figure's: every case above pairs opposite
    // signs precisely so a cell that reused `positive` would pass on one and fail here.
    expect(cell.className).toMatch(closed >= 0 ? /text-emerald-600/ : /text-red-600/);
    expect(screen.getByTestId("mirror-row-42").textContent).toMatch(/unrealised/);
  });

  it("Add button on a row opens Add modal (does NOT drill)", async () => {
    mockedFetchPortfolio.mockResolvedValue(portfolioWith([position(7, "AAPL")]));
    const user = userEvent.setup();
    renderPage();

    await screen.findByTestId("position-row-7");
    await user.click(screen.getByRole("button", { name: /Add to AAPL/ }));

    expect(
      screen.getAllByRole("heading", { name: /Add — AAPL/i }).length,
    ).toBeGreaterThan(0);
    expect(screen.getByTestId("location").textContent).toBe("/portfolio");
  });

  it("Close button on a single-trade row opens Close modal", async () => {
    mockedFetchPortfolio.mockResolvedValue(portfolioWith([position(7, "AAPL")]));
    const user = userEvent.setup();
    renderPage();

    await screen.findByTestId("position-row-7");
    await user.click(screen.getByRole("button", { name: /Close AAPL/ }));

    await waitFor(() => {
      expect(screen.getAllByText(/Close — AAPL/i).length).toBeGreaterThan(0);
    });
    expect(screen.getByTestId("location").textContent).toBe("/portfolio");
  });
});

describe("PortfolioPage — keyboard", () => {
  beforeEach(() => {
    mockedFetchPortfolio.mockResolvedValue(
      portfolioWith([
        position(1, "AAA", { market_value: 300 }),
        position(2, "BBB", { market_value: 200 }),
        position(3, "CCC", { market_value: 100 }),
      ]),
    );
  });

  it("j / k moves the focus ring without a prior click", async () => {
    const user = userEvent.setup();
    renderPage();
    await screen.findByTestId("position-row-1");

    await user.keyboard("jj");
    expect(screen.getByTestId("position-row-3").className).toContain(
      "border-l-slate-400",
    );
  });

  it("/ focuses search without inserting a slash", async () => {
    const user = userEvent.setup();
    renderPage();
    await screen.findByTestId("position-row-1");

    await user.keyboard("/");
    const input = screen.getByLabelText("Search positions") as HTMLInputElement;
    expect(input).toHaveFocus();
    expect(input.value).toBe("");
  });

  it("Enter drills the focused row to /instrument/:symbol", async () => {
    const user = userEvent.setup();
    renderPage();
    await screen.findByTestId("position-row-1");

    await user.keyboard("j{Enter}"); // focus second row (BBB → id 2), drill
    await waitFor(() => {
      expect(screen.getByTestId("location").textContent).toBe("/instrument/BBB");
    });
  });

  it("Enter drills a focused mirror row to /copy-trading/:id", async () => {
    // Use `mockResolvedValueOnce` so only THIS test sees the mixed
    // fixture — subsequent keyboard tests keep the describe-level
    // three-position default (vi stacks `Once` queue first, falls
    // back to `mockResolvedValue` default for any extra calls, so
    // no `mockReset()` needed).
    mockedFetchPortfolio.mockResolvedValueOnce(
      portfolioWith(
        [position(1, "AAA", { market_value: 300 })],
        [mirror(42, "@gurutrader", { mirror_equity: 200 })],
      ),
    );
    const user = userEvent.setup();
    renderPage();
    await screen.findByTestId("position-row-1");

    await user.keyboard("j{Enter}");
    await waitFor(() => {
      expect(screen.getByTestId("location").textContent).toBe("/copy-trading/42");
    });
  });

  it("Esc blurs and clears search input when focused", async () => {
    const user = userEvent.setup();
    renderPage();
    await screen.findByTestId("position-row-1");

    const input = screen.getByLabelText("Search positions") as HTMLInputElement;
    await user.click(input);
    await user.type(input, "AAA");
    expect(input.value).toBe("AAA");

    await user.keyboard("{Escape}");
    expect(input).not.toHaveFocus();
    expect(input.value).toBe("");
  });

  it("modifier keys do not trigger Enter (Ctrl+Enter is a no-op)", async () => {
    const user = userEvent.setup();
    renderPage();
    await screen.findByTestId("position-row-1");

    await user.keyboard("{Control>}{Enter}{/Control}");
    expect(screen.getByTestId("location").textContent).toBe("/portfolio");
  });

  it("Activity tab suppresses positions shortcuts — Enter does not drill a hidden row", async () => {
    // pageRowsRef still holds the positions page after the table
    // unmounts, so an un-gated Enter on the Activity tab would navigate
    // into a hidden row. Regression guard for the Codex #1593 finding.
    mockedFetchActivity.mockResolvedValue({
      events: [],
      total: 0,
      include_mirrors: false,
      display_currency: "GBP",
    });
    const user = userEvent.setup();
    renderPage();
    await screen.findByTestId("position-row-1"); // positions loaded → ref populated

    await user.click(screen.getByRole("tab", { name: "Activity" }));
    await screen.findByText(/No trade activity yet/); // ActivitySection mounted

    await user.keyboard("{Enter}"); // would drill row 0 (AAA) without the tab gate
    expect(screen.getByTestId("location").textContent).toBe("/portfolio");
  });
});

describe("PortfolioPage — search + pagination", () => {
  it("paginates when >50 positions exist", async () => {
    const positions = Array.from({ length: 51 }, (_, i) =>
      position(i + 1, `SYM${i + 1}`, { market_value: 1000 - i }),
    );
    mockedFetchPortfolio.mockResolvedValue(portfolioWith(positions));
    const user = userEvent.setup();
    renderPage();

    await screen.findByTestId("position-row-1");
    expect(screen.getAllByTestId(/^position-row-/).length).toBe(50);
    expect(screen.getByText(/Page 1 of 2/)).toBeInTheDocument();

    await user.click(screen.getByRole("button", { name: /Next →/ }));
    await waitFor(() => {
      expect(screen.getByText(/Page 2 of 2/)).toBeInTheDocument();
    });
    expect(screen.getAllByTestId(/^position-row-/).length).toBe(1);
  });

  it("clamps page back when search shrinks results below current page", async () => {
    const positions = Array.from({ length: 51 }, (_, i) =>
      position(i + 1, `SYM${i + 1}`, { market_value: 1000 - i }),
    );
    mockedFetchPortfolio.mockResolvedValue(portfolioWith(positions));
    const user = userEvent.setup();
    renderPage();

    await screen.findByTestId("position-row-1");
    await user.click(screen.getByRole("button", { name: /Next →/ }));
    await waitFor(() =>
      expect(screen.getByText(/Page 2 of 2/)).toBeInTheDocument(),
    );

    await user.type(screen.getByLabelText("Search positions"), "SYM50");
    await waitFor(() => {
      expect(screen.getByTestId("position-row-50")).toBeInTheDocument();
    });
    expect(screen.queryByRole("button", { name: /Next →/ })).not.toBeInTheDocument();
  });

  it("shows 'No positions match' when search filters to zero rows", async () => {
    mockedFetchPortfolio.mockResolvedValue(
      portfolioWith([position(7, "AAPL"), position(8, "MSFT")]),
    );
    const user = userEvent.setup();
    renderPage();

    await screen.findByTestId("position-row-7");
    await user.type(screen.getByLabelText("Search positions"), "ZZZZ");

    expect(
      screen.getByText(/No positions match your search/),
    ).toBeInTheDocument();
  });
});
