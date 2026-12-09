-- 541_drop_fundamentals_snapshot.sql
--
-- #541 (FMP removal stage 4): drop fundamentals_snapshot. Since #2008 its only writer was a write-through of one
-- derivation of financial_periods (_write_snapshots_from_periods); after sql/073 and sql/080 no FMP row can reach it.
-- Every reader now takes the same rows from financial_periods_ttm_history, a view that runs that derivation on read:
-- one row per normalized quarter anchor (as_of_date = period_end_date), its trailing four quarters summed under the
-- strict rules of financial_periods_ttm (sql/220).
--
-- instrument_valuation: sql/525's body with the legacy arm reading the view in place of the table. The legacy arm
-- applies only to an instrument with no complete financial_periods_ttm window; the view's latest row has the same
-- window, so its margins and fcf are NULL there exactly as the table's were. Output columns, order and types are
-- unchanged.
--
-- No rollback file: the table was derived data, rebuilt by re-normalising an instrument, and a dropped table is not
-- restored by a SQL file.

BEGIN;

CREATE OR REPLACE VIEW financial_periods_ttm_history AS
WITH quarters AS (
    -- One row per (instrument_id, period_end_date) BEFORE the trailing-4 window: fiscal-year-rekey duplicates (two
    -- period_type rows sharing one period end, #1914 class) would otherwise double-count a quarter and under-span the
    -- true four, producing a wrong TTM instead of the strict NULL. Latest-filed wins, as financial_periods_ttm does.
    SELECT DISTINCT ON (instrument_id, period_end_date) *
    FROM financial_periods
    WHERE period_type IN ('Q1','Q2','Q3','Q4')
      AND superseded_at IS NULL
      AND normalization_status = 'normalized'
    ORDER BY instrument_id, period_end_date, filed_date DESC NULLS LAST
),
q AS (
    SELECT
        instrument_id,
        period_end_date,
        COUNT(*)                 OVER w AS n_q,
        MIN(period_end_date)     OVER w AS win_start,
        SUM(revenue)             OVER w AS revenue_sum,
        COUNT(revenue)           OVER w AS revenue_cnt,
        SUM(gross_profit)        OVER w AS gross_profit_sum,
        COUNT(gross_profit)      OVER w AS gross_profit_cnt,
        SUM(operating_income)    OVER w AS operating_income_sum,
        COUNT(operating_income)  OVER w AS operating_income_cnt,
        SUM(operating_cf)        OVER w AS operating_cf_sum,
        COUNT(operating_cf)      OVER w AS operating_cf_cnt,
        SUM(capex)               OVER w AS capex_sum,
        SUM(eps_diluted)         OVER w AS eps_sum,
        COUNT(eps_diluted)       OVER w AS eps_cnt,
        cash,
        long_term_debt,
        short_term_debt,
        shares_outstanding,
        shareholders_equity
    FROM quarters
    WINDOW w AS (PARTITION BY instrument_id ORDER BY period_end_date ROWS BETWEEN 3 PRECEDING AND CURRENT ROW)
),
derived AS (
    SELECT
        instrument_id,
        period_end_date,
        CASE WHEN n_q = 4 AND (period_end_date - win_start) <= 330 AND revenue_cnt = 4
             THEN revenue_sum END AS revenue_ttm,
        CASE WHEN n_q = 4 AND (period_end_date - win_start) <= 330 AND gross_profit_cnt = 4
             THEN gross_profit_sum END AS gross_profit_ttm,
        CASE WHEN n_q = 4 AND (period_end_date - win_start) <= 330 AND operating_income_cnt = 4
             THEN operating_income_sum END AS operating_income_ttm,
        CASE WHEN n_q = 4 AND (period_end_date - win_start) <= 330 AND operating_cf_cnt = 4
             THEN operating_cf_sum END AS operating_cf_ttm,
        CASE WHEN n_q = 4 AND (period_end_date - win_start) <= 330
             THEN capex_sum END AS capex_ttm,
        CASE WHEN n_q = 4 AND (period_end_date - win_start) <= 330 AND eps_cnt = 4
             THEN eps_sum END AS eps_ttm,
        cash,
        CASE WHEN long_term_debt IS NOT NULL OR short_term_debt IS NOT NULL
             THEN COALESCE(long_term_debt, 0) + COALESCE(short_term_debt, 0)
        END AS debt,
        shares_outstanding,
        shareholders_equity
    FROM q
)
SELECT
    instrument_id,
    period_end_date AS as_of_date,
    revenue_ttm,
    (CASE WHEN revenue_ttm <> 0 THEN gross_profit_ttm / revenue_ttm END)::numeric(10,4) AS gross_margin,
    (CASE WHEN revenue_ttm <> 0 THEN operating_income_ttm / revenue_ttm END)::numeric(10,4) AS operating_margin,
    CASE WHEN operating_cf_ttm IS NOT NULL
         THEN operating_cf_ttm - ABS(COALESCE(capex_ttm, 0)) END AS fcf,
    cash,
    debt,
    CASE WHEN debt IS NOT NULL AND cash IS NOT NULL THEN debt - cash END AS net_debt,
    shares_outstanding,
    (CASE WHEN shares_outstanding > 0
          THEN shareholders_equity / shares_outstanding END)::numeric(20,4) AS book_value,
    eps_ttm AS eps
FROM derived;

COMMENT ON VIEW financial_periods_ttm_history IS
    '#541: one row per normalized quarter anchor (as_of_date = period_end_date), the trailing four quarters summed under '
    'the strict rules of financial_periods_ttm (4 adjacent quarters, span <= 330 days, statement-core flows present in '
    'all four, capex over present members). Replaces the fundamentals_snapshot write-through. Margins are rounded to '
    'numeric(10,4) as the table column was.';

CREATE OR REPLACE VIEW instrument_valuation AS
WITH dual_class AS (
    -- Curated dual-class instruments (sql/201).
    SELECT DISTINCT ei.instrument_id
    FROM external_identifiers ei
    JOIN instrument_class_shares_outstanding c
      ON c.source_cik = lpad(ei.identifier_value, 10, '0')
    WHERE ei.provider = 'sec'
      AND ei.identifier_type = 'cik'
      AND ei.is_primary = TRUE
),
fpi_adr AS (
    -- #1939: Rule 3b-4 FPI fingerprint ∪ the eToro ADR/ADS name marker (sql/237).
    SELECT instrument_id
    FROM coverage
    WHERE filings_status = 'fpi'
    UNION
    SELECT instrument_id
    FROM instruments
    WHERE company_name ~* '\y(ADR|ADS)\y'
),
ratio_known AS (
    -- #2117: curated ADS ratios, except curated multiclass (sql/241).
    SELECT instrument_id, ratio FROM ads_ratio
    WHERE instrument_id NOT IN (SELECT instrument_id FROM dual_class)
),
fpi_adr_suppress AS (
    SELECT instrument_id FROM fpi_adr
    EXCEPT
    SELECT instrument_id FROM ratio_known
),
priced AS NOT MATERIALIZED (
    -- #1857 freshest-price rule and sql/236's per-id shape, unchanged from sql/241 (read its comment there:
    -- NOT MATERIALIZED is load-bearing). #3850 adds the latest positive close's date.
    SELECT
        ids.instrument_id,
        CASE WHEN w.use_quote THEN q.price     ELSE pd.close                    END AS price,
        (CASE WHEN w.use_quote THEN q.price    ELSE pd.close                    END)
            / COALESCE(rk.ratio, 1)                                                 AS metric_price,
        CASE WHEN w.use_quote THEN q.quoted_at ELSE pd.price_date::timestamptz  END AS quoted_at,
        pd.price_date                                                               AS latest_close
    FROM (
        SELECT instrument_id FROM quotes
        UNION
        SELECT instrument_id FROM price_daily
    ) ids
    LEFT JOIN (
        SELECT instrument_id,
               COALESCE(
                   NULLIF(GREATEST(last, 0), 0),
                   CASE WHEN bid > 0 AND ask > 0 THEN (bid + ask) / 2 END
               )                    AS price,
               quoted_at
        FROM quotes
    ) q USING (instrument_id)
    LEFT JOIN LATERAL (
        SELECT p.close, p.price_date
        FROM price_daily p
        WHERE p.instrument_id = ids.instrument_id
          AND p.close > 0
        ORDER BY p.price_date DESC
        LIMIT 1
    ) pd ON TRUE
    LEFT JOIN ratio_known rk ON rk.instrument_id = ids.instrument_id
    CROSS JOIN LATERAL (
        SELECT q.price IS NOT NULL
               AND (pd.price_date IS NULL
                    OR (q.quoted_at AT TIME ZONE 'UTC')::date >= pd.price_date)
               AS use_quote
    ) w
),
new_pipeline AS (
    -- Complete-TTM arm. The count-based columns are computed in the final SELECT over the PIT cap.
    SELECT
        p.instrument_id,
        p.price,
        p.quoted_at,
        p.latest_close,
        ttm.revenue_ttm,
        ttm.net_income_ttm,
        ttm.operating_income_ttm,
        ttm.gross_profit_ttm,
        ttm.depreciation_amort_ttm,
        ttm.operating_cf_ttm,
        ttm.capex_ttm,
        ttm.dps_declared_ttm,
        ttm.is_complete_ttm,
        ttm.eps_diluted_ttm,
        ttm.total_assets,
        ttm.total_liabilities,
        ttm.shareholders_equity,
        ttm.cash,
        ttm.long_term_debt,
        ttm.short_term_debt,
        ttm.shares_outstanding,
        -- #3903 (sql/509): P/B's equity and the end of the period that supplied it (#3919, sql/512), both arms; emitted
        -- by neither. #3921 (sql/524): the equity is JKP's be_x (financial_periods_ttm.book_equity).
        ttm.book_equity AS pb_equity,
        ttm.shareholders_equity_end AS pb_equity_end,
        CASE WHEN ttm.shareholders_equity > 0
             THEN (COALESCE(ttm.long_term_debt, 0) + COALESCE(ttm.short_term_debt, 0))
                  / ttm.shareholders_equity
        END AS debt_equity_ratio,
        CASE WHEN ttm.revenue_ttm > 0
             THEN ttm.net_income_ttm / ttm.revenue_ttm
        END AS net_margin,
        CASE WHEN ttm.revenue_ttm > 0
             THEN ttm.gross_profit_ttm / ttm.revenue_ttm
        END AS gross_margin,
        CASE WHEN ttm.revenue_ttm > 0
             THEN ttm.operating_income_ttm / ttm.revenue_ttm
        END AS operating_margin,
        CASE WHEN ttm.total_assets > 0
             THEN ttm.net_income_ttm / ttm.total_assets
        END AS roa,
        -- #3921 (sql/524): JKP ni_be divides by be_x (accounting_chars.sas:729).
        CASE WHEN ttm.book_equity > 0
             THEN ttm.net_income_ttm / ttm.book_equity
        END AS roe,
        ttm.dividends_paid_ttm_observed,
        ttm.operating_income_ttm + COALESCE(ttm.depreciation_amort_ttm, 0) AS ebitda_ttm,
        ttm.operating_cf_ttm - ABS(COALESCE(ttm.capex_ttm, 0)) AS fcf_ttm,
        -- #3913 (sql/522): P/E's numerator; emitted by neither arm.
        ttm.ni_star_ttm,
        -- #3920 (sql/525): the end of the period the flow columns come from; emitted by neither arm.
        ttm.ttm_end AS flow_end
    FROM priced p
    JOIN financial_periods_ttm ttm USING (instrument_id)
    WHERE ttm.is_complete_ttm = TRUE
),
legacy AS (
    -- Legacy arm (sql/241). is_complete_ttm is NULL here, which the final SELECT reads as the arm.
    SELECT
        p.instrument_id,
        p.price,
        p.quoted_at,
        p.latest_close,
        NULL::numeric AS revenue_ttm,
        NULL::numeric AS net_income_ttm,
        NULL::numeric AS operating_income_ttm,
        NULL::numeric AS gross_profit_ttm,
        NULL::numeric AS depreciation_amort_ttm,
        NULL::numeric AS operating_cf_ttm,
        NULL::numeric AS capex_ttm,
        NULL::numeric AS dps_declared_ttm,
        NULL::boolean AS is_complete_ttm,
        NULL::numeric AS eps_diluted_ttm,
        NULL::numeric AS total_assets,
        NULL::numeric AS total_liabilities,
        NULL::numeric AS shareholders_equity,
        fs.cash,
        fs.debt AS long_term_debt,
        NULL::numeric AS short_term_debt,
        fs.shares_outstanding,
        -- #3903 (sql/509): the selected stored equity (#3919, sql/512), the column the complete arm divides by; the
        -- snapshot's per-share book value is not read for P/B. An incomplete window still carries its stock items.
        -- #3921 (sql/524): JKP's be_x, as in the complete arm.
        ttm.book_equity AS pb_equity,
        ttm.shareholders_equity_end AS pb_equity_end,
        CASE WHEN fs.book_value > 0 AND fs.shares_outstanding > 0
             THEN fs.debt / (fs.book_value * fs.shares_outstanding)
        END AS debt_equity_ratio,
        NULL::numeric AS net_margin,
        fs.gross_margin,
        fs.operating_margin,
        NULL::numeric AS roa,
        NULL::numeric AS roe,
        NULL::numeric AS dividends_paid_ttm_observed,
        NULL::numeric AS ebitda_ttm,
        fs.fcf AS fcf_ttm,
        NULL::numeric AS ni_star_ttm,
        -- #3920 (sql/525): the latest quarter's period end (financial_periods_ttm_history.as_of_date), the end of the
        -- period fcf_ttm comes from.
        fs.as_of_date AS flow_end
    FROM priced p
    JOIN LATERAL (
        SELECT *
        FROM financial_periods_ttm_history fs0
        WHERE fs0.instrument_id = p.instrument_id
        ORDER BY fs0.as_of_date DESC
        LIMIT 1
    ) fs ON TRUE
    LEFT JOIN financial_periods_ttm ttm ON ttm.instrument_id = p.instrument_id
    WHERE NOT EXISTS (
        SELECT 1 FROM financial_periods_ttm ttm
        WHERE ttm.instrument_id = p.instrument_id
          AND ttm.is_complete_ttm = TRUE
    )
)
SELECT
    v.instrument_id,
    v.price              AS current_price,
    v.quoted_at          AS price_as_of,
    v.revenue_ttm,
    v.net_income_ttm,
    v.operating_income_ttm,
    v.gross_profit_ttm,
    v.depreciation_amort_ttm,
    v.operating_cf_ttm,
    v.capex_ttm,
    v.dps_declared_ttm,
    v.is_complete_ttm,
    v.total_assets,
    v.total_liabilities,
    v.shareholders_equity,
    v.cash,
    v.long_term_debt,
    v.short_term_debt,
    v.shares_outstanding,
    mc.market_cap_live,
    CASE WHEN v.is_complete_ttm
         THEN gc.cap + COALESCE(v.long_term_debt, 0) + COALESCE(v.short_term_debt, 0)
              - COALESCE(v.cash, 0)
    END AS enterprise_value,
    -- #3903: count-based, NULL with market_cap_reason; the legacy arm has no earnings total.
    -- #3913 (sql/522): the numerator is JKP's NI* (financial_periods_ttm.ni_star_ttm), no longer TTM NetIncomeLoss.
    CASE WHEN v.is_complete_ttm AND v.ni_star_ttm > 0 AND v.ni_star_ttm < 'Infinity'
         THEN gc.cap / v.ni_star_ttm
    END AS pe_ratio,
    -- #3903 (sql/509): count-based in both arms, NULL with market_cap_reason; the equity usable through the month-end 18
    -- months after the end of the period that supplied it (JKP max_data_lag), and the cap in USD, the equity's unit.
    -- #3919 (sql/512) removes sql/509 Amendment 1's later-period refusal: the selected equity is the latest row of its
    -- own series, and a later row of the other series either lacks equity or is an unusable annual row.
    CASE WHEN v.pb_equity > 0 AND v.pb_equity < 'Infinity'
              AND ses.session <= (date_trunc('month', v.pb_equity_end + interval '18 months')
                                  + interval '1 month - 1 day')::date
              AND ic.currency = 'USD'
         THEN mc.market_cap_live / v.pb_equity
    END AS pb_ratio,
    CASE WHEN v.is_complete_ttm AND v.revenue_ttm > 0 THEN gc.cap / v.revenue_ttm END AS price_sales,
    CASE WHEN v.fcf_ttm > 0 THEN gc.cap / v.fcf_ttm END AS p_fcf_ratio,
    CASE WHEN gc.cap > 0 THEN v.fcf_ttm / gc.cap END AS fcf_yield,
    v.debt_equity_ratio,
    CASE WHEN v.is_complete_ttm AND v.revenue_ttm > 0
         THEN (gc.cap + COALESCE(v.long_term_debt, 0) + COALESCE(v.short_term_debt, 0)
               - COALESCE(v.cash, 0)) / v.revenue_ttm
    END AS ev_revenue,
    CASE WHEN v.is_complete_ttm AND v.ebitda_ttm > 0
         THEN (gc.cap + COALESCE(v.long_term_debt, 0) + COALESCE(v.short_term_debt, 0)
               - COALESCE(v.cash, 0)) / v.ebitda_ttm
    END AS ev_ebitda,
    v.net_margin,
    v.gross_margin,
    v.operating_margin,
    -- #3920 (sql/525): usable through the month-end 18 months after the end of the period they come from (JKP
    -- max_data_lag), as pb_ratio; ROE's equity may come from a later FY row (sql/512), so both ends bound it. No cap
    -- enters, so no currency guard.
    CASE WHEN ses.session <= (date_trunc('month', v.flow_end + interval '18 months')
                             + interval '1 month - 1 day')::date
         THEN v.roa
    END AS roa,
    CASE WHEN ses.session <= (date_trunc('month', v.flow_end + interval '18 months')
                             + interval '1 month - 1 day')::date
              AND ses.session <= (date_trunc('month', v.pb_equity_end + interval '18 months')
                                  + interval '1 month - 1 day')::date
         THEN v.roe
    END AS roe,
    -- forward_pe always NULL: source dropped in sql/080; kept for shape compatibility.
    NULL::numeric AS forward_pe,
    -- #3903: count-based, NULL with market_cap_reason (which subsumes sql/506's FPI suppression here).
    CASE WHEN v.is_complete_ttm AND v.dividends_paid_ttm_observed < 'Infinity' AND gc.cap > 0
         THEN v.dividends_paid_ttm_observed / gc.cap * 100
    END AS dividend_yield,
    v.ebitda_ttm,
    v.fcf_ttm,
    ses.session,
    pit.close AS valuation_price,
    fr.market_cap_reason,
    CASE WHEN pit.instrument_id IS NOT NULL THEN to_jsonb(pit) END AS market_cap_pit
FROM (
    SELECT * FROM new_pipeline
    UNION ALL
    SELECT * FROM legacy
) v
LEFT JOIN dual_class dc USING (instrument_id)
LEFT JOIN fpi_adr_suppress fpi USING (instrument_id)
LEFT JOIN ads_ratio ar USING (instrument_id)
LEFT JOIN instruments ic USING (instrument_id)
-- The frontier: one build writes one bars_through per instrument (the last bar in its snapshot), so any step
-- carries it; the latest step is one index probe. #3923 (sql/513): its build_id names the active build, because a
-- build replaces every step and writes its build row in one transaction; that build's date is one primary-key probe
-- inside this lateral.
LEFT JOIN LATERAL (
    SELECT s.bars_through AS frontier,
           (SELECT b.build_date FROM market_cap_pit_builds b WHERE b.build_id = s.build_id) AS build_date
    FROM instrument_share_count_pit s
    WHERE s.instrument_id = v.instrument_id
    ORDER BY s.valid_from DESC
    LIMIT 1
) fb ON TRUE
-- The latest positive close on or before the frontier; probed only when the frontier is behind the latest close.
CROSS JOIN LATERAL (
    SELECT CASE
               WHEN fb.frontier IS NULL OR fb.frontier >= v.latest_close THEN v.latest_close
               ELSE COALESCE(
                   (SELECT p.price_date
                    FROM price_daily p
                    WHERE p.instrument_id = v.instrument_id
                      AND p.close > 0
                      AND p.price_date <= fb.frontier
                    ORDER BY p.price_date DESC
                    LIMIT 1),
                   v.latest_close
               )
           END AS session
) ses
-- Steps never overlap within an instrument, so at most one PIT row matches.
LEFT JOIN LATERAL (
    SELECT m.*
    FROM instrument_market_cap_pit m
    WHERE m.instrument_id = v.instrument_id
      AND m.price_date = ses.session
) pit ON TRUE
CROSS JOIN LATERAL (
    SELECT CASE
               WHEN dc.instrument_id IS NOT NULL THEN 'dual_class'
               WHEN ar.instrument_id IS NOT NULL THEN 'ads_ratio'
               WHEN fpi.instrument_id IS NOT NULL THEN 'fpi_adr'
               WHEN pit.instrument_id IS NULL THEN 'no_pit_row'
               WHEN pit.reason IS NOT NULL THEN pit.reason
               -- #3923 (sql/513): a cap that would otherwise publish is refused when its session is a calendar month
               -- or more before the active build's date (spec Amendment 2, the rolling form of JKP's monthly me).
               -- pit.price_date is the session here (pit is matched on it); reading ses.session instead inlines its
               -- CASE and subplan into every count-based column, which lifts the plan's cost over jit_above_cost.
               WHEN pit.price_date <= (fb.build_date - interval '1 month')::date THEN 'session_stale'
           END AS market_cap_reason
) fr
CROSS JOIN LATERAL (
    SELECT CASE WHEN fr.market_cap_reason IS NULL THEN pit.market_cap::numeric END AS market_cap_live
) mc
-- #3920 (sql/525): the cap a flow column is set against: the trading currency is USD, the flows' unit, and the session
-- is on or before the month-end 18 months after the flows' period end (JKP max_data_lag, accounting_chars.sas:1075,
-- main.sas:92-93), the guards pb_ratio has carried since sql/509. pit.price_date is the session wherever
-- market_cap_live is not NULL; it is read instead of ses.session for sql/513's plan-cost reason above.
CROSS JOIN LATERAL (
    SELECT CASE WHEN ic.currency = 'USD'
                     AND pit.price_date <= (date_trunc('month', v.flow_end + interval '18 months')
                                            + interval '1 month - 1 day')::date
                THEN mc.market_cap_live
           END AS cap
) gc;

COMMENT ON VIEW instrument_valuation IS
    '#3850/#3903/#3913/#3920/#3921: count-based columns (pe_ratio = market cap / TTM NI*, '
    'financial_periods_ttm.ni_star_ttm; dividend_yield = TTM cash dividends paid from four observed members / market '
    'cap; pb_ratio = market cap / the selected book equity (JKP be_x, financial_periods_ttm.book_equity, #3921) in both '
    'arms; price_sales, p_fcf_ratio, fcf_yield, enterprise_value, ev_revenue, ev_ebitda) are priced on the #3841 PIT '
    'market cap at the session (latest positive close on or before the active PIT build''s frontier), NULL with '
    'market_cap_reason when refused; #3923: session_stale when the session is on or before the active build''s '
    'build_date minus one calendar month. Each is USD only and NULL past the month-end 18 months after its accounting '
    'period end (pb_ratio: shareholders_equity_end; the rest: the TTM window end, or the legacy arm''s latest quarter end '
    'as_of_date); roe and roa carry the same bound, with no currency guard.';

-- Equivalence report before the drop: compare the view with the table on every (instrument_id, as_of_date) the table
-- holds. Any absent or differing row aborts the migration (the transaction rolls back, so the table survives) rather
-- than dropping data the view does not reproduce. A clean run logs the counts in the migration log.
DO $$
DECLARE
    n_table   bigint;
    n_missing bigint;
    n_differ  bigint;
BEGIN
    IF to_regclass('fundamentals_snapshot') IS NULL THEN
        RETURN;
    END IF;
    SELECT COUNT(*) INTO n_table FROM fundamentals_snapshot;
    SELECT COUNT(*) INTO n_missing
    FROM fundamentals_snapshot s
    WHERE NOT EXISTS (
        SELECT 1 FROM financial_periods_ttm_history h
        WHERE h.instrument_id = s.instrument_id AND h.as_of_date = s.as_of_date
    );
    SELECT COUNT(*) INTO n_differ
    FROM fundamentals_snapshot s
    JOIN financial_periods_ttm_history h
      ON h.instrument_id = s.instrument_id AND h.as_of_date = s.as_of_date
    -- The table columns are NUMERIC(20,4) / NUMERIC(10,4); the view returns unrounded values, so round to the
    -- table's scale first or every fractional row would count as a difference.
    WHERE (ROUND(h.revenue_ttm, 4), ROUND(h.gross_margin, 4), ROUND(h.operating_margin, 4), ROUND(h.fcf, 4),
           ROUND(h.cash, 4), ROUND(h.debt, 4), ROUND(h.net_debt, 4), ROUND(h.shares_outstanding, 4),
           ROUND(h.book_value, 4), ROUND(h.eps, 4))
          IS DISTINCT FROM
          (s.revenue_ttm, s.gross_margin, s.operating_margin, s.fcf, s.cash, s.debt, s.net_debt,
           s.shares_outstanding, s.book_value, s.eps);
    IF n_missing > 0 OR n_differ > 0 THEN
        RAISE EXCEPTION '#541 fundamentals_snapshot drop refused: % table rows, % absent from financial_periods_ttm_history, % differing',
            n_table, n_missing, n_differ;
    END IF;
    RAISE NOTICE '#541 fundamentals_snapshot drop: % table rows, % absent from financial_periods_ttm_history, % differing',
        n_table, n_missing, n_differ;
END
$$;

DROP TABLE IF EXISTS fundamentals_snapshot;

COMMIT;
