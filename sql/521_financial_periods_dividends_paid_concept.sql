-- 521_financial_periods_dividends_paid_concept.sql
--
-- #3916: concept provenance for `dividends_paid`. The normaliser reads `PaymentsOfDividendsCommonStock` first;
-- `PaymentsOfDividends` (us-gaap: dividends "to common shareholders, preferred shareholders and noncontrolling
-- interests") and `PaymentsOfOrdinaryDividends` are last resorts. `dividends_paid_concept` names the us-gaap concept
-- each stored member was read from, so a reader can refuse a generic-concept member. A Q4 derived as
-- FY − Q1 − Q2 − Q3 records the lowest-priority concept among its four operands.
--
-- Nullable with no default, so each ALTER is a catalogue change only. NULL means the member is NULL or was stored
-- before this migration; the next re-normalise (sec_rebuild, DELETE-then-INSERT per instrument) writes it. No view
-- changes: views over these tables name their columns at creation, so none gains or loses one.

SET lock_timeout = '5s';

ALTER TABLE financial_periods_raw ADD COLUMN IF NOT EXISTS dividends_paid_concept TEXT;
ALTER TABLE financial_periods ADD COLUMN IF NOT EXISTS dividends_paid_concept TEXT;

COMMENT ON COLUMN financial_periods_raw.dividends_paid_concept IS
    'us-gaap concept dividends_paid was read from; a derived Q4 records its weakest operand''s concept (#3916).';
COMMENT ON COLUMN financial_periods.dividends_paid_concept IS
    'us-gaap concept dividends_paid was read from; a derived Q4 records its weakest operand''s concept. NULL when '
    'dividends_paid is NULL or the row predates its re-normalise (#3916).';

RESET lock_timeout;
