-- 526_def14a_holder_class_grain.sql
--
-- #2351 M3 — store Item 403 at its own grain: (holder, title of class), and the
-- per-instrument decision that binds a class line to the instrument that shows it.
--
-- 17 CFR 229.403 prescribes column 1 "Title of class"; amount and percent are figures of
-- that class. def14a_beneficial_holdings keeps one row per (accession, holder) — the
-- holder's first line — and fans it out to every sibling sharing the issuer CIK. So a
-- holder's other class lines had nowhere to go and a sibling could show another class's
-- count. The two tables here hold what the legacy row cannot:
--
--   def14a_item403_class_lines  entity-level (PK = accession, as sec-edgar §3.6): every
--                               class-grain line the M1 extractor locates in the body.
--   def14a_class_line_bodies    the cache key of the line store (body SHA-256, extractor version).
--   def14a_class_bindings       per instrument: only the decisions that change what the
--                               instrument shows (withhold / rebind). keep and confirmed
--                               are the absence of a row, i.e. the legacy exposure.
--
-- No published rule maps a proxy's class wording to a registered class; the binding is
-- ours, fixed by construction and frozen by rule_version (app/services/def14a_binding.py).
--
-- Spec: docs/proposals/ownership/2026-09-24-2351-def14a-class-grain-model.md (M3),
--       docs/proposals/ownership/2026-09-24-2351-m2-binding.md.

CREATE TABLE IF NOT EXISTS def14a_item403_class_lines (
    accession_number TEXT        NOT NULL,
    holder_name      TEXT        NOT NULL,
    table_ordinal    INTEGER     NOT NULL CHECK (table_ordinal >= 0),
    grid_row         INTEGER     NOT NULL CHECK (grid_row >= 0),
    -- A row holds several lines (one per class group): position among the holder's lines of
    -- that (table, row), in M1's output order.
    line_ordinal     INTEGER     NOT NULL CHECK (line_ordinal >= 0),
    holder_role      TEXT,
    continuation     BOOLEAN     NOT NULL,
    row_class_cells  TEXT[]      NOT NULL,
    section_label    TEXT,
    group_evidence   TEXT[]      NOT NULL,
    class_state      TEXT        NOT NULL CHECK (class_state IN ('labelled', 'unlabelled', 'conflict')),
    amount_cells     JSONB       NOT NULL,
    body_sha256      TEXT        NOT NULL CHECK (body_sha256 ~ '^[0-9a-f]{64}$'),
    rule_version     INTEGER     NOT NULL CHECK (rule_version > 0),
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (accession_number, holder_name, table_ordinal, grid_row, line_ordinal)
);

-- Which body (by SHA-256) and extractor version the stored lines were read from. A body
-- with no line, or one the extractor errored on, has no line row: this is its cache key.
CREATE TABLE IF NOT EXISTS def14a_class_line_bodies (
    accession_number  TEXT        PRIMARY KEY,
    body_sha256       TEXT        NOT NULL CHECK (body_sha256 ~ '^[0-9a-f]{64}$'),
    extractor_version INTEGER     NOT NULL CHECK (extractor_version > 0),
    line_count        INTEGER     NOT NULL CHECK (line_count >= 0),
    has_errors        BOOLEAN     NOT NULL,
    computed_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS def14a_class_bindings (
    instrument_id    BIGINT      NOT NULL REFERENCES instruments(instrument_id),
    accession_number TEXT        NOT NULL,
    holder_name      TEXT        NOT NULL,
    issuer_cik       TEXT        NOT NULL,
    outcome          TEXT        NOT NULL CHECK (outcome IN ('withhold', 'rebind')),
    reason           TEXT        NOT NULL,
    rebound_shares   NUMERIC(24, 4),
    rule_version     INTEGER     NOT NULL CHECK (rule_version > 0),
    cover_accession  TEXT,
    cover_title      TEXT,
    evidence         JSONB       NOT NULL,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (instrument_id, accession_number, holder_name),
    -- A rebind carries the figure it shows; a withhold carries none.
    CONSTRAINT def14a_class_bindings_shares_iff_rebind
        CHECK ((outcome = 'rebind') = (rebound_shares IS NOT NULL))
);

CREATE INDEX IF NOT EXISTS idx_def14a_class_bindings_accession
    ON def14a_class_bindings (accession_number);
