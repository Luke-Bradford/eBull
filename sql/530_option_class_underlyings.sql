-- 530_option_class_underlyings.sql
--
-- #2419 — recover a 13F row that cites an Official-List CALL/PUT class
-- identifier to the UNDERLYING instrument (Form 13F Special Instruction
-- 10: Columns 1-5 are given in terms of the underlying, PUT/CALL in
-- Column 5; see sql/274_unresolved_13f_option_pseudo_cusip.sql).
--
-- ## Derivation rule — by construction from SEC's own list, NOT a
-- ## published formulation
--
-- An option class C (list description exactly CALL or PUT) maps to the
-- underlying U iff EXACTLY ONE non-option Official-List row has
-- U[1:6] = C[1:6] and U[9] = C[9]. Zero or 2+ candidates: no mapping
-- (fail closed). The rule is frozen by tests/test_option_class_underlying_2419.py.
--
-- ``option_class_underlyings`` stores only DERIVED pairs. ``disputed``
-- is set when a later list derives a different underlying (or kind) for
-- the same class; a disputed row is never used. The option CUSIP is
-- never written to ``external_identifiers``: the instrument is found
-- through the UNDERLYING's own mapping at read time.
--
-- ## Status
--
-- ``resolved_via_option_class`` is the sweep verdict for a pending
-- legacy row promoted by ``sweep_option_class_unresolved``. DROP + re-ADD
-- (same pattern as sql/274); the new value set is a strict superset.

BEGIN;

CREATE TABLE IF NOT EXISTS option_class_underlyings (
    option_cusip     TEXT PRIMARY KEY,
    underlying_cusip TEXT NOT NULL,
    put_call         TEXT NOT NULL CHECK (put_call IN ('CALL', 'PUT')),
    list_year        INTEGER NOT NULL,
    list_quarter     INTEGER NOT NULL CHECK (list_quarter BETWEEN 1 AND 4),
    disputed         BOOLEAN NOT NULL DEFAULT FALSE,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS option_class_underlyings_underlying_idx
    ON option_class_underlyings (underlying_cusip);

ALTER TABLE unresolved_13f_cusips
    DROP CONSTRAINT IF EXISTS unresolved_13f_cusips_resolution_status_check;

ALTER TABLE unresolved_13f_cusips
    ADD CONSTRAINT unresolved_13f_cusips_resolution_status_check
    CHECK (resolution_status IS NULL OR resolution_status IN (
        'unresolvable',
        'ambiguous',
        'conflict',
        'manual_review',
        'resolved_via_extid',
        'resolved_via_openfigi',
        'openfigi_unknown',
        'openfigi_no_instrument',
        'openfigi_invalid_identifier',
        'option_pseudo_cusip',
        'resolved_via_option_class'
    ));

COMMIT;
