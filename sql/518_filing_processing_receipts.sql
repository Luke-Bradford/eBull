-- 518_filing_processing_receipts.sql
--
-- #2774: processing receipts for raw filing bodies. Spec: docs/specs/etl/2026-11-27-2774-process-then-compact.md § 3.
--
-- One append-only row per receipt. A receipt binds the exact input bytes (payload_sha256), the extraction contract
-- that read them (contract_version: parser version + receipt revision), the outcome and a census + digest of the
-- typed outputs. The CURRENT receipt is the latest row per (provider, accession_number, document_kind); there is no
-- second "is current" flag. Compaction state is not stored here: it stays on filing_raw_documents
-- (payload_swept_at, payload_sha256). No FK to filing_raw_documents, so a receipt outlives a re-fetch of its body.

CREATE TABLE IF NOT EXISTS filing_processing_receipts (
    receipt_id       BIGSERIAL   PRIMARY KEY,
    provider         TEXT        NOT NULL,
    accession_number TEXT        NOT NULL,
    document_kind    TEXT        NOT NULL,
    payload_sha256   TEXT        NOT NULL CHECK (payload_sha256 ~ '^[0-9a-f]{64}$'),
    contract_version TEXT        NOT NULL,
    state            TEXT        NOT NULL CHECK (state IN ('started', 'completed', 'failed', 'deferred')),
    output_census    JSONB       NOT NULL DEFAULT '{}'::jsonb,
    output_digest    TEXT        CHECK (output_digest IS NULL OR output_digest ~ '^[0-9a-f]{64}$'),
    detail           TEXT,
    recorded_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT filing_processing_receipts_completed_has_digest
        CHECK (state <> 'completed' OR output_digest IS NOT NULL)
);

-- The current-receipt lookup: latest receipt_id per (provider, accession, kind).
CREATE INDEX IF NOT EXISTS filing_processing_receipts_identity_idx
    ON filing_processing_receipts (provider, accession_number, document_kind, receipt_id DESC);

COMMENT ON TABLE filing_processing_receipts IS
    '#2774: append-only processing receipts for raw filing bodies. Current receipt = latest receipt_id per '
    '(provider, accession_number, document_kind). A body may be compacted only under a current completed receipt '
    'whose census and digest still match the live typed outputs. Spec: docs/specs/etl/2026-11-27-2774-process-then-compact.md.';
