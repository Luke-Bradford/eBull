-- 528: operator-supplied external identity (#1280)
--
--   runtime_config.sec_user_agent_email — contact email the SEC fair-use
--       policy requires in every request's User-Agent. NULL until the setup
--       wizard stores it; Settings.sec_user_agent (env) is the headless
--       fallback.
--
--   OpenFIGI key — optional (paste-or-skip). It is a third-party API key, so
--       it lives in the encrypted broker_credentials store (provider
--       'openfigi', label 'openfigi_key', environment 'real'), not in a
--       plaintext runtime_config column. This migration only widens the
--       provider CHECK. OPENFIGI_API_KEY env stays the headless fallback.
--       runtime_config_audit records only 'set' / 'cleared' for the key.

BEGIN;

ALTER TABLE runtime_config
    ADD COLUMN IF NOT EXISTS sec_user_agent_email TEXT;

-- An earlier revision of this migration added a plaintext openfigi_api_key
-- column; drop it where that revision was applied.
ALTER TABLE runtime_config
    DROP COLUMN IF EXISTS openfigi_api_key;

ALTER TABLE broker_credentials
    DROP CONSTRAINT IF EXISTS broker_credentials_provider_check;
ALTER TABLE broker_credentials
    ADD CONSTRAINT broker_credentials_provider_check
    CHECK (provider IN ('etoro', 'openfigi'));

ALTER TABLE runtime_config_audit
    DROP CONSTRAINT IF EXISTS runtime_config_audit_field_check;
ALTER TABLE runtime_config_audit
    ADD CONSTRAINT runtime_config_audit_field_check
    CHECK (field IN ('enable_auto_trading', 'enable_live_trading',
                     'kill_switch', 'display_currency',
                     'llm_provider', 'llm_base_url', 'llm_model',
                     'llm_model_writer', 'llm_model_critic',
                     'sec_user_agent_email', 'openfigi_api_key'));

COMMIT;
