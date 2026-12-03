-- 528: operator-supplied external identity on the runtime_config singleton (#1280)
--
--   sec_user_agent_email — contact email the SEC fair-use policy requires in
--                          every request's User-Agent. NULL until the setup
--                          wizard stores it; Settings.sec_user_agent (env)
--                          is the headless fallback.
--   openfigi_api_key     — optional OpenFIGI key (paste-or-skip). NULL =
--                          unkeyed tier; OPENFIGI_API_KEY env is the headless
--                          fallback. runtime_config_audit records only
--                          'set' / 'cleared' for this field, never the value.

BEGIN;

ALTER TABLE runtime_config
    ADD COLUMN IF NOT EXISTS sec_user_agent_email TEXT,
    ADD COLUMN IF NOT EXISTS openfigi_api_key     TEXT;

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
