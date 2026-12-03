# Onboarding: first-run setup wizard

After you create the operator account, the app walks through three
credential steps, in this order. Nothing else in the app is reachable
until the mandatory ones are done.

| # | Step | Required | Where it is stored | Headless fallback |
|---|------|----------|--------------------|-------------------|
| a | eToro API key + user key | Yes | `broker_credentials` (encrypted) | none |
| b | SEC contact email | Yes | `runtime_config.sec_user_agent_email` | `SEC_USER_AGENT` / `EBULL_SEC_USER_AGENT` in `.env` |
| c | OpenFIGI API key | No (skip) | `runtime_config.openfigi_api_key` | `OPENFIGI_API_KEY` / `EBULL_OPENFIGI_API_KEY` in `.env` |

## b. SEC contact email (mandatory)

SEC's fair-use policy (<https://www.sec.gov/os/accessing-edgar-data>)
requires a real contact email in every request's `User-Agent`. The code
default `eBull dev@example.com` is a placeholder: a bootstrap run
refuses to start while it is in place, with HTTP 409
`sec_user_agent_not_configured` and the action to take.

- Wizard: `/setup/data-sources` stores the email; the app sends
  `eBull <your email>` to sec.gov. Addresses on `example.com`,
  `example.org`, `example.net`, `localhost` and `.invalid`/`.test`
  domains are rejected.
- Headless: set `SEC_USER_AGENT="eBull you@yourdomain.com"` in `.env`
  and restart. The stored (wizard) value wins when both exist.

## c. OpenFIGI API key (optional)

Free key from <https://www.openfigi.com/api>. It only changes speed:
unkeyed the CUSIP sweep runs at 250 mappings/min (about 48 minutes on a
12k backlog); keyed it runs at 25,000/min (about 5 minutes).

- Wizard: paste the key, or press **Skip** to bootstrap unkeyed. The
  existing dashboard nudge still offers it later.
- Headless: `OPENFIGI_API_KEY=` in `.env`. The stored value wins.
- The key is never shown again or written to the audit log in the
  clear (`runtime_config_audit` records only `set` / `cleared`).

Long-running jobs processes pick up a value saved in the wizard when the
next bootstrap run starts; restart the jobs process for other jobs.
