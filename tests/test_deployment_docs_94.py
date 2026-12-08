"""Contract for the server deployment guide (#94).

The guide is only worth having if a reader can follow it cold, so these
tests pin the parts that rot silently: every variable in
``docs/deploy/.env.server.example`` is one the app actually reads, the
production units never carry a dev-loop flag, the Postgres image is
pinned, and the files the guide tells the operator to copy exist.
"""

from __future__ import annotations

import re
from pathlib import Path

from app.config import Settings

REPO_ROOT = Path(__file__).resolve().parents[1]
DOC = REPO_ROOT / "docs" / "deployment.md"
DEPLOY_DIR = REPO_ROOT / "docs" / "deploy"
ENV_SERVER = DEPLOY_DIR / ".env.server.example"
COMPOSE = DEPLOY_DIR / "docker-compose.prod.yml"
UNITS = [DEPLOY_DIR / "ebull-api.service", DEPLOY_DIR / "ebull-jobs.service"]
CADDYFILE = DEPLOY_DIR / "Caddyfile"

# Names read by something other than ``Settings``: docker compose
# interpolation, or ``os.environ`` directly.
NON_SETTINGS_NAMES = {"POSTGRES_DB", "POSTGRES_USER", "POSTGRES_PASSWORD", "EBULL_DATA_DIR"}

# Operator-facing facts the guide must cover (ticket scope), as headings.
REQUIRED_HEADINGS = [
    "Runtime topology",
    "Configuration",
    "First-time bring-up",
    "Routine redeploy",
    "Health checks",
    "Logs",
    "Backup and restore",
    "Stopping",
    "Rolling back",
    "Resource",
]


def _env_keys() -> list[str]:
    text = ENV_SERVER.read_text()
    return re.findall(r"^\s*(?:#\s*)?([A-Z][A-Z0-9_]*)=", text, re.MULTILINE)


def _active_env() -> dict[str, str]:
    out: dict[str, str] = {}
    for line in ENV_SERVER.read_text().splitlines():
        m = re.match(r"^([A-Z][A-Z0-9_]*)=(.*)$", line)
        if m:
            out[m.group(1)] = m.group(2)
    return out


def _accepted_env_names() -> set[str]:
    names: set[str] = set()
    for info in Settings.model_fields.values():
        alias = info.validation_alias
        choices = getattr(alias, "choices", None)
        if choices:
            names |= {str(c) for c in choices}
    return names


def test_guide_exists_with_every_required_section() -> None:
    text = DOC.read_text()
    headings = [ln.lstrip("#").strip() for ln in text.splitlines() if ln.startswith("#")]
    missing = [h for h in REQUIRED_HEADINGS if not any(h.lower() in x.lower() for x in headings)]
    assert not missing, f"docs/deployment.md has no heading for: {missing}"


def test_guide_references_only_files_that_exist() -> None:
    text = DOC.read_text()
    refs = set(re.findall(r"docs/deploy/[\w.\-]+", text))
    assert refs, "the guide should point at the checked-in deploy files"
    missing = sorted(r for r in refs if not (REPO_ROOT / r).exists())
    assert not missing, f"guide references files that do not exist: {missing}"
    for required in [COMPOSE, ENV_SERVER, CADDYFILE, *UNITS]:
        assert required.relative_to(REPO_ROOT).as_posix() in text, f"guide never mentions {required.name}"


def test_operator_wiki_links_the_guide() -> None:
    assert "deployment.md" in (REPO_ROOT / "docs" / "wiki" / "README.md").read_text()


def test_env_server_example_only_documents_variables_the_app_reads() -> None:
    accepted = _accepted_env_names() | NON_SETTINGS_NAMES
    unknown = sorted({k for k in _env_keys() if k not in accepted})
    assert not unknown, f".env.server.example documents variables nothing reads: {unknown}"


def test_env_server_example_sets_the_production_critical_values() -> None:
    env = _active_env()
    assert env.get("APP_ENV") not in (None, "dev", "test", "local"), "APP_ENV must be production-like"
    assert env.get("EBULL_HOST") == "127.0.0.1", "the API stays loopback; Caddy is the only public listener"
    assert env.get("EBULL_SESSION_COOKIE_SECURE") == "true"
    for key in ("DATABASE_URL", "POSTGRES_PASSWORD", "EBULL_DATA_DIR", "EBULL_BOOTSTRAP_TOKEN"):
        assert key in env, f"{key} must be listed in .env.server.example"
    assert env["POSTGRES_PASSWORD"] != "postgres", "no default database password in the server example"


def test_compose_pins_postgres_and_persists_data() -> None:
    text = COMPOSE.read_text()
    image = re.search(r"^\s*image:\s*(postgres:\S+)", text, re.MULTILINE)
    assert image, "postgres image missing"
    assert re.fullmatch(r"postgres:\d+\.\d+(-[\w.]+)?", image.group(1)), f"pin a minor version, got {image.group(1)}"
    assert re.search(r"^volumes:\s*\n\s+ebull_pgdata:", text, re.MULTILINE), "named volume required"
    assert "ebull_pgdata:/var/lib/postgresql/data" in text
    assert "max_locks_per_transaction=1024" in text, "the #1187 boot guard hard-fails below 1024"
    ports = re.findall(r"^\s*-\s*\"([^\"]*:\d+:\d+)\"", text, re.MULTILINE)
    assert all(p.startswith("127.0.0.1:") for p in ports), f"postgres must not publish beyond loopback: {ports}"
    assert re.search(r"^\s*restart: on-failure", text, re.MULTILINE)
    assert not re.search(r"^\s*restart: unless-stopped", text, re.MULTILINE)


def _exec_start(unit: Path) -> str:
    match = re.search(r"^ExecStart=(.*)$", unit.read_text(), re.MULTILINE)
    assert match, f"{unit.name} has no ExecStart"
    return match.group(1)


def test_units_are_production_shaped() -> None:
    for unit in UNITS:
        text = unit.read_text()
        assert "--reload" not in _exec_start(unit), f"{unit.name} carries a dev-loop flag"
        assert "dev_reload" not in _exec_start(unit), f"{unit.name} must not use the dev auto-reload supervisor"
        assert "EnvironmentFile=" in text
        assert "Restart=always" in text
    api = _exec_start(UNITS[0])
    assert "app.main:app" in api
    assert "--workers" not in api, "one process: the API holds in-process state (quote bus, listeners)"
    assert "--host 127.0.0.1" in api
    assert "--proxy-headers" in api
    assert "-m app.jobs" in _exec_start(UNITS[1])
    jobs = UNITS[1].read_text()
    assert re.search(r"TimeoutStopSec=\d{3,}", jobs), "the jobs drain runs past two minutes"


def test_caddy_strips_api_prefix_and_serves_dist() -> None:
    text = CADDYFILE.read_text()
    assert "handle_path /api/*" in text, "frontend calls /api/<router>; the backend mounts bare paths"
    assert "reverse_proxy 127.0.0.1:8000" in text
    assert "frontend/dist" in text
    assert "try_files" in text, "SPA fallback to index.html"


def test_units_wait_for_postgres_instead_of_requiring_docker() -> None:
    for unit in UNITS:
        text = unit.read_text()
        assert "Requires=docker.service" not in text, "orders against the daemon, not the Postgres container"
        assert "ExecStartPre=" in text and "DATABASE_URL" in text, f"{unit.name} must wait for the database"


def test_restore_connects_to_the_maintenance_database() -> None:
    doc = DOC.read_text()
    drop = next(line for line in doc.splitlines() if "DROP DATABASE" in line)
    assert "-d postgres" in drop, "psql defaults to the database being dropped"


def test_rollback_target_is_written_only_after_a_verified_deploy() -> None:
    doc = DOC.read_text()
    assert "last-deployed-sha" not in doc
    redeploy = doc.split("## Routine redeploy", 1)[1].split("## ", 1)[0]
    assert redeploy.index("git checkout") < redeploy.index("tee /var/lib/ebull/last-good-sha"), (
        "a retry must not overwrite the target"
    )


def test_env_server_example_quotes_values_with_shell_special_characters() -> None:
    # bash sources this file for the migrate step: an unquoted space, <, >, #
    # or $ splits, redirects, comments out or expands the value.
    for line in ENV_SERVER.read_text().splitlines():
        if line.startswith("#") or "=" not in line:
            continue
        value = line.split("=", 1)[1]
        if any(ch in value for ch in " <>#$"):
            assert value.startswith('"') and value.endswith('"'), f"unquoted special value: {line}"
            assert "$" not in value, f"double quotes still expand $ under bash: {line}"


def test_env_server_example_says_it_is_sourced_by_bash() -> None:
    header = ENV_SERVER.read_text().split("\n\n", 1)[0]
    assert "bash" in header and "with sh" not in header


def test_bootstrap_token_placeholder_is_not_a_usable_value() -> None:
    token = _active_env()["EBULL_BOOTSTRAP_TOKEN"]
    assert token == "", "a placeholder token would be accepted by /setup if the operator forgot to change it"


def _first_int(pattern: str, text: str) -> int:
    match = re.search(pattern, text)
    assert match, f"no match for {pattern!r}"
    return int(match.group(1))


def test_database_wait_fits_inside_the_start_timeout() -> None:
    for unit in UNITS:
        text = unit.read_text()
        pre = re.search(r"^ExecStartPre=(.*)$", text, re.MULTILINE)
        assert pre, f"{unit.name} has no ExecStartPre"
        tries = _first_int(r"seq (\d+)", pre.group(1))
        connect = _first_int(r"connect_timeout=(\d+)", pre.group(1))
        sleep = _first_int(r"sleep (\d+)", pre.group(1))
        timeout = _first_int(r"(?m)^TimeoutStartSec=(\d+)", text)
        worst = tries * (connect + sleep)
        assert worst < timeout, f"{unit.name}: the wait can run {worst}s but TimeoutStartSec is {timeout}s"
        stated = re.search(r"up to (\d+) (seconds|minutes?)", text)
        assert stated, f"{unit.name}: say how long the wait can run"
        stated_s = int(stated.group(1)) * (60 if stated.group(2).startswith("minute") else 1)
        assert stated_s >= worst, f"{unit.name}: the comment says {stated.group(0)} but the wait can run {worst}s"


def test_bring_up_refuses_to_start_with_required_values_unset() -> None:
    # The example leaves the token empty and the password/contact as
    # placeholders; bring-up must check them before anything starts.
    doc = DOC.read_text()
    bring_up = doc.split("## First-time bring-up", 1)[1].split("\n## ", 1)[0]
    check = bring_up.index("ebull-check-env")
    assert check < bring_up.index("docker compose"), "check before Postgres takes the password"
    assert check < bring_up.index("systemctl enable"), "check before the API serves /setup"
    script = (DEPLOY_DIR / "ebull-check-env").read_text()
    assert "EBULL_BOOTSTRAP_TOKEN" in script and "-lt 32" in script
    for placeholder in ("change-me", "your-real-email"):
        assert placeholder in _active_env()["POSTGRES_PASSWORD"] + _active_env()["SEC_USER_AGENT"]
        assert placeholder in script, f"the check must refuse the {placeholder!r} placeholder"


def test_first_time_bring_up_records_the_first_rollback_target() -> None:
    doc = DOC.read_text()
    bring_up = doc.split("## First-time bring-up", 1)[1].split("\n## ", 1)[0]
    assert "tee /var/lib/ebull/last-good-sha" in bring_up, "the first rollback needs a recorded good release"
