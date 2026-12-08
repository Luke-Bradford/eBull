# Server deployment and operations guide

How to run eBull on a single Linux server (a demo box first, a small-capital
live host later) and keep it running. `stack.sh`, `stack.ps1` and the VS Code
tasks are the **dev loop** (hot-reload, `vite dev`); none of them are used here.

Scope: one host. Multi-host, HA, CI/CD and a monitoring stack are out of scope.

Every file this guide installs is checked in under [`docs/deploy/`](deploy/):

| File | Installed to |
|---|---|
| [`docs/deploy/.env.server.example`](deploy/.env.server.example) | `/etc/ebull/ebull.env` |
| [`docs/deploy/docker-compose.prod.yml`](deploy/docker-compose.prod.yml) | used in place |
| [`docs/deploy/ebull-api.service`](deploy/ebull-api.service) | `/etc/systemd/system/` |
| [`docs/deploy/ebull-jobs.service`](deploy/ebull-jobs.service) | `/etc/systemd/system/` |
| [`docs/deploy/Caddyfile`](deploy/Caddyfile) | `/etc/caddy/Caddyfile` |

## Runtime topology

```
internet ──443──▶ Caddy ──┬─ /api/*  ─▶ uvicorn  127.0.0.1:8000  (ebull-api)
                          └─ /*      ─▶ static  /opt/ebull/frontend/dist
                                       ebull-jobs (no port; talks to Postgres)
                          Postgres (docker)  127.0.0.1:5432
```

Four moving parts, three supervised by systemd and one by Docker:

| Part | Runs as | Command |
|---|---|---|
| Postgres 17 | Docker (compose) | `docker-compose.prod.yml` |
| API | systemd `ebull-api` | `python -m uvicorn app.main:app --host 127.0.0.1 --port 8000 --proxy-headers` |
| Jobs daemon | systemd `ebull-jobs` | `python -m app.jobs` |
| Web tier | systemd `caddy` | Caddy serving `frontend/dist` and proxying `/api/*` |

### Decisions

- **Backend: uvicorn, no `--reload`, one process.** The API holds in-process
  state (quote bus, credential-health listener, setup-token state). A second
  worker would fork that state and double the listeners, so there is no
  `--workers`. Scale the box, not the worker count. It binds `127.0.0.1`, not
  `0.0.0.0`: Caddy is the only public listener (see
  [Network and auth](#network-and-auth) for why the bind address matters).
- **Frontend: Caddy serves the static build.** `pnpm build` produces a static
  `dist/`. Caddy serves it and reverse-proxies `/api/*` with the prefix
  stripped, the same rewrite the Vite dev proxy does (the frontend calls
  `/api/<router>`, the backend mounts bare paths). We chose Caddy over nginx
  because it obtains and renews TLS certificates by itself, which removes a
  whole class of server setup. We chose it over a FastAPI static mount because
  that would couple frontend deploys to API restarts and put file serving in
  the process that holds the trading state.
- **Postgres: Docker, pinned, named volume.** Same tuned shape as the dev
  `docker-compose.yml` (`max_locks_per_transaction=1024` is a hard boot
  guard, see README "PostgreSQL tuning"). The image is pinned to a minor
  version and data lives in the named volume `ebull_pgdata`.
- **Supervision: systemd for the app, compose for Postgres.** There is no
  Dockerfile for the app, and the jobs daemon needs a long `SIGTERM` drain
  (`TimeoutStopSec=600`) and a restart-on-exit policy that systemd gives
  directly. Both units restart on any exit, which also covers the daemon's
  deliberate exit at its memory ceiling (`EBULL_JOBS_MEMORY_CEILING_MB`).
- **Redis is not deployed.** The scoring and order path do not need it.

### Ports

| Port | Service | Exposure |
|---|---|---|
| 443, 80 | Caddy | public (80 only for the certificate challenge and redirect) |
| 8000 | API | `127.0.0.1` only |
| 5432 | Postgres | `127.0.0.1` only |

Open only 22, 80 and 443 in the host firewall.

### Resource floor

| | Minimum | Comfortable |
|---|---|---|
| RAM | 8 GB | 16 GB |
| CPU | 4 cores | 8 cores |
| Disk | 100 GB SSD | 250 GB SSD |

Postgres is capped at 6 GB (`mem_limit`) with `shared_buffers=2GB`; the jobs
daemon restarts itself above 2 GB (`EBULL_JOBS_MEMORY_CEILING_MB`); the API
and Caddy need well under 1 GB. The first install backfills SEC and market
data and is the heaviest period: disk grows by tens of GB and the daemon is
busy for hours. Use SSD storage; the ingest is write-heavy.

## Configuration

### Environment

All settings live in one file, `/etc/ebull/ebull.env`, started from
[`docs/deploy/.env.server.example`](deploy/.env.server.example). Each variable
carries a short comment there; the full per-setting commentary is in the
repo's `.env.example`. The required ones:

| Variable | Why |
|---|---|
| `POSTGRES_PASSWORD`, `DATABASE_URL` | Database credentials; the two must agree. Compose refuses to start without a password. |
| `APP_ENV=prod` | Anything outside `dev`/`test`/`local` is production-like and turns off dev-only behaviour. |
| `EBULL_HOST=127.0.0.1` | The API bind address. Keep loopback. |
| `EBULL_BOOTSTRAP_TOKEN` | Mandatory behind a reverse proxy (below). |
| `EBULL_SESSION_COOKIE_SECURE=true` | The cookie is otherwise sent without the `Secure` flag. |
| `EBULL_DATA_DIR=/var/lib/ebull` | Where `root_secret.bin` lives (below). |
| `SEC_USER_AGENT` | SEC rejects requests without a real contact email. |

The auto-trading and live-trading switches are **not** environment variables
either: they live in the database (`runtime_config`, edited on the Settings
page) and default to off. Leave them off until the live-capital checklist.

eToro credentials are **not** environment variables: add them in the Settings
page after first login. They are stored encrypted in the database.

### Network and auth

The first-run `/setup` flow decides whether it needs a token from the
**configured bind address** (`EBULL_HOST`), not from who connects. Behind
Caddy the API stays on `127.0.0.1`, so it would consider itself loopback-only
and accept setup with no token, from anyone who can reach the public URL. Set
`EBULL_BOOTSTRAP_TOKEN` (32+ random characters) so setup always requires it.
See [`docs/adr/0002-local-browser-bootstrap-and-multi-operator.md`](adr/0002-local-browser-bootstrap-and-multi-operator.md).

The login surface has no IP allow-list. If the box is not meant to be public,
restrict 443 at the firewall or put it behind a VPN.

### TLS

Caddy terminates TLS. Put your DNS name in the `Caddyfile` site address and
point an `A` record at the host; Caddy fetches and renews a Let's Encrypt
certificate on its own (ports 80 and 443 must be reachable). For a LAN-only
box, add `tls internal` inside the site block and trust Caddy's local CA.

### Secrets

- `/etc/ebull/ebull.env` is `root:ebull`, mode `640`. It is never committed
  (the repo ignores `.env`; this file lives outside the checkout).
- `root_secret.bin` in `EBULL_DATA_DIR` encrypts the saved eToro credentials.
  It is created on the first credential save, with mode `0600`. **If it is
  lost, saved credentials cannot be decrypted** and are soft-revoked at the
  next boot, so you re-enter them. Back it up with the database.
- Never put the env file or `root_secret.bin` in a ticket, chat or screenshot.

## First-time bring-up

Tested shape: Debian/Ubuntu with systemd. Run as a sudo-capable user.

```bash
# 1. Prerequisites: Docker + compose plugin, git, curl, Caddy, Node 22, pnpm, uv.
#    Docker:  https://docs.docker.com/engine/install/
#    Caddy:   https://caddyserver.com/docs/install#debian-ubuntu-raspbian
#    Node 22 + pnpm (corepack enable), and uv (https://docs.astral.sh/uv/).
#    uv fetches the Python 3.14 the project needs; no system Python is used.

# 2. Service user and directories
sudo useradd --system --create-home --home-dir /var/lib/ebull --shell /usr/sbin/nologin ebull
sudo install -d -o root -g ebull -m 750 /etc/ebull
sudo install -d -o ebull -g ebull -m 750 /var/lib/ebull
sudo install -d -o ebull -g ebull /opt/ebull

# 3. Code (build as the service user so files are owned correctly)
sudo -u ebull git clone https://github.com/Luke-Bradford/eBull.git /opt/ebull
cd /opt/ebull
sudo -u ebull uv sync --frozen --no-dev
sudo -u ebull pnpm --dir frontend install --frozen-lockfile
sudo -u ebull pnpm --dir frontend build        # writes frontend/dist

# 4. Configuration: edit every REQUIRED value (see the table above)
sudo install -o root -g ebull -m 640 docs/deploy/.env.server.example /etc/ebull/ebull.env
sudoedit /etc/ebull/ebull.env
#    Then check it. This prints STOP lines and fails while the bootstrap token,
#    Postgres password or SEC contact is unset or a placeholder: fix and re-run
#    until it prints "ebull env OK". Do not go on to step 5 before that.
sudo bash docs/deploy/ebull-check-env /etc/ebull/ebull.env

# 5. Postgres
sudo docker compose --env-file /etc/ebull/ebull.env -f docs/deploy/docker-compose.prod.yml up -d
sudo docker exec ebull-postgres pg_isready -U postgres -d ebull    # wait for "accepting connections"

# 6. Migrate (one-shot; see below)
sudo -u ebull bash -c 'set -a; . /etc/ebull/ebull.env; set +a; cd /opt/ebull && .venv/bin/python scripts/migrate.py'

# 7. Install and start the services
sudo cp docs/deploy/ebull-api.service docs/deploy/ebull-jobs.service /etc/systemd/system/
sudo cp docs/deploy/Caddyfile /etc/caddy/Caddyfile     # edit the site address first
sudo systemctl daemon-reload
sudo systemctl enable --now ebull-api ebull-jobs
sudo systemctl reload caddy

# 8. Verify (Health checks, below), then open https://<your-host>/ and finish
#    /setup with the EBULL_BOOTSTRAP_TOKEN.

# 9. Record this release as the first rollback target (Rolling back reads it)
sudo -u ebull git rev-parse HEAD | sudo tee /var/lib/ebull/last-good-sha >/dev/null
```

After first login, add the eToro credentials in Settings. The first install
then runs the bootstrap ingest; follow
[`docs/wiki/runbooks/runbook-first-install-bootstrap.md`](wiki/runbooks/runbook-first-install-bootstrap.md).

### Migrations are a one-shot step

Run `scripts/migrate.py` **once, before** starting or restarting the services,
as in step 6 above and in every redeploy. Do not rely on the API doing it:
the API's startup also applies pending migrations (so a missed step is not
fatal), but a deploy should apply them in one place, before any process of the
new version is serving, and see the result. When they are already applied the
API's pass is a no-op.

## Routine redeploy

```bash
cd /opt/ebull
sudo -u ebull git fetch --tags origin
# /var/lib/ebull/last-good-sha is the last release that passed the health checks.
# It is written only after a deploy is verified (end of this section), never
# before, so retrying a failed deploy cannot overwrite the rollback target.

sudo -u ebull git checkout <tag-or-sha>              # or: git pull --ff-only origin main
sudo -u ebull uv sync --frozen --no-dev
sudo -u ebull pnpm --dir frontend install --frozen-lockfile
sudo -u ebull pnpm --dir frontend build

# Take a backup first when the release adds migrations (Backup and restore).
sudo -u ebull bash -c 'set -a; . /etc/ebull/ebull.env; set +a; cd /opt/ebull && .venv/bin/python scripts/migrate.py'

sudo systemctl restart ebull-api ebull-jobs         # jobs drains first; this can take minutes
```

Once the health checks below pass, record the release as good:

```bash
sudo -u ebull git rev-parse HEAD | sudo tee /var/lib/ebull/last-good-sha >/dev/null
```

First-time bring-up does the same in its step 9. Caddy needs no restart: it serves the new `frontend/dist` straight from disk.
`systemctl restart ebull-jobs` sends `SIGTERM` and waits for in-flight jobs to
drain (up to 10 minutes) before the replacement starts, which is what keeps
the singleton lock from overlapping.

To change environment values: edit `/etc/ebull/ebull.env`, run
`sudo bash docs/deploy/ebull-check-env /etc/ebull/ebull.env`, then restart both
services. To change Postgres settings or the pinned image: edit
`docker-compose.prod.yml` and re-run the `docker compose ... up -d` command.

### Upgrading Postgres

A minor bump (`17.6` to `17.7`) is a change to the image tag and
`docker compose ... up -d`. A major bump (17 to 18) is **not** an in-place
change: take a `pg_dump`, create a fresh volume on the new major and restore.

## Health checks

| Service | Check | Healthy |
|---|---|---|
| Postgres | `sudo docker exec ebull-postgres pg_isready -U postgres -d ebull` | `accepting connections` |
| API (event loop) | `curl -fsS http://127.0.0.1:8000/health/live` | HTTP 200, no dependencies |
| API (layers) | `curl -fsS http://127.0.0.1:8000/health` | HTTP 200 `{"status":"ok","system_state":"ok"}` |
| Jobs daemon | `systemctl is-active ebull-jobs`, then the Admin page's jobs-process panel | `active`, heartbeat fresh |
| Caddy | `curl -fsSI https://<your-host>/` | HTTP 200 |

`/health` returns **503** when any data layer needs operator action, so a 503
there is "look at the Admin page", not "the API is down". `/health/live` is the
one to restart on: if it does not answer, the event loop is blocked. See the
docstring of `health_live` in `app/main.py` for how to read the two together.

The jobs daemon has no port. Its liveness is the heartbeat it writes to
Postgres, shown on the Admin page; see
[`docs/operator/runbooks/jobs-dead-man.md`](operator/runbooks/jobs-dead-man.md).

## Logs

| Service | Where | Tail |
|---|---|---|
| API | journald, unit `ebull-api` | `journalctl -u ebull-api -f` |
| Jobs daemon | journald, unit `ebull-jobs` | `journalctl -u ebull-jobs -f` |
| Postgres | Docker json log | `sudo docker logs -f ebull-postgres` |
| Caddy | journald, unit `caddy` | `journalctl -u caddy -f` |

journald rotates on its own; cap it with `SystemMaxUse=` in
`/etc/systemd/journald.conf` (for example `2G`). Docker's default json-file log
is unbounded; set `{"log-driver":"local"}` or `max-size`/`max-file` in
`/etc/docker/daemon.json`.

The very first `/setup` request on a non-loopback bind logs a one-time setup
token only when `EBULL_BOOTSTRAP_TOKEN` is unset; with it set, nothing is
logged.

## Backup and restore

**Method: nightly `pg_dump` plus a copy of the data dir.** We chose a logical
dump over a volume snapshot because it is portable across Postgres minor
versions, needs no downtime and no filesystem-specific tooling, and a restore
is a single command. The cost is that restore time grows with database size,
which is acceptable for a single-box deploy.

Two things must be backed up **together**: the database and
`/var/lib/ebull/root_secret.bin` (without it the saved eToro credentials in
the database cannot be decrypted).

```bash
sudo install -d -o root -g root -m 700 /var/backups/ebull
sudo tee /usr/local/sbin/ebull-backup >/dev/null <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
dir=/var/backups/ebull
stamp=$(date -u +%Y%m%dT%H%M%SZ)
docker exec ebull-postgres pg_dump -U postgres -d ebull -Fc > "$dir/ebull-$stamp.dump"
tar -C /var/lib/ebull -czf "$dir/ebull-data-$stamp.tgz" root_secret.bin
find "$dir" -type f -mtime +14 -delete        # keep 14 days
EOF
sudo chmod 750 /usr/local/sbin/ebull-backup
echo '15 3 * * * root /usr/local/sbin/ebull-backup' | sudo tee /etc/cron.d/ebull-backup
```

Copy `/var/backups/ebull` off the box (object storage, another host). A backup
that lives only on the machine it protects does not survive losing that
machine. Test a restore at least once before relying on it.

### Restore

```bash
sudo systemctl stop ebull-jobs ebull-api
# Fresh database (this DESTROYS the current one):
sudo docker exec ebull-postgres psql -U postgres -d postgres -c 'DROP DATABASE ebull;' -c 'CREATE DATABASE ebull;'
sudo docker exec -i ebull-postgres pg_restore -U postgres -d ebull --no-owner < /var/backups/ebull/ebull-<stamp>.dump
sudo tar -C /var/lib/ebull -xzf /var/backups/ebull/ebull-data-<stamp>.tgz
sudo chown ebull:ebull /var/lib/ebull/root_secret.bin && sudo chmod 600 /var/lib/ebull/root_secret.bin
sudo systemctl start ebull-api ebull-jobs
```

On a new host, do First-time bring-up through step 5, then run the restore,
then migrate and start.

## Stopping

```bash
sudo systemctl stop ebull-jobs     # waits for the drain (up to 10 min)
sudo systemctl stop ebull-api
sudo docker compose --env-file /etc/ebull/ebull.env -f /opt/ebull/docs/deploy/docker-compose.prod.yml stop
```

Stop in that order: the daemon first (it writes to the database), Postgres
last. Use `stop`, not `down -v`: `-v` deletes the data volume. A clean stop
lets Postgres checkpoint, which keeps the next start fast.

## Rolling back

Code rolls back by checking out the previous version. **The database does
not roll back with it**: migrations are forward-only, and an older release may
not run against a newer schema. Decide by whether the bad release applied
migrations.

1. **No new migrations** (check `ls sql/` between the two versions): roll the
   code back and restart.

   ```bash
   cd /opt/ebull
   sudo -u ebull git checkout "$(cat /var/lib/ebull/last-good-sha)"
   sudo -u ebull uv sync --frozen --no-dev
   sudo -u ebull pnpm --dir frontend install --frozen-lockfile
   sudo -u ebull pnpm --dir frontend build
   sudo systemctl restart ebull-api ebull-jobs
   ```

2. **New migrations were applied**: roll the code back **and** restore the
   pre-deploy backup (Backup and restore). This is why the redeploy takes a
   backup before migrating. Data written since the backup is lost, so prefer
   fixing forward when the release is only partly bad.

## Troubleshooting pointers

- API will not start: `journalctl -u ebull-api -n 100`. Common causes are a
  wrong `DATABASE_URL`, Postgres not up yet, and the
  `max_locks_per_transaction` boot guard (the compose file sets it to 1024).
- Jobs daemon exits at once with a fatal about the singleton: another copy
  holds the advisory lock. Check `systemctl status ebull-jobs` and that no dev
  stack points at the same database.
- Everything else about the running system (stuck jobs, missing data) is in
  [`docs/wiki/runbooks/`](wiki/runbooks/) and [`docs/operator/runbooks/`](operator/runbooks/).
