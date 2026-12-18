# Fluxer role bug monitoring

Tools for tracking down members losing all their roles on a self-hosted, Postgres-backed Fluxer instance.

Fluxer stores members in Postgres, but clients and the member list see the gateway's in-memory copy. When a
member's roles vanish from Postgres without the gateway being told, the gateway keeps showing the old roles until
something refreshes it (a role change, a rejoin, a gateway restart). These tools catch that drift and record which
write removed the roles.

Runs on [Bun](https://bun.sh) or [Deno](https://deno.com) 2.9+ (older Deno lacks the zstd support Fluxer.js's HTTP
client needs). The bot talks to Fluxer through [Fluxer.js](https://fluxer.js.org) (`@fluxerjs/core`) and to Postgres
through [postgres.js](https://github.com/porsager/postgres). Run `bun install` or `deno install` once to fetch them.

With Deno, replace `bun bot.ts` below with `deno task start` and `bun member-role-drift.ts` with `deno task drift`
(both run with `--allow-net --allow-env --allow-read`).

## Quickstart

1. **Create a bot.** Create an application in Fluxer's application settings and copy its bot token
   (`<application_id>.<secret>`, shown once).
2. **Add it to your guild.** While logged in as someone with Manage Guild, open:

   ```
   https://your-host/oauth2/authorize?client_id=<application_id>&scope=bot&permissions=68736&guild_id=<guild id>
   ```

   `68736` is View Channels, Send Messages, Read Message History and View Audit Log. If this URL 404s, use the
   invite option on the application's settings page. Make sure the bot can read and post in the report channel.
3. **Find the database URL** Fluxer itself uses (its config or environment). That user owns `fluxer_kv`, which lets
   the bot install the role-loss trap.
4. **Run it:**

   ```sh
   bun install
   FLUXER_API=https://your-host/api/v1 \
   FLUXER_BOT_TOKEN='<application_id>.<secret>' \
   DATABASE_URL='postgres://fluxer:…@db-host:5432/fluxer' \
   REPORT_CHANNEL_ID=<channel id> \
   bun bot.ts
   ```

   Add `GUILD_ID=<id>` if the report channel is in a different guild from the one to watch (the bot must be in
   both).
5. **Check it works.** The terminal should show `watching guild …` and `ready as …`, and `installed the role-loss
   trap` on the first run. Type `!drift` in the report channel; it replies even when there's nothing to report.

To keep it running, see [Keeping it running](#keeping-it-running).

## Files

| File | What it is |
| --- | --- |
| `role-loss-trap.sql` | Postgres trigger that logs every write removing roles from a member, or deleting a member row that had roles, to `fluxer_role_loss_log`. Never blocks a write. |
| `bot.ts` | Fluxer bot: periodic drift reports, an on-demand `!drift` command, and alerts when a member update leaves someone with no roles. |
| `member-role-drift.ts` | One-off CLI running the same drift check. |
| `drift.ts` | The drift check shared by the bot and the CLI. |
| `tests/` | End-to-end harnesses against a throwaway Postgres and a mock Fluxer instance (`tests/mock-fluxer.ts`) that speaks enough of the API and gateway for Fluxer.js. |

## 1. The trap

The bot installs `role-loss-trap.sql` at startup when the trigger is missing, as long as its database user owns
the KV table (Fluxer's own database user does). The install runs in one transaction with a 5 second lock timeout,
so it gives up rather than stall Fluxer's writes; restart the bot to retry. If it fails, the bot posts a warning to
the report channel and keeps running without it.

To install it by hand instead (and set `INSTALL_TRAP=false`):

```sh
psql "$DATABASE_URL" -f role-loss-trap.sql
```

Inspect with `SELECT * FROM fluxer_role_loss_log ORDER BY logged_at DESC;`. Removal commands are at the top of
the file. If you renamed the KV table from `fluxer_kv`, edit the file first (the bot substitutes `KV_TABLE` itself).

## 2. Run the bot

```sh
FLUXER_API=https://your-host/api/v1 \
FLUXER_BOT_TOKEN=<bot token, no "Bot " prefix> \
DATABASE_URL=postgres://user:pass@host:5432/fluxer \
REPORT_CHANNEL_ID=<channel id> \
bun bot.ts
```

| Variable | Default | Meaning |
| --- | --- | --- |
| `GUILD_ID` | the report channel's guild | Guild to watch. The report channel can be in another guild. |
| `KV_TABLE` | `fluxer_kv` | Postgres KV table name |
| `CHECK_INTERVAL_MINUTES` | `10` | Minutes between automatic checks |
| `COMMAND` | `!drift` | Command word |
| `REPEAT_UNCHANGED` | `false` | Repost an unchanged mismatch set on every run |
| `ROLE_LOSS_WINDOW_MINUTES` | `30` | How far back alerts search the role-loss log and audit log |
| `INSTALL_TRAP` | `true` | Install the trap at startup when it's missing |

The bot needs to be in the watched guild with **View Audit Log**, and able to read and post in the report channel.

Behaviour:

- Every interval it runs a drift check. Mismatches are posted; clean runs and repeats of the last posted set are not.
- `!drift` in the report channel runs a check and always replies, including "no mismatches".
  `!drift roleless` also lists members whose Postgres row has no roles. `!drift help` lists the commands.
- When a member update leaves someone with no roles, it posts their previous roles, their Postgres row now, the
  matching `fluxer_role_loss_log` entries with a plain reading of each, and any matching audit-log entries.
- Mentions are rendered without pinging anyone.

### Keeping it running

It's a long-lived process. For a quick trial, `tmux` or `screen` is fine. For a permanent setup, a systemd unit:

```ini
# /etc/systemd/system/fluxer-role-monitor.service
[Unit]
Description=Fluxer role drift monitor
After=network-online.target

[Service]
WorkingDirectory=/path/to/fluxer-role-bug-monitoring
EnvironmentFile=/etc/fluxer-role-monitor.env
ExecStart=/path/to/bun bot.ts
# or: ExecStart=/path/to/deno task start
Restart=on-failure
User=<your user>

[Install]
WantedBy=multi-user.target
```

Put the environment variables in `/etc/fluxer-role-monitor.env`, one `KEY=value` per line, and make it readable
only by that user, since it holds the bot token and database password. Use `which bun` for the `ExecStart` path,
then run `sudo systemctl enable --now fluxer-role-monitor`.

## 3. One-off check

```sh
bun member-role-drift.ts --db "$DATABASE_URL" --api https://your-host/api/v1 \
  --token <bot token> --guild <guild id> [--roleless] [--json] [--kv-table fluxer_kv] [--no-single]
```

Exits 0 when clean, 1 with findings, 2 on bad arguments, 3 when the check itself fails.

## Reading the results

- **Postgres has no roles, gateway still shows roles**: the roles were lost in the database and the gateway hasn't
  been told. The next refresh will make it visible. The row's `updated_at` is when to search the logs.
- **Role-loss log entry, version up by one**: written through Fluxer's normal member update path.
- **Version unchanged**: written outside that path (another tool, migration, restore, manual edit). Check
  `client_addr` and `application_name`.
- **`joined_at` changed, or a DELETE**: the row was recreated or removed (rejoin, leave, kick, temporary-member kick).
- **No log entry but roles gone**: the row didn't change in the window; the loss happened earlier or the read side
  is off (check for duplicate-row findings).
- Cross-check against the audit log. A role loss with no audit entry did not come through an audited path.

## Tests

```sh
docker run -d --rm --name drift-pg -e POSTGRES_PASSWORD=pw -p 55432:5432 postgres:17-alpine
bun tests/bot-harness.ts         # trap auto-install, alerts, manual reports, help
bun tests/bot-harness-cross.ts   # report channel in a different guild
bun tests/sched-harness.ts       # scheduled runs: post once, stay quiet, repost on recurrence, failures
bun tests/trap-harness.ts        # trap install fails without table ownership: warning posted, bot keeps running
docker stop drift-pg
```

The harnesses use ports 55432 (Postgres) and 55433 (mock Fluxer). They are Bun scripts; prefix one with
`BOT_RUNTIME=deno` to run the bot under Deno instead. `bun run check` type-checks everything; `deno task check`
type-checks the bot and CLI under Deno.
