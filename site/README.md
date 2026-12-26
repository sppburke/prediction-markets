# The website

> **Copy trading is intentionally stopped.** Inactivity is expected. Do not deploy, start, restore or
> resume `pe-site` without explicit owner authorization (`AGENTS.md`).

Shows the wallets we follow, the paper results and, per account, live trading; lets the administrator change
settings and accounts. Next.js, TypeScript, Tailwind. It reads Supabase; from Polymarket it asks only for recent
prices (`site/app/api/marks`), returning cached prices after refresh failures and omitting unpriced positions, so
unrealized totals can contain stale marks or be partial.

## Pages

| Page | Who | What |
|---|---|---|
| `/` | anyone signed in | totals, a calendar of realized results per day, results per wallet with their open copies |
| `/wallet/<address>` | anyone signed in | one wallet: its ranking next to our own results with it, and our latest copies |
| `/live` | an account's own login, and the administrator | that account's live fills, positions and state |
| `/admin` | the administrator | the settings in `service_config` that apply while `pe-service` runs |
| `/admin/accounts` | the administrator | live accounts: login, limits, requested mode, sealed credentials |

Sign-in is by Google. A login is accepted if it is the administrator (`ALLOWED_EMAIL` in `site/lib/auth.ts`, part
of the build) or an account's `login_email`.

## Reading the numbers

- **Ranked, copied and followed are three different sets.** A wallet can be in one without the others. A
  ranked wallet without copies is not necessarily one we skipped: it may have made no copyable trade, or not
  have survived the ranking. The tab of watched wallets also shows wallets we no longer follow while a copy of
  theirs is open.
- **Numbers on one page can differ in age.** Results per wallet come from a materialized view refreshed by
  `refresh_wallet_live_stats_mv` (`strategies/copy-trade/db/supabase_wallet_live_stats_mv.sql`, scheduled via
  `pg_cron`), the number of open copies included; the calendar and unrealized results come from the copies
  themselves; the time of the newest ranking is a third read.
- **A failed read is not a zero, and unrealized totals can be partial or stale.** If the copies cannot be
  read, the calendar shows an error and unrealized results show a dash. When mark refreshes fail,
  `site/app/api/marks` falls back to cached marks and omits positions without marks, showing a dash only when
  no position contributes.
- **"Followed now" is what `pe-service` published last.** The site reads it between two reads of its version,
  tries once more when they differ, and then says "unavailable".
- Amounts are rounded for display only (`site/lib/format.ts`).

## Keys

Pages about paper results use the public database key, which may only read. Everything else about accounts runs
on the server with `SUPABASE_SERVICE_ROLE_KEY`, which must never reach the browser. New credentials go from the
browser to the server, which encrypts them for `PE_AGE_RECIPIENT` before it stores them. The site never decrypts.

## Develop

```bash
cd site
cp .env.example .env.local      # then replace the samples; for sign-in, AUTH_URL=http://localhost:3000 and its callback at Google
npm ci
npm run dev                     # http://localhost:3000
npm run lint && npm run test && npm run build
```

`.venv-analysis/bin/python scripts/run_ci_suites.py local`, from the main folder, runs the same checks when a file under `site/`
changed. [Deploying the website](deploy/README.md) says how it gets to the server.
