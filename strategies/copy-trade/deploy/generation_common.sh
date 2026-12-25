#!/usr/bin/env bash
# Shared crash-safe primitives for the generation activation and rollback drivers.

set -euo pipefail

DEPLOY_SCRIPT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
REPO_ROOT=$(cd "$DEPLOY_SCRIPT_DIR/../../.." && pwd)

if [[ "${PE_ACTIVATION_TESTING:-0}" == 1 ]]; then
  : "${PE_ACTIVATION_TEST_ROOT:?PE_ACTIVATION_TEST_ROOT is required in test mode}"
  DEPLOY_HOME=$(realpath -m "$PE_ACTIVATION_TEST_ROOT")
  SERVICE_ROOT="$DEPLOY_HOME/prediction-markets"
  SERVICE_MUTATE=(systemctl)
else
  DEPLOY_HOME=/home/sean
  SERVICE_ROOT=/home/sean/prediction-markets
  SERVICE_MUTATE=(sudo -n systemctl)
fi

MANIFEST="$DEPLOY_HOME/pe-activation.json"
DEPLOY_LOCK="$DEPLOY_HOME/.pe-deploy.lock"
SERVICE_BINARY="$SERVICE_ROOT/target/release/pe-service"
SERVICE_CONFIG="$SERVICE_ROOT/smoke-test/service.toml"
SERVICE_ENV="$SERVICE_ROOT/.env"

SIMULATE_CRASH_AFTER=${SIMULATE_CRASH_AFTER:-}

die() {
  echo "FATAL: $*" >&2
  exit 1
}

if [[ "${PE_ACTIVATION_TESTING:-0}" == 1 ]]; then
  PROC_ROOT=${PROC_ROOT:-/proc}
else
  [[ ! -v PROC_ROOT ]] || die "PROC_ROOT is permitted only when PE_ACTIVATION_TESTING=1"
  PROC_ROOT=/proc
fi
readonly PROC_ROOT

maybe_crash() {
  local boundary=$1
  if [[ -n "$SIMULATE_CRASH_AFTER" && "$SIMULATE_CRASH_AFTER" == "$boundary" ]]; then
    echo "SIMULATED CRASH after $boundary" >&2
    exit 86
  fi
}

acquire_deploy_lock() {
  [[ -f "$DEPLOY_LOCK" ]] || die "provisioned deploy lock is absent: $DEPLOY_LOCK"
  exec 9<"$DEPLOY_LOCK"
  flock -n 9 || die "another generation driver holds $DEPLOY_LOCK"
}

hold_deploy_lock_at_test_boundary() {
  if [[ "${PE_ACTIVATION_TESTING:-0}" == 1 && -n "${PE_ACTIVATION_TEST_HOLD_LOCK_FILE:-}" ]]; then
    : > "$PE_ACTIVATION_TEST_HOLD_LOCK_FILE.ready"
    while [[ -e "$PE_ACTIVATION_TEST_HOLD_LOCK_FILE" ]]; do sleep 0.05; done
  fi
}

sha256_file() {
  sha256sum "$1" | awk '{print $1}'
}

# Issue #586: bind rehearsal evidence to the complete three-script harness closure. The outer
# digest is SHA-256 over the newline-joined per-file SHA-256 hex digests in this fixed order.
harness_bundle_digest() {
  [[ $# -eq 1 ]] || die "harness_bundle_digest requires the deploy directory"
  local deploy_dir=$1 rehearsal common preflight
  rehearsal=$(sha256_file "$deploy_dir/rehearsal545.sh") || return
  common=$(sha256_file "$deploy_dir/generation_common.sh") || return
  preflight=$(sha256_file "$deploy_dir/rehearsal_preflight.sh") || return
  python3 -c 'import hashlib,sys
print(hashlib.sha256("\n".join(sys.argv[1:]).encode("ascii")).hexdigest())' \
    "$rehearsal" "$common" "$preflight"
}

# Successor evidence binds every executable and SQL owner reached by the real driver.
successor_harness_bundle_digest() {
  [[ $# -eq 1 ]] || die "successor_harness_bundle_digest requires the deploy directory"
  local deploy_dir=$1 root path
  root=$(realpath "$deploy_dir/../../..")
  local -a digests=()
  for path in strategies/copy-trade/deploy/rehearsal_successor.sh strategies/copy-trade/db/paper_reset/activate_financial_era.sh \
    strategies/copy-trade/deploy/generation_common.sh strategies/copy-trade/deploy/pe_service_census.sh \
    strategies/copy-trade/db/paper_reset/archive_paper_state.sql strategies/copy-trade/db/paper_reset/restore_paper_state.sql \
    strategies/copy-trade/db/supabase_paper_state_schema.sql strategies/copy-trade/db/supabase_multi_account_live_schema.sql \
    strategies/copy-trade/db/supabase_schema.sql strategies/copy-trade/db/supabase_wallet_live_stats_mv.sql strategies/copy-trade/db/migrate_service_config_545.sql; do
    digests+=("$(sha256_file "$root/$path")") || return
  done
  python3 -c 'import hashlib,sys
print(hashlib.sha256("\n".join(sys.argv[1:]).encode("ascii")).hexdigest())' "${digests[@]}"
}

# Read-only Financial15 callable/ACL contract. RuntimeConfig owns the raw key/type inventory.
verify_financial_service_contract() {
  psql_service_db -v ON_ERROR_STOP=1 <<'SQL'
set search_path = public, pg_catalog;
do $$
declare
  signature text;
  role_name text;
  expected_functions constant text[] := array[
    'commit_fill_v2(bigint,text,bigint,bigint,text,text,text,text,integer,text,numeric,numeric,numeric,numeric,bigint)',
    'apply_resolution_v2(bigint,text,bigint,bigint,text,jsonb,bigint)',
    'seed_financial_start(bigint,text)',
    'service_watchlist_replace_v1(timestamp with time zone,jsonb)',
    'account_set_effective_mode(text,text,text,text)'
  ];
begin
  if (select rolbypassrls from pg_roles where rolname='anon') is distinct from false
     or (select rolbypassrls from pg_roles where rolname='authenticated') is distinct from false
     or (select rolbypassrls from pg_roles where rolname='service_role') is distinct from true then
    raise exception 'Financial15 role attributes differ';
  end if;
  if exists (
    select expected from unnest(expected_functions) expected
    except select p.oid::regprocedure::text from pg_proc p
      where p.pronamespace='public'::regnamespace and p.proname in
        ('commit_fill','commit_fill_v2','apply_resolution','apply_resolution_v2',
         'seed_financial_start','service_watchlist_replace_v1','account_set_effective_mode')
  ) or exists (
    select p.oid::regprocedure::text from pg_proc p
      where p.pronamespace='public'::regnamespace and p.proname in
        ('commit_fill','commit_fill_v2','apply_resolution','apply_resolution_v2',
         'seed_financial_start','service_watchlist_replace_v1','account_set_effective_mode')
    except select expected from unnest(expected_functions) expected
  ) then raise exception 'Financial15 callable inventory differs'; end if;
  foreach signature in array expected_functions loop
    foreach role_name in array array['anon','authenticated','service_role'] loop
      if has_function_privilege(role_name,signature,'EXECUTE') is distinct from (role_name='service_role') then
        raise exception 'Financial15 EXECUTE grant differs for % on %',role_name,signature;
      end if;
    end loop;
  end loop;
  foreach signature in array array['accounts','account_credentials'] loop
    if not has_table_privilege('service_role',signature,'SELECT')
       or has_table_privilege('anon',signature,'SELECT')
       or has_table_privilege('authenticated',signature,'SELECT') then
      raise exception 'Financial15 account SELECT grant differs on %',signature;
    end if;
  end loop;
  if (select count(*) from information_schema.columns where table_schema='public'
       and table_name='paper_bankroll' and
       ((column_name in ('start_seq','last_prepared_seq') and data_type='bigint')
        or (column_name='start_hash' and data_type='text'))) <> 3 then
    raise exception 'Financial15 bankroll Start columns differ';
  end if;
end $$;
SQL
}

# Bootstrap is only for a private rehearsal copy. It cannot waive production PASS evidence.
verify_successor_bootstrap() {
  [[ "${PE_ACTIVATION_TESTING:-0}" == 1 ]] || die "successor bootstrap requires testing mode"
  local environment=$1; shift
  export SUPABASE_DB_URL PE_SUCCESSOR_BOOTSTRAP_CREDENTIALS
  env_file_values "$environment" | python3 -c 'import ipaddress,os,sys,urllib.parse
root,credential_file,*paths=sys.argv[1:]
root=os.path.realpath(root)
def isolated(path):
    return os.path.commonpath((root,os.path.realpath(path))) == root and os.path.realpath(path) != root
if root in ("/","/home/sean","/home/sean/prediction-markets") or not all(map(isolated,paths+[credential_file])):
    raise SystemExit("bootstrap paths are not isolated")
values=dict(part.decode().split("=",1) for part in sys.stdin.buffer.read().split(b"\0") if part)
credentials=dict(line.rstrip("\n").split("=",1) for line in open(credential_file) if line.strip())
for name in ("PE_SUPABASE_SECRET_KEY","PE_SUPABASE_ANON_KEY"):
    if not credentials.get(name) or values.get(name) != credentials[name]:
        raise SystemExit("bootstrap credentials are not the local credentials")
for value,schemes in ((values.get("PE_SUPABASE_URL",""),("http",)),(os.environ["SUPABASE_DB_URL"],("postgres","postgresql"))):
    parsed=urllib.parse.urlsplit(value)
    if parsed.scheme not in schemes or not parsed.port or not ipaddress.ip_address(parsed.hostname).is_loopback:
        raise SystemExit("bootstrap authority is not loopback")
if os.environ["SUPABASE_DB_URL"] != credentials.get("SUPABASE_DB_URL"):
    raise SystemExit("bootstrap SQL credentials are not local")
' "$DEPLOY_HOME" "${PE_SUCCESSOR_BOOTSTRAP_CREDENTIALS:-}" "$environment" "$@"
}

# One SQLite read transaction, with decimal columns kept as strings.
local_financial_observation() {
  python3 -c 'import json,sqlite3,sys
db=sqlite3.connect("file:"+sys.argv[1]+"?mode=ro",uri=True)
db.row_factory=sqlite3.Row
db.execute("BEGIN")
def rows(sql): return [dict(row) for row in db.execute(sql)]
def meta(key):
    row=db.execute("select value from meta where key=?",(key,)).fetchone()
    if row is None: return None
    return row[0].decode() if isinstance(row[0],bytes) else str(row[0])
print(json.dumps({"bankroll":rows("select bankroll_str from bankroll"),
"start_seq":meta("financial_start_seq"),"start_hash":meta("financial_start_hash"),
"cursor":meta("financial_last_prepared_seq"),
"fills":rows("select market_id,outcome_id,side,quantity_str as quantity,principal_str as principal,fee_str as fee,prepared_seq from fills"),
"positions":rows("select market_id,outcome_id,long_str as long,short_str as short from positions"),
"settlements":rows("select market_id,outcome_prices as payouts,credit_applied as credit,prepared_seq from settled_markets")},separators=(",",":")))
' "$1"
}

# Independent conservation oracle; cash is derived from the Start, never from the observed cash.
verify_financial_observation() {
  local receipt=$1 bankroll=$2
  python3 -c 'import collections,decimal,json,sys
decimal.getcontext().prec=80
D=decimal.Decimal
value=json.load(sys.stdin,parse_float=D)
receipt=json.loads(sys.argv[1]); baseline=D(sys.argv[2]); quantum=D("0.000001")
def exact(raw):
    amount=D(str(raw))
    if not amount.is_finite() or amount < 0 or amount % quantum: raise SystemExit("invalid exact financial amount")
    return amount
if int(value["start_seq"]) != receipt["sequence"] or value["start_hash"] != receipt["this_hash"]:
    raise SystemExit("financial Start identity differs")
positions=collections.defaultdict(lambda:D(0)); cash=baseline; frontier=[]; settled=set(); touched=set()
events=[(row,"fill") for row in value["fills"]]+[(row,"settle") for row in value["settlements"]]
events.sort(key=lambda item:int(item[0]["prepared_seq"]))
for row,kind in events:
    sequence=row["prepared_seq"]
    if isinstance(sequence,bool) or sequence is None or int(sequence) <= receipt["sequence"] or int(sequence) in frontier:
        raise SystemExit("financial row is outside the latest era or duplicates Prepared")
    frontier.append(int(sequence)); market=row["market_id"]
    if kind == "fill":
        outcome=row["outcome_id"]
        if outcome not in (0,1) or market in settled: raise SystemExit("invalid financial fill")
        quantity=exact(row["quantity"])
        if not quantity or row["side"] not in ("buy","sell"): raise SystemExit("invalid financial fill")
        touched.add((market,outcome))
        positions[(market,outcome)]+=quantity if row["side"]=="buy" else -quantity
        cash-=exact(row["principal"])+exact(row["fee"])
    else:
        if market in settled: raise SystemExit("duplicate settlement")
        settled.add(market)
        payouts=row["payouts"]
        if isinstance(payouts,str): payouts=json.loads(payouts)
        if len(payouts)!=2 or [str(p) for p in payouts] not in (["1","0"],["0","1"],["0.5","0.5"]):
            raise SystemExit("invalid settlement payouts")
        credit=sum((max(positions[(market,index)],D(0))*D(str(payout))).quantize(quantum,rounding=decimal.ROUND_DOWN)
                   for index,payout in enumerate(payouts))
        if exact(row["credit"])!=credit: raise SystemExit("settlement credit differs")
        cash+=credit
physical={}
for row in value["positions"]:
    key=(row["market_id"],row["outcome_id"])
    if key in physical or key[1] not in (0,1): raise SystemExit("duplicate or invalid position")
    long,short=exact(row["long"]),exact(row["short"])
    if long and short: raise SystemExit("position is not netted")
    physical[key]=long-short
# Settlement retains physical rows; a zero-credit settlement need not create a position row.
expected={key:positions[key] for key in touched}
if physical != expected: raise SystemExit("financial holdings differ")
if len(value["bankroll"])!=1 or exact(value["bankroll"][0]["bankroll_str"])!=cash:
    raise SystemExit("financial cash differs")
cursor=None if value["cursor"] is None else int(value["cursor"])
if cursor != (max(frontier) if frontier else None): raise SystemExit("financial cursor differs")
' "$receipt" "$bankroll"
}

# Issue #586: both the rehearsal and financial-era driver interpret the live systemd stop policy
# through this owner. Print `<KillSignal|absent> <TimeoutStopSec|absent>` even on malformed input;
# success means both values parsed, while callers enforce SIGINT, positivity, and persisted equality.
service_unit_stop_policy() {
  [[ $# -eq 1 ]] || die "service_unit_stop_policy requires the unit name"
  local output
  if ! output=$(systemctl show "$1" -p KillSignal -p TimeoutStopUSec); then
    printf '%s\n' 'absent absent'
    return 1
  fi
  python3 -c 'import decimal,re,sys

rows={}
valid=True
for raw in sys.stdin.read().splitlines():
    key,separator,value=raw.partition("=")
    if not separator or key not in {"KillSignal","TimeoutStopUSec"} or key in rows:
        valid=False
        continue
    rows[key]=value

kill=rows.get("KillSignal", "")
kill_value=kill if re.fullmatch(r"[0-9]+",kill) else "absent"
if kill_value == "absent": valid=False

units={"us":decimal.Decimal("0.000001"),"ms":decimal.Decimal("0.001"),
       "s":decimal.Decimal(1),"min":decimal.Decimal(60),
       "h":decimal.Decimal(3600),"d":decimal.Decimal(86400)}
duration=rows.get("TimeoutStopUSec", "")
parts=re.findall(r"([0-9]+(?:[.][0-9]+)?)(us|ms|s|min|h|d)",duration)
if duration == "0":
    timeout_value="0"
elif not parts or " ".join(number+unit for number,unit in parts) != duration:
    timeout_value="absent"
    valid=False
else:
    seconds=sum((decimal.Decimal(number)*units[unit] for number,unit in parts),decimal.Decimal(0))
    if seconds != seconds.to_integral_value():
        timeout_value="absent"
        valid=False
    else:
        timeout_value=str(int(seconds))
print(kill_value,timeout_value)
raise SystemExit(0 if valid else 1)' <<< "$output"
}

# Tier-1 allowlist: the environment names accepted by `strategies/copy-trade/crates/service/src/config.rs::load`, plus the
# two Rust diagnostics. Every service-binary child selects target-file assignments through this one
# shared owner; callers may then apply fixed, workflow-specific overrides.
readonly -a SERVICE_ENV_ALLOWLIST=(
  RUST_LOG RUST_BACKTRACE
  PE_BIND PE_POLYMARKET_BASE_URL PE_POLYMARKET_CHANNEL_CAPACITY
  PE_TRADE_POLL_INTERVAL_SECS PE_EVENT_LOG_PATH PE_POLYMARKET_ACTIVITY_WS_ENABLED
  PE_SOURCE_EVENT_LOG_PATH PE_COPY_LATENCY_BUDGET_SECS PE_JSONL_LOG_PATH PE_STATUS_PATH
  PE_STATUS_INTERVAL_SECS PE_PAPER_STATE_DB_PATH
  PE_LEGACY_WALLET_HISTORY_PATH PE_GAMMA_BASE_URL
  PE_GAMMA_RESOLUTION_POLL_INTERVAL_SECS PE_MAX_RESOLUTION_HORIZON_SECS
  PE_MIN_RESOLUTION_HORIZON_SECS PE_MAX_FILL_PRICE PE_MIN_FILL_PRICE
  PE_WATCHLIST_MEMBERSHIP_MODE PE_SUPABASE_URL PE_SUPABASE_ANON_KEY
  PE_SUPABASE_SECRET_KEY PE_SUPABASE_REFRESH_INTERVAL_SECS
  PE_SUPABASE_SINK_ENABLED PE_SUPABASE_SINK_CHANNEL_CAPACITY
  PE_SUPABASE_SINK_RECONCILE_INTERVAL_SECS PE_SUPABASE_AUTHORITATIVE
  PE_BANKROLL_USD PE_MODE PE_STRATEGY PE_POLYMARKET_CLOB_BASE_URL
  PE_POLYGON_RECEIPT_RPC_URL
)

# Parse only one-line environment assignments on which this parser and the service unit's
# `set -a; source` agree, without invoking a shell. Blank lines and lines whose first non-whitespace
# character is `#` or `;` are ignored. Every other physical line must be exactly `NAME=value`: no
# `export`, no leading name whitespace, no whitespace adjacent to `=`, and no backslash anywhere.
# A value may be unquoted (including interior spaces, but no leading/trailing whitespace or quotes),
# or wholly single/double quoted with no backslash or matching quote inside. One bounded expansion is
# modelled because production relies on it (PE_POLYGON_HTTP_URL=${PE_POLYGON_HTTP_URL_SPPBURKE}): an
# unquoted or double-quoted value that is exactly `${NAME}` takes the value NAME holds at that line
# when NAME was assigned earlier in this file, copied once and never reinterpreted; every other
# expansion stays literal. With requested names,
# emit only those final assignments; without names, emit every final assignment. Output is
# NUL-delimited so values retain interior whitespace and cannot be reinterpreted as shell syntax.
env_file_values() {
  [[ $# -ge 1 ]] || die "env_file_values requires an environment file"
  python3 -c '
import os, re, sys

path, *requested = sys.argv[1:]
name_pattern = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
for name in requested:
    if name_pattern.fullmatch(name) is None:
        raise SystemExit(f"invalid requested environment name: {name}")

try:
    raw = open(path, "rb").read()
except OSError as error:
    raise SystemExit(f"cannot read environment file {path}: {error}") from error
if b"\0" in raw:
    raise SystemExit(f"{path}: environment file contains NUL")
try:
    text = raw.decode("utf-8")
except UnicodeDecodeError as error:
    line_number = raw.count(b"\n", 0, error.start) + 1
    raise SystemExit(f"{path}:{line_number}: environment file is not UTF-8") from error

assignments = {}
assignment = re.compile(r"([A-Za-z_][A-Za-z0-9_]*)=(.*)")
# The one bounded expansion described in the contract above, resolved at assignment time.
whole_reference = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}")
forbidden = {"LD_PRELOAD", "LD_LIBRARY_PATH", "LD_AUDIT"}
for line_number, physical_line in enumerate(text.splitlines(), 1):
    line = physical_line[:-1] if physical_line.endswith("\r") else physical_line
    if "\\" in line:
        raise SystemExit(f"{path}:{line_number}: backslash is forbidden in environment files")
    if not line.strip(" \t") or line.lstrip(" \t").startswith(("#", ";")):
        continue
    match = assignment.fullmatch(line)
    if match is None:
        raise SystemExit(f"{path}:{line_number}: invalid environment assignment")
    name, encoded = match.groups()
    if name in forbidden:
        raise SystemExit(f"{path}:{line_number}: forbidden environment assignment: {name}")
    if encoded.startswith(("\"", "\x27")):
        quote = encoded[0]
        if len(encoded) < 2 or encoded[-1] != quote or quote in encoded[1:-1]:
            raise SystemExit(f"{path}:{line_number}: invalid quoted environment value")
        value = encoded[1:-1]
        expandable = quote == "\""
    else:
        if (encoded.startswith((" ", "\t")) or encoded.endswith((" ", "\t"))
                or "\"" in encoded or "\x27" in encoded):
            raise SystemExit(f"{path}:{line_number}: invalid environment value")
        value = encoded
        expandable = True
    reference = whole_reference.fullmatch(value) if expandable else None
    if reference is not None and reference.group(1) in assignments:
        value = assignments[reference.group(1)]
    assignments[name] = value

names = requested if requested else assignments.keys()
output = sys.stdout.buffer
for name in names:
    if name in assignments:
        output.write(name.encode("ascii") + b"=" + assignments[name].encode("utf-8") + b"\0")
' "$@"
}

# Parse the service binary's `--verify-staged-identity` line from stdin and print
# `<revision> <artifact_blake3>`; the binary owns the format (strategies/copy-trade/crates/service/src/main.rs).
parse_staged_identity() {
  python3 -c 'import re,sys
match=re.fullmatch(r"pe-service \S+ revision=([0-9a-f]{40}) config_identity=\S+ artifact_blake3=([0-9a-f]{64})\n?",sys.stdin.read())
if match is None: raise SystemExit(1)
print(*match.groups())'
}

# Keep the credential-bearing libpq URL out of argv and /proc/<pid>/cmdline; split it into libpq
# component variables while every caller supplies only non-secret psql options on the command line.
# libpq does not expand a connection URL placed in PGDATABASE (verified against PostgreSQL 16:
# it dials the local socket instead). `pg_url_env VARIABLE_NAME` reads the URL from the named
# environment variable inside the parser itself and prints shell-quoted `export` assignments for
# the libpq variables; `psql_url VARIABLE_NAME [psql args...]` evaluates them inside a child shell
# that then replaces itself with psql. Neither the URL nor `PGPASSWORD=...` appears in any process
# argument list, function argument, or shell trace.
pg_url_env() {
  local url_variable=$1
  export "$url_variable"
  python3 -c '
import os, shlex, sys, urllib.parse as u
p = u.urlsplit(os.environ[sys.argv[1]].strip())
if p.scheme not in ("postgres", "postgresql"):
    raise SystemExit("database URL must use the postgres scheme")
q = dict(u.parse_qsl(p.query))
pairs = [("PGHOST", p.hostname or ""), ("PGPORT", str(p.port) if p.port else ""),
         ("PGUSER", u.unquote(p.username or "")), ("PGPASSWORD", u.unquote(p.password or "")),
         ("PGDATABASE", u.unquote(p.path.lstrip("/")) or "postgres"), ("PGSSLMODE", q.get("sslmode", ""))]
for key, value in pairs:
    if value:
        print(f"export {key}={shlex.quote(value)}")
' "$url_variable"
}

psql_url() {
  local url_variable=$1; shift
  bash -c 'eval "$(cat <&3)"; exec 3<&-; exec psql "$@"' psql "$@" 3< <(pg_url_env "$url_variable")
}

psql_service_db() {
  export SUPABASE_DB_URL
  python3 -c 'import os,sys
raise SystemExit(0 if os.environ.get(sys.argv[1]) else 1)' SUPABASE_DB_URL ||
    die "SUPABASE_DB_URL is required"
  psql_url SUPABASE_DB_URL "$@"
}

# Observe the canonical privileged census used by the #545 rehearsal. The database query lives
# here so both before/after observations and the psql-shim scenario harness exercise the same row
# contract. The digest covers C-ordered
# `account_id|requested_live_mode|effective_live_mode\n` records; the final field is 1 only when
# account IDs are canonical and unique and both modes are `off` on every row.
account_census_observation() {
  local rows
  rows=$(psql_service_db -v ON_ERROR_STOP=1 -Atc \
    'select account_id, requested_live_mode, effective_live_mode
       from public.accounts
      order by account_id collate "C";') || return
  printf '%s' "$rows" | python3 -c '
import hashlib, re, sys

raw = sys.stdin.read()
rows = [] if not raw else [line.split("|") for line in raw.splitlines()]
if any(len(row) != 3 for row in rows):
    raise SystemExit("account census row has an invalid shape")
identities = [row[0] for row in rows]
canonical = "".join("|".join(row) + "\n" for row in sorted(rows))
safe = (
    all(re.fullmatch(r"[a-z0-9_-]{1,32}", identity) is not None for identity in identities)
    and len(identities) == len(set(identities))
    and all(requested == "off" and effective == "off"
            for _, requested, effective in rows)
)
print(len(rows), hashlib.sha256(canonical.encode("utf-8")).hexdigest(), int(safe))
'
}

# Preflight emits a receipt only for a safe observation. The final observer uses the richer
# observation directly so an unsafe after-census is still hash-bound into failing evidence.
account_census_receipt() {
  local observation count digest safe
  observation=$(account_census_observation) || return
  read -r count digest safe <<< "$observation"
  [[ "$count" =~ ^[0-9]+$ && "$digest" =~ ^[0-9a-f]{64}$ && "$safe" =~ ^[01]$ ]] || {
    echo "account census observation is malformed" >&2
    return 1
  }
  [[ "$safe" == 1 ]] || {
    echo "account census contains a non-canonical, duplicate, or non-off account" >&2
    return 1
  }
  printf '%s %s\n' "$count" "$digest"
}

manifest_get() {
  python3 -c 'import json,sys
value=json.load(open(sys.argv[1], encoding="utf-8"))
for part in sys.argv[2].split("."):
    value=value[part]
if isinstance(value, bool): print(str(value).lower())
elif value is None: print("")
elif isinstance(value, (dict,list)): print(json.dumps(value, sort_keys=True, separators=(",",":")))
else: print(value)' "$MANIFEST" "$1"
}

manifest_requires_archive_columns() {
  python3 -c 'import json,sys
value=json.load(open(sys.argv[1], encoding="utf-8"))
durable=("archive_counts" in value or
         value.get("state") in {"reset","switched","started","verified"})
raise SystemExit(0 if durable else 1)' "$MANIFEST"
}

atomic_manifest_json() {
  local json=$1 boundary=$2
  maybe_crash "before-manifest-$boundary"
  # #626: the payload arrives on STDIN, never argv. Linux caps ONE argv element at MAX_ARG_STRLEN
  # (32 pages = 131,072 bytes), independent of the much larger ARG_MAX, and a financial-era
  # preparation carries the full membership proof binding -- 21,711,795 bytes for a 26-wallet
  # membership. As an argument that is E2BIG; the activation died here right after the expensive
  # post-stop prepare had already succeeded. A shell variable has no such limit and `printf` is a
  # builtin, so nothing is exec'd with the payload. The atomic replace and both fsyncs below are
  # unchanged, and the crash boundaries stay outside this call exactly as before.
  printf '%s' "$json" | python3 -c 'import json,os,sys
path=sys.argv[1]
value=json.loads(sys.stdin.read())
parent=os.path.dirname(path) or "."
tmp=os.path.join(parent, ".pe-activation.tmp.%d" % os.getpid())
with open(tmp, "w", encoding="utf-8") as handle:
    json.dump(value, handle, sort_keys=True, separators=(",",":"))
    handle.write("\n")
    handle.flush()
    os.fsync(handle.fileno())
os.chmod(tmp, 0o600)
os.replace(tmp, path)
directory=os.open(parent, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
try: os.fsync(directory)
finally: os.close(directory)' "$MANIFEST"
  maybe_crash "$boundary"
  maybe_crash "after-manifest-$boundary"
}

manifest_advance() {
  local state=$1 patch=${2:-'{}'}
  local json
  json=$(python3 -c 'import json,sys
path,state,patch=sys.argv[1:]
value=json.load(open(path, encoding="utf-8"))
delta=json.loads(patch)
value.update(delta)
value["state"]=state
print(json.dumps(value, sort_keys=True, separators=(",",":")))' \
    "$MANIFEST" "$state" "$patch")
  atomic_manifest_json "$json" "$state"
}

manifest_patch_boundary() {
  local boundary=$1 patch=$2 json
  # #626: patch on stdin, manifest by path. Same argv ceiling as `atomic_manifest_json`.
  json=$(printf '%s' "$patch" | python3 -c 'import json,sys
path=sys.argv[1]
value=json.load(open(path, encoding="utf-8"))
value.update(json.loads(sys.stdin.read()))
print(json.dumps(value, sort_keys=True, separators=(",",":")))' "$MANIFEST")
  atomic_manifest_json "$json" "$boundary"
}

atomic_adopt() {
  local source=$1 destination=$2 mode=$3 boundary=$4 expected=${5:-} actual enforce_expected=false
  if [[ -z "$expected" ]]; then
    expected=$(sha256_file "$source")
  else
    [[ "$expected" =~ ^[0-9a-f]{64}$ ]] || die "invalid expected hash for $destination"
    enforce_expected=true
  fi
  if [[ -f "$destination" ]]; then
    actual=$(sha256_file "$destination")
    if [[ "$actual" == "$expected" && "$(stat -c '%a' "$destination")" == "${mode#0}" ]]; then
      return 0
    fi
  fi
  mkdir -p "$(dirname "$destination")"
  python3 -c 'import hashlib,os,subprocess,sys
source,destination,mode,expected,enforce_expected=sys.argv[1:]
parent=os.path.dirname(destination) or "."
tmp=os.path.join(parent, ".pe-adopt.tmp.%d" % os.getpid())
try:
    subprocess.run(["cp", "--sparse=always", "--", source, tmp], check=True)
    with open(tmp, "rb") as handle:
        digest=hashlib.sha256()
        for chunk in iter(lambda: handle.read(1024 * 1024), b""): digest.update(chunk)
        actual=digest.hexdigest()
        if enforce_expected == "true" and actual != expected:
            raise SystemExit(f"source hash changed before adoption of {destination}")
        os.fsync(handle.fileno())
    os.chmod(tmp, int(mode, 8))
    os.replace(tmp, destination)
except BaseException:
    try: os.unlink(tmp)
    except FileNotFoundError: pass
    raise
directory=os.open(parent, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
try: os.fsync(directory)
finally: os.close(directory)' "$source" "$destination" "$mode" "$expected" "$enforce_expected"
  actual=$(sha256_file "$destination")
  [[ "$actual" == "$expected" ]] || die "adopted hash mismatch for $destination"
  maybe_crash "$boundary"
}

process_runs_service() {
  # Ownership of what runs NOW, from the process itself (lossless, no unit-file interpretation):
  #   argv  == exactly `<binary> <config>` (NUL-split; empty elements kept)
  #   environ: every variable the installed environment file defines under `env_file_values` data
  #   semantics (earlier whole-value `${NAME}` references resolved, as the unit's `set -a; source`
  #   does) is present with an equal value, and every extra name is
  #   one of the exact systemd-injected names observed for the production unit or one of the unit's
  #   `bash -c` wrapper's own variables. PWD, SHLVL, OLDPWD, and _ are stripped from the expected set
  #   because they do not affect the binary; cwd is proved independently from /proc/<pid>/cwd.
  local expected_binary=$1 expected_config=$2 expected_env=$3 working=$4 pid=$5
  python3 -c 'import os,sys
expected_binary,expected_config,expected_env,working,pid,proc_root=sys.argv[1:]
def norm(path):
    return os.path.normpath(path if os.path.isabs(path) else os.path.join(working, path))
with open("%s/%s/cmdline" % (proc_root, pid), "rb") as handle:
    raw=handle.read()
if raw.endswith(b"\0"):
    raw=raw[:-1]
argv=[part.decode() for part in raw.split(b"\0")]
if not (len(argv) == 2 and argv[0] == expected_binary and norm(argv[1]) == os.path.normpath(expected_config)):
    raise SystemExit(1)
def parse_environment(raw):
    entries={}
    for part in raw.rstrip(b"\0").split(b"\0"):
        if not part:
            continue
        if b"=" not in part:
            raise SystemExit(1)
        name,value=part.split(b"=",1)
        if name in entries:
            raise SystemExit(1)
        entries[name]=value
    return entries
with open("%s/%s/environ" % (proc_root, pid), "rb") as handle:
    running=parse_environment(handle.read())
raw_expected=b"".join(iter(lambda: os.read(3, 65536), b""))
parts=raw_expected.split(b"\0")
if len(parts) < 2 or parts[-2:] != [b"__PE_ENV_FILE_PARSED__", b""]:
    raise SystemExit(1)
shell_own={b"_",b"PWD",b"SHLVL",b"OLDPWD"}
evaluated_environment=parse_environment(b"\0".join(parts[:-2]) + b"\0")
loader_overrides={b"LD_PRELOAD",b"LD_LIBRARY_PATH",b"LD_AUDIT"}
if loader_overrides & (running.keys() | evaluated_environment.keys()):
    raise SystemExit(1)
expected={name:value for name,value in evaluated_environment.items() if name not in shell_own}
missing=[name for name,value in expected.items() if running.get(name) != value]
injected={
    b"CREDENTIALS_DIRECTORY",b"HOME",b"INVOCATION_ID",b"JOURNAL_STREAM",b"LANG",b"LOGNAME",
    b"MEMORY_PRESSURE_WATCH",b"MEMORY_PRESSURE_WRITE",b"PATH",b"SHELL",b"SYSTEMD_EXEC_PID",b"USER",
    b"PWD",b"SHLVL",b"OLDPWD",b"_",
}
unknown=[name for name in running if name not in expected and name not in injected]
credential_ok=running.get(b"CREDENTIALS_DIRECTORY") == b"/run/credentials/pe-service.service"
raise SystemExit(0 if not missing and not unknown and credential_ok else 1)' \
    "$expected_binary" "$expected_config" "$expected_env" "$working" "$pid" "$PROC_ROOT" \
    3< <(env_file_values "$expected_env" && printf '__PE_ENV_FILE_PARSED__\0')
}

read_service_process_snapshot() {
  local output key value
  local active= pid= invocation= active_enter=
  output=$(systemctl show -p ActiveState -p MainPID -p InvocationID -p ActiveEnterTimestamp pe-service) ||
    return 1
  while IFS='=' read -r key value; do
    case "$key" in
      ActiveState) active=$value ;;
      MainPID) pid=$value ;;
      InvocationID) invocation=$value ;;
      ActiveEnterTimestamp) active_enter=$value ;;
    esac
  done <<< "$output"
  [[ -n "$active" && -n "$pid" && -n "$invocation" && -n "$active_enter" ]] || return 1
  SERVICE_SNAPSHOT_ACTIVE=$active
  SERVICE_SNAPSHOT_PID=$pid
  SERVICE_SNAPSHOT_INVOCATION=$invocation
  SERVICE_SNAPSHOT_ACTIVE_ENTER=$active_enter
}

verify_installed_unit_owner() {
  # Ownership is proved from one stable manager snapshot plus the running process, never from unit-file
  # syntax. The same checks run on the NEW process in `verified`, so what the unit starts after the switch
  # is proved, not parsed.
  local active enabled pid invocation active_enter working running
  [[ -f "$SERVICE_CONFIG" && -f "$SERVICE_ENV" && -f "$SERVICE_BINARY" ]] ||
    die "one or more installed service artifacts are absent"
  active=$(systemctl_active_state pe-service)
  enabled=$(systemctl_enabled_state pe-service)
  [[ "$active" == true ]] || die "installed pe-service is not active"
  [[ "$enabled" == true ]] || die "installed pe-service is not enabled"
  read_service_process_snapshot || die "could not read the pe-service process snapshot"
  active=$SERVICE_SNAPSHOT_ACTIVE
  pid=$SERVICE_SNAPSHOT_PID
  invocation=$SERVICE_SNAPSHOT_INVOCATION
  active_enter=$SERVICE_SNAPSHOT_ACTIVE_ENTER
  [[ "$active" == active ]] || die "installed pe-service is not active"
  [[ "$pid" =~ ^[1-9][0-9]*$ ]] || die "pe-service has no MainPID"
  [[ "$(systemctl show pe-service -p NeedDaemonReload --value)" == no ]] ||
    die "pe-service unit files differ from the loaded configuration (daemon-reload pending)"
  working=$(readlink "$PROC_ROOT/$pid/cwd") || die "could not read pe-service process cwd"
  [[ "$(realpath -m "$working")" == "$SERVICE_ROOT" ]] ||
    die "pe-service process cwd is $working, expected $SERVICE_ROOT"
  running=$(sha256_file "$PROC_ROOT/$pid/exe")
  [[ "$running" == "$(sha256_file "$SERVICE_BINARY")" ]] ||
    die "running pe-service is not the installed binary"
  process_runs_service "$SERVICE_BINARY" "$SERVICE_CONFIG" "$SERVICE_ENV" "$working" "$pid" ||
    die "running pe-service does not run the installed binary, service config and environment"
  read_service_process_snapshot || die "could not re-read the pe-service process snapshot"
  [[ "$SERVICE_SNAPSHOT_ACTIVE" == "$active" && "$SERVICE_SNAPSHOT_PID" == "$pid" &&
     "$SERVICE_SNAPSHOT_INVOCATION" == "$invocation" &&
     "$SERVICE_SNAPSHOT_ACTIVE_ENTER" == "$active_enter" ]] ||
    die "pe-service process snapshot changed during ownership proof"
}

# Read-only proof of the complete pre-financial-era database contract (#545). Both the publishable-
# key rehearsal and the financial-era driver call this owner so callable signatures, grants, and the
# Legacy17 hot-config inventory cannot drift between the rehearsal and the Start boundary.
verify_legacy_service_contract() {
  psql_service_db -v ON_ERROR_STOP=1 <<'SQL'
set search_path = public, pg_catalog;
do $$
declare
  function_name text;
  expected_functions constant text[] := array[
    'commit_fill(text,text,text,text,integer,text,bigint,text,bigint,bigint)',
    'commit_fill_v2(text,text,text,text,integer,text,bigint,text,bigint,bigint)',
    'apply_resolution(text,jsonb,text,bigint)',
    'apply_resolution_v2(text,jsonb,bigint)',
    'service_watchlist_replace_v1(timestamp with time zone,jsonb)',
    'account_set_effective_mode(text,text,text,text)'
  ];
  legacy_keys constant text[] := array[
    'active_watchlist_size','mode','max_fill_price','min_fill_price',
    'min_resolution_horizon_secs','max_resolution_horizon_secs','fill_mode',
    'price_impact_cap_bps','flip_human_approved',
    'kelly_fraction_above_default_human_approved','polymarket_fee_rate',
    'kelly_fraction_override','per_trade_cap','slippage_rate','sizing_mode',
    'sizing_dollar_usd','sizing_contracts'
  ];
begin
  if (select rolbypassrls from pg_roles where rolname = 'anon') is distinct from false then
    raise exception 'anon must exist and must not bypass RLS';
  end if;
  if (select rolbypassrls from pg_roles where rolname = 'service_role') is distinct from true then
    raise exception 'service_role must exist and bypass RLS';
  end if;

  if exists (
    select signature from unnest(expected_functions) signature
    except
    select p.oid::regprocedure::text
      from pg_proc p
     where p.pronamespace = 'public'::regnamespace
       and p.proname in (
       'commit_fill','commit_fill_v2','apply_resolution','apply_resolution_v2',
       'service_watchlist_replace_v1','account_set_effective_mode'
     )
  ) or exists (
    select p.oid::regprocedure::text
      from pg_proc p
     where p.pronamespace = 'public'::regnamespace
       and p.proname in (
       'commit_fill','commit_fill_v2','apply_resolution','apply_resolution_v2',
       'service_watchlist_replace_v1','account_set_effective_mode'
     )
    except
    select signature from unnest(expected_functions) signature
  ) then
    raise exception 'pre-Start callable-function inventory differs from Legacy17';
  end if;

  foreach function_name in array expected_functions loop
    if has_function_privilege('anon', function_name, 'EXECUTE') then
      raise exception 'anon unexpectedly has EXECUTE on %', function_name;
    end if;
    if not has_function_privilege('service_role', function_name, 'EXECUTE') then
      raise exception 'service_role lacks EXECUTE on %', function_name;
    end if;
  end loop;

  if exists (
       select key from service_config
       except
       select key from unnest(legacy_keys || array['risk_halt_release_hash']::text[]) key
     )
     or exists (
       select key from unnest(legacy_keys) key
        where key <> 'kelly_fraction_override'
       except select key from service_config
     )
     or (select count(*) from service_config where key = 'kelly_fraction_override') > 1 then
    raise exception 'service_config does not match the Legacy17 contract';
  end if;
  if (select count(*) from service_config where key = 'risk_halt_release_hash') > 1
     or exists (
       select 1 from service_config
        where key = 'risk_halt_release_hash'
          and (value_type <> 'text' or value !~ '^[0-9a-f]{64}$')
     ) then
    raise exception 'optional risk_halt_release_hash is malformed';
  end if;
end $$;
SQL
}

activation_archive_counts() {
  # The archive tables gain `activation_id` only when archive_paper_state.sql first runs (`add column if
  # not exists`); the deployed database had no such column before the first activation (EVIDENCE F7
  # addendum). A missing column means no stamped rows, by definition — never a query error.
  local activation_id=$1 durable_reset=$2 present
  present=$(psql_service_db -v ON_ERROR_STOP=1 -Atc \
    "select count(*) from information_schema.columns where table_schema='public' and column_name='activation_id'
       and table_name in ('paper_fills_archive','settled_markets_archive','paper_positions_archive','paper_bankroll_archive','fill_market_snapshots_archive');") ||
    return 1
  case "$present" in
    0)
      [[ "$durable_reset" == false ]] ||
        die "archive stamp column missing after a durable reset"
      echo '0 0 0 0 0'
      return 0
      ;;
    5) ;;
    *)
      if [[ "$durable_reset" == true ]]; then
        die "archive stamp column missing after a durable reset"
      fi
      die "activation_id is present on $present of the five archive tables"
      ;;
  esac
  psql_service_db -v ON_ERROR_STOP=1 -Atc \
    "select (select count(*) from paper_fills_archive where activation_id='$activation_id') || ' ' ||
            (select count(*) from settled_markets_archive where activation_id='$activation_id') || ' ' ||
            (select count(*) from paper_positions_archive where activation_id='$activation_id') || ' ' ||
            (select count(*) from paper_bankroll_archive where activation_id='$activation_id') || ' ' ||
            (select count(*) from fill_market_snapshots_archive where activation_id='$activation_id');"
}

activation_archive_stamp_exists() {
  local counts=$1 fills settled positions bankroll snapshots
  read -r fills settled positions bankroll snapshots <<< "$counts"
  [[ "$fills" =~ ^[0-9]+$ && "$settled" =~ ^[0-9]+$ && "$positions" =~ ^[0-9]+$ &&
     "$bankroll" =~ ^[0-9]+$ && "$snapshots" =~ ^[0-9]+$ ]] ||
    die "invalid activation archive counts: $counts"
  ((fills + settled + positions + bankroll + snapshots > 0))
}

activation_archive_counts_match_pre_reset() {
  local counts=$1 recorded
  recorded=$(manifest_get pre_reset_live_counts)
  python3 -c 'import json,sys
counts=[int(value) for value in sys.argv[1].split()]
if len(counts) != 5: raise SystemExit(1)
recorded=json.loads(sys.argv[2])
keys=["paper_fills","settled_markets","paper_positions","paper_bankroll","fill_market_snapshots"]
raise SystemExit(0 if counts == [int(recorded[key]) for key in keys] else 1)' \
    "$counts" "$recorded"
}

# The empty form of every EDGE-framed log the service opens (paper.log, live_journal.log,
# source_events.log) is exactly the 5-byte header MAGIC "EDGE" + version 0x01.
log_is_header_only() {
  [[ -f "$1" && "$(stat -c %s "$1")" == 5 && "$(head -c 5 "$1" | od -An -tx1 | tr -d ' \n')" == 4544474501 ]]
}

systemctl_enabled_state() {
  local output status=0
  output=$(systemctl is-enabled "$1" 2>/dev/null) || status=$?
  case "$output" in
    enabled) [[ "$status" == 0 ]] || die "systemctl is-enabled failed for $1"; echo true ;;
    disabled) [[ "$status" == 1 ]] || die "systemctl is-enabled failed for $1"; echo false ;;
    *) die "could not prove $1 enablement from systemctl is-enabled: ${output:-<no output>}" ;;
  esac
}

systemctl_active_state() {
  local output status=0
  output=$(systemctl is-active "$1" 2>/dev/null) || status=$?
  case "$output" in
    active) [[ "$status" == 0 ]] || die "systemctl is-active failed for $1"; echo true ;;
    inactive|failed) [[ "$status" == 3 ]] || die "systemctl is-active failed for $1"; echo false ;;
    *) die "could not prove $1 activity from systemctl is-active: ${output:-<no output>}" ;;
  esac
}
