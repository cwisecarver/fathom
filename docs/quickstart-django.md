# Quickstart — Django on fathom

Get a Django app talking to a fathom-served tenant through the
[`django-fathom`](https://github.com/cwisecarver/django-fathom) package. Its backend,
`django_fathom.backend`, is Django's own SQLite backend with only the driver swapped for
`libsql-client`, so the schema editor, introspection and SQL compilation are whatever your Django
ships. The package also does per-request tenant routing: a `shard_id=` queryset kwarg, runtime
shard aliases with an LRU bound, and a fail-closed database router.

This page starts with the **single-tenant-per-Django-process** pattern, the simplest shape, and
then covers [multi-tenant routing](#multi-tenant-routing).

Pairs with the eval stack ([`deploy/compose/README.md`](../deploy/compose/README.md)) and the proven
validation harness (`test/django_validation/`).

## 0. Bring up fathom

Use the eval stack (`cd deploy/compose && docker compose up --build`) or `iex -S mix phx.server` in
dev. You need the Hrana endpoint reachable on `:8080`.

## 1. Provision the tenant's shard

```bash
curl -su admin:admin -X POST http://localhost:4000/api/tenants \
  -H 'content-type: application/json' -d '{"shard_id": "acme"}'
# -> {"shard_id":"acme","url":"libsql://acme.localhost","auth_token":"…","auth_required":false,"warnings":[]}
```

The shard is `acme`, selected by the **Host subdomain** `acme.localhost`. (In dev without the eval
stack, fathom's `:default_shard` is `demo`, so `ws://localhost:8080` routes to `demo` — the harness
default.)

## 2. Point Django at it

```bash
pip install "git+https://github.com/cwisecarver/django-fathom"
```

It pulls in Django (5.2 or later) and `libsql-client` 0.3.1. The package is not on PyPI; the git
URL is the install.

The only non-default thing in a stock Django project is `DATABASES`:

```python
# settings.py
DATABASES = {
    "default": {
        "ENGINE": "django_fathom.backend",
        # Host subdomain selects the shard. ws:// = plaintext WebSocket Hrana (eval).
        "NAME": "ws://acme.localhost:8080",
        # With HRANA_AUTH=required, pass the token from step 1:
        # "OPTIONS": {"auth_token": os.environ["FATHOM_AUTH_TOKEN"]},
    }
}
```

For TLS (production), use `wss://acme.fathom.example` (the LB terminates TLS; see
[`deploy-cluster.md`](deploy-cluster.md)) and set `auth_token` when `HRANA_AUTH=required`
([`auth.md`](auth.md)).

## 3. Migrate and query

```bash
python manage.py migrate      # applies over Hrana; fathom auto-captures the DDL into a fleet version
python manage.py runserver
```

An unchanged Django app now reads/writes its tenant's SQLite shard over the network. fathom captures
the migrations it serves into fleet versions (`Fathom.Migrator.list/0`) so the same schema can be
rolled fleet-wide — the migration engine story is [`migration.md`](migration.md).

## Schema rollout & the mixed window (`MIGRATE_ON_TOUCH`)

When you ship a new migration, fathom captures it as a fleet version and rolls it onto tenants
blue/green. Between the release and convergence, a **cold** tenant (idle, flushed to S3) is still at
the old version until something migrates it. Django's expand-contract discipline makes serving the
old schema *correct* in that window (the same discipline `docs/migration.md` enforces) — the
question is only *when* each cold tenant converges, and who pays. Three modes (`MIGRATE_ON_TOUCH`):

| Mode | First request to a cold laggard | Convergence | Cost |
|---|---|---|---|
| `off` (default) | served at vN-1, unblocked | the hourly reconcile cron | up to ~1h of stale-schema reads on untouched cold tenants |
| `async` | served at vN-1, unblocked; the migration is **enqueued** | next job cycle after first touch | none inline — a background job per touched laggard |
| `inline` | **blocks** on the full blue/green migration (drain + copy + replay + S3 round-trips) | immediate | multi-second first-request latency per cold laggard after a release |

**Recommendation:** `async` is the middle ground — no multi-second inline tail *and* touched tenants
converge promptly (the untouched cold tail still rides the reconcile cron). Use `inline` only if you
cannot tolerate any old-schema read; `off` if your tenants are rarely cold and the hourly cron is
fine. `async`/`inline` add a per-checkout directory read (the documented hot-path exception), so
leave the default `off` unless you're rolling migrations.

## Multi-tenant routing

A SaaS serves many tenants from one Django deployment. fathom's model is **one shard per tenant,
selected by Host subdomain**, so one Django database alias is one tenant. `django-fathom` registers
those aliases at runtime and routes each query by a `shard_id=` passed in ordinary queryset
parameters:

```python
# settings.py
# No default database: a query that names no shard is an error, not a silent read of a shared one.
DATABASES = {"default": {}}
DATABASE_ROUTERS = ["django_fathom.router.ShardRouter"]
FATHOM_WS_URL = "ws://{shard_id}.localhost:8080"   # the shard id becomes the subdomain
FATHOM_MAX_ALIASES = 100                            # LRU cap on live tenant aliases

# models.py
from django_fathom import TenantManager

class Project(models.Model):
    name = models.CharField(max_length=200)
    objects = TenantManager()

# anywhere
Project.objects.filter(shard_id="acme", name__contains="x")
project.tasks.create(title="ship it")       # follows the instance: stays on acme, no shard_id
```

A query with no `shard_id` and no instance to inherit one from raises `ShardRequired`; relations
across shards are refused. Migrate each tenant explicitly
(`call_command("migrate", database=alias_for("acme"))`), or let fathom's migration engine roll a
captured version across the fleet ([`django-migrations.md`](django-migrations.md)). With
`HRANA_AUTH=required`, set `FATHOM_TOKEN_PROVIDER` to a callable that mints per-shard tokens from
fathom's control plane; `django_fathom.middleware.FathomScopeMiddleware` makes each request
read-only (`:ro` token) until a view asks for `rw`. The package README covers the connection
lifecycle, the LRU cap's sizing rule, and ASGI.

Provision/list/suspend/delete tenants through the control-plane API
([`tenant-lifecycle.md`](tenant-lifecycle.md), `/api/tenants`).

## Known constraints

- **Python 3.12 or 3.13.** 3.14 removed `sqlite3.dbapi2.version`, which `libsql-client` 0.3.1
  reads at import.
- **Django 5.2 or later.** Django 5.0 and earlier introspect constraints with double-quoted string
  literals, which fathom's SQLite rejects (it is built with `SQLITE_DQS=0`, SQLite's
  recommendation).
- **`libsql-client` 0.3.1 exactly.** `django_fathom.backend` works around two bugs in it that lose
  data without an error: `fetchmany` drops the row after each full 100-row chunk, and after a
  nested `atomic()` rolls back the driver skips the outer `COMMIT`.
- **Do not use `django-libsql` 0.1.3.** It runs on that same driver without either fix, and it
  breaks on Django 5.1+ (`index_together`). Earlier versions of this page recommended it.

Django's own test suite was compared against stock SQLite on 2026-12-12 (19,784 tests on 6.1.4,
18,240 on 5.2.20). Of its fathom-side differences, raw cursors returning dates and bools as
strings and ints is fixed (fathom sends each column's declared type since `a1a686c3`; those tests
now pass). One remains by design: a double-quoted name that matches no column is an error rather
than a string literal (the same `SQLITE_DQS=0`). Separately, a BLOB whose bytes are valid UTF-8
reaches a raw cursor as `str` (the backend converts it back for `BinaryField`).

The end-to-end proof (a Django project migrating + doing ORM CRUD over fathom, with the migrations
auto-captured, plus a 44-probe ORM parity run against stock SQLite) is `test/django_validation/`.
Run it as the reference integration.

### Django's SQLite UDFs — supplied by `fathom_udf` (expert review #19)

Django's SQLite backend registers **54** Python functions on every **client** connection. Over
Hrana the SQL crosses the wire and is compiled by **fathom's** SQLite, so for a long time
they did not exist there: basic CRUD worked and the first date/regex lookup raised
`OperationalError: no such function: django_date_extract`, an error that reads like a client bug.

**As of 2026-08-05 all 54 resolve.** 19 come from SQLite itself (the 18 math functions, because this
build sets `SQLITE_ENABLE_MATH_FUNCTIONS`, plus `SIGN`). The other **35 are supplied by
`fathom_udf`**, a loadable SQLite extension built from `native/fathom_udf` and loaded onto every
shard connection.

Nothing to configure — an unchanged Django app gets them. `__year`, `__date`, `TruncMonth`,
`__regex`, `DurationField` arithmetic, `StdDev`/`Variance` all work.

| Django code | Function | Supplied by |
|---|---|---|
| `.filter(created__year=…)`, `__month`, `__day`, `__hour`, `__week_day` | `django_date_extract`, `django_datetime_extract` | extension |
| `.filter(created__date=…)`, `__time` | `django_datetime_cast_date`, `django_datetime_cast_time` | extension |
| `TruncMonth/TruncDay/TruncDate(...)` — every time-series chart | `django_date_trunc`, `django_datetime_trunc`, `django_time_trunc` | extension |
| `.filter(field__regex=…)`, `__iregex` | `regexp` | extension |
| `F()` arithmetic on a `DurationField` | `django_format_dtdelta`, `django_timestamp_diff`, `django_time_diff` | extension |
| `LPad`, `RPad`, `Repeat`, `Reverse` | `LPAD`, `RPAD`, `REPEAT`, `REVERSE` | extension |
| `MD5`, `SHA1`…`SHA512` | same names | extension |
| `StdDev`, `Variance` | `STDDEV_POP/SAMP`, `VAR_POP/SAMP` | extension |
| `BitAnd`, `BitOr`, `BitXor`, `ANY_VALUE` | `BIT_AND`, `BIT_OR`, `BIT_XOR`, `ANY_VALUE` | extension |
| `UUIDV4()`, `UUIDV7()`, `Random()` | `UUIDV4`, `UUIDV7`, `RAND` | extension |
| `**` / `Power()`, `Log`, trig | `POWER`, `LOG`, … | SQLite build |

#### Timezones work, including DST

The six `tzname`-taking functions need a timezone **database** server-side, and they are the ones
ordinary apps hit first — `USE_TZ` has defaulted to `True` since Django 5.0.
`fathom_udf` bundles the IANA database (via `chrono-tz`), so there is no
`/usr/share/zoneinfo` dependency and a slim container behaves like a dev box.

Verified against Django's own behaviour: zone conversion happens *before* truncation (so
`TruncDay` on a UTC timestamp near midnight gives the tenant's local day), half-hour and
quarter-hour offsets are exact, the ambiguous hour when DST ends takes the first occurrence
(Python's `fold=0`), and the nonexistent hour when DST starts resolves rather than erroring. A
zone with one fixed offset, which Django sends as its bare offset (`ZoneInfo("Etc/GMT+10")` as
`-10`), is read the way Django reads it on Python 3.11+ (fixed 2026-12-13, `c85851cd`).

#### How it is loaded, and why that is safe

Loading requires SQLite's extension mechanism, which is **arbitrary code execution** if left
enabled — one `SELECT load_extension('/tmp/evil.so')` from a tenant would be below every guard
fathom has. So `Fathom.Shard.Extension` **enables it, loads exactly this file, and disables it
again** before the connection is used, on every handle including read-only ones. A failure to
re-disable fails the open rather than degrading. `test/fathom/shard/extension_test.exs` asserts the
tenant-side outcome (`not authorized`) rather than trusting the sequence.

The Django functions (`django_*`, `LPAD`…`REVERSE`, the hashes, `regexp`, `BITXOR`, `COT`, the
aggregates) are pure: no filesystem, no network, no node state a statement can observe. The extension
also carries non-pure `fathom_*` functions (connection-state readers and the engine's own handlers and
registries) — each is `DIRECTONLY` or reports only the calling connection's state; the full table with
every flag is in [component-notes](component-notes.md) ("Django UDF compatibility").

#### Configuration

| `SQLITE_EXTENSION` | Effect |
|---|---|
| unset (default) | load `priv/sqlite_ext/` if the artifact is there |
| `false` | disable — restores the pre-#19 `no such function` behaviour |
| a path | load that file instead |

The artifact is built by `mix compile` (via `mix compile.fathom_udf`) and needs a Rust toolchain.
**Without cargo the build SKIPS rather than fails** — fathom still compiles and runs, Django's UDFs
are just absent. It prints a line saying so; a silent skip is how "works on my machine" starts.

#### Cost

Measured 2026-08-05 (same tree, extension on vs off, back to back): **+39 µs on stream open**
(374 → 413 µs, the `dlopen` plus 35 function registrations) and **no change to per-query latency**
(`hrana_rt_us` 90 → 91 µs, noise). Since a stream serves many queries, the amortized cost is
negligible. Memory per served shard rises ~4%.

#### Fidelity — measured against Django, three ways

Compatibility here is a measurement, not a claim. Three differential suites, each generated by
running the reference implementation rather than by hand-writing what it is believed to do:

| Suite | Compares | Cases |
|---|---|---|
| `native/fathom_udf/tests/oracle.rs` | each `_sqlite_*` function's return value | 13,893 |
| `native/fathom_udf/tests/re_oracle.rs` | `regexp` against CPython's `re.search` | 18,839 |
| `test/fathom/django_sql_parity_test.exs` | **whole queries** against Django's backend | 119 |

The third is the strongest: it opens a real Python `sqlite3` connection, registers Django's UDFs on
it exactly as `django/db/backends/sqlite3/base.py` does, runs whole queries, and requires fathom to
return identical rows **and identical `typeof()`**. That covers what per-function comparison
structurally cannot — result types, which rows a `WHERE` clause returns, GROUP BY/ORDER BY, and
NULL columns.

Between them these found **eight real bugs** that hand-written expectations had missed, including
`django_format_dtdelta` returning text where Django returns a number, `date - timedelta` moving the
date a day when Python does not, and the `regexp` case below.

##### `regexp` is Python's `re`, not Rust's `regex`

Django's `__regex` / `__iregex` are `re.search`. Rust's `regex` crate differs from it in two ways,
and the second is the dangerous one:

- **Rejected patterns.** Lookahead `(?=)`, lookbehind `(?<=)` and backreferences `\1` are ordinary
  Python and are compile errors in `regex`. A queryset got an error where Django returned rows.
- **A silently opposite answer.** Python's `$` (without `re.MULTILINE`) matches at the end of the
  string *or just before a trailing newline*; Rust's matches only at the very end. So
  `re.search("^[a-z0-9-]+$", "a-slug-1\n")` is `True` in Django and was `false` here — same pattern,
  same subject, no error. Any text arriving from a form or a file carries that newline.

`native/fathom_udf/src/pyre.rs` closes both: `fancy-regex` for the backtracking constructs, plus a
translation layer for the tokens the two engines read differently (`$` → `(?=\n?\z)`, or the
lookaround-free `(?:\n?\z)` when nothing can follow it; `\Z` → `\z`; `(?P=name)` → `\k<name>`;
`\w`/`\W` → Python's letters-plus-numbers; `\<`/`\>` → literals; and the class members `[`, `&&`,
`~~`, `--` that Python takes literally). Verified against 18,839 CPython-generated cases, including a
seeded random-pattern family that must agree on every case.

**Where `regexp` still differs from Python** (each is a pinned entry in
`generate_re_cases.py`'s `KNOWN_DIVERGENCES`; the replay fails if one stops differing):

- *Django raises, fathom answers* — syntax CPython rejects that the engine accepts: `(?<name>…)`,
  variable-width lookbehind, `\e \G \h \K \R \p{…} \x{41} \z`, `a{2}{3}`, a global flag in the middle
  of a pattern. A query that works on Django works here.
- *`\b` uses the engine's idea of a word character.* A pattern with no `\b`/`\B` gets Python's `\w`
  (letters + numbers: a combining mark is not a word character, `²` and `①` are). A pattern that uses
  `\b` keeps the engine's `\w` too, so the two agree with each other, but they differ from Python on
  combining marks and `No`-category digits.
- `\s` does not match U+001C–U+001F; `(?i)` does not equate `i`/`ı`/`İ`; octal escapes (`\0`,
  `\101`), `\N{NAME}` and the `(?a)` flag are not supported.
- Not pinned in the oracle (the random-pattern grammar avoids it): a quantified group that holds only
  an anchor (`(?:$){,2}`) is refused by the engine.

**Size limits.** A match cannot be interrupted once it starts, so `regexp` refuses a subject over
**256 KiB** (262,144 bytes) with an error for every pattern, and over **64 KiB** for a pattern that
uses lookaround or a backreference (those run on a backtracking engine). A subject exactly at the cap
still matches; one byte over errors with `text is N bytes, over the 262144-byte limit for regular
expressions`. **A Django `REGEXP` / `__regex` / `__iregex` over a text value larger than 256 KiB
therefore errors on fathom where Django answers** — a deliberate, fixed limit (a constant, not a
setting: it bounds one uninterruptible call to ~2.3 s for the slowest pattern measured, where the
previous 1 MiB cap allowed ~9 s; the interruptible-matcher alternative was declined). Raise the
question before relying on `__regex` over big text columns. A `regexp` call made after its
statement's deadline has passed fails with the timeout instead of starting (expert review
2026-11-07 #34, decision 2026-11-08).

The compiled-pattern cache holds **64 distinct patterns per node** (shared by all tenants,
least-recently-used out). A statement keeps its pattern — a constant or a bound parameter such as
Django's `WHERE col REGEXP ?` — compiled for all of its rows, so a scan compiles once however many
other patterns are in use; the cap matters between statements: a node whose hot set is more than 64
distinct patterns recompiles (~1.6 ms each) once per statement instead of hitting the cache. The cap
exists because each cached pattern's matcher keeps memory the engine's budget does not see — ~2.6 MiB
per (pattern, dirty-IO thread), 1.63 GiB worst case at the shipped `+SDio 10`
(`FathomUnaccountedRssGrowth` alerts on growth past that; expert review 2026-11-07 #75).

##### The two remaining differences, both deliberate

Both are cases where **Django raises and fathom answers**, so every query that works on Django works
here — the direction that matters. Documented in `native/fathom_udf/src/aggregates.rs` and asserted
explicitly in `django_sql_parity_test.exs` rather than tolerated:

- **`STDDEV_POP`/`VAR_POP` over a column containing NULL.** Django's aggregate step is
  `list.append`, so `statistics.pstdev` receives a `None` and raises `TypeError`. Reproducing that
  would mean a `StdDev` over any nullable column errors the tenant's query. We skip NULLs, as every
  other SQL engine does.
- **A degenerate group** (`VAR_SAMP` over one row). `statistics.variance` raises; we return NULL, as
  PostgreSQL does.

These are not reproduced faithfully on purpose. They are Python-library behaviour rather than
intended Django semantics, and matching them would mean shipping a crash. If you need bit-exact
parity including the crashes, note it — it is a change to `aggregates.rs`, not a redesign.

## Write chattiness — what actually costs you money

A flush uploads the **whole** shard object, but it is **write-gated**: a clean shard never PUTs.
So your S3 bill tracks *how many distinct flush windows contain at least one write*, not query
volume and not shard count. Bytes are free (S3 ingress), so a 20 MB shard and a 20 KB shard cost
the same per flush.

**Measured against real Django 5.0.6** with the stock `startproject` middleware, counting rows
actually changed per request (the same `sqlite3_changes() > 0` signal fathom uses — see
`Fathom.ShardExecutor.wrote?/2`):

| Request | Dirties the shard? |
|---|---|
| Anonymous page view | no — issues **no queries at all** |
| Login | **yes** — 3 rows (session insert, `last_login`, session update) |
| Authenticated page view (×10) | **no — 0 of 10** |
| A POST that writes your own model | yes — 1 row |
| A view that assigns to `request.session[...]` | yes — 1 row |
| Logout | yes — 1 row |

**The headline: a logged-in user reading pages writes nothing.** They can browse for an hour and
the shard never uploads. So the default configuration is already cheap, and the cost questions are
entirely about which *extra* writes an app adds.

Three things flip it from cheap to expensive:

- **`SESSION_SAVE_EVERY_REQUEST = True`** — measured **10 of 10** page views dirty the shard. This
  single flag is the difference between quiet and chatty; it is ~2.6× the PUT bill for nothing.
- **Touching `last_login` (or any per-user timestamp) on every request.** Django itself only writes
  it at login. An app that refreshes it per request makes *every* page view a write — an 8-byte
  timestamp that triggers a full-object upload, a **~2.6 million×** write amplification on a 20 MB
  shard. Throttle it:

  ```python
  # Only refresh a per-request timestamp when it is actually stale. One `if` here is worth
  # more than any amount of flush-interval tuning: fathom's cost is per dirty WINDOW, and an
  # unthrottled timestamp guarantees every window is dirty.
  from django.utils import timezone
  from datetime import timedelta

  STALE_AFTER = timedelta(minutes=10)

  def touch_last_login(user):
      if user.last_login is None or timezone.now() - user.last_login > STALE_AFTER:
          user.last_login = timezone.now()
          user.save(update_fields=["last_login"])
  ```

  If your shard is one user (or one household), consider dropping the column entirely and reading
  `last_active_at` from fathom's own directory instead — `Fathom.Directory.Recorder` already
  records it per checkout, coalesced in ETS and batch-upserted off the hot path, so it costs you
  nothing. See [directory](directory.md).
- **Moving sessions out of the tenant DB** (`SESSION_ENGINE` = `signed_cookies` or `cache`) drops
  logout and session-touching views to **zero** writes; only login and genuine app writes remain.

**Do NOT reach for the flush interval first.** Once per-request writes are throttled, an app's
writes are sparse enough that each one lands in its own window regardless of cadence — 5 s, 30 s
and 60 s all cost the same. The interval only starts saving money once it approaches a session's
length, which is why the deployment default is 300 s. Details in
[durability](durability.md), "Cost — the flush rate the interval buys".

## Request latency & keeping tenants warm

fathom is bottomless: a tenant that's been idle is flushed to S3 and dropped, so its **first**
request pays a cold-open. Owning this number up front is the difference between "priced" and "slow".

**The two regimes:**

| Request | What it costs | Typical |
|---|---|---|
| **Warm** (tenant already open on the node) | local SQLite over an established stream — no S3, no network beyond the LB | sub-ms to low-ms query time |
| **Cold** (first request to an idle/dropped tenant) | lease acquire + object pull, **≈ 1 S3 round-trip** + body transfer (scales with shard size × bandwidth), done *inline* in that first query | see below |

**The cold-open contract.** Cold-open is optimized to ~1 S3 RTT (the lease acquire and the pull
overlap). Measured on the fleet ([`reviews/latency-cost-2026-07-23.md`](reviews/latency-cost-2026-07-23.md)):
at **10 / 30 / 60 ms** one-way S3 RTT, cold-open ≈ **26 / 70 / 133 ms** — roughly `~2× one-way RTT
+ a few ms`, plus body
transfer for a large shard. So a p99 first-request contract is *your S3 region RTT × ~2 + shard-size
term*; steady-state (warm) requests are not on this curve at all. A 100–300 ms first-request tail is
**expected and bounded**, not pathological — it's the bottomless design, priced.

**Three levers to keep it out of the hot path:**

1. **`CONN_MAX_AGE`.** Django's default `CONN_MAX_AGE=0` opens (and tears down) a fresh Hrana
   stream per request — re-running client init and per-stream `Connection.open` every time. Set
   `CONN_MAX_AGE=None` (persistent connections) so a worker reuses one stream across requests and
   only the *first* request per worker pays stream setup:
   ```python
   DATABASES = {"default": {"ENGINE": "django_fathom.backend", "NAME": "ws://acme.localhost:8080",
                            "CONN_MAX_AGE": None}}
   ```
   This is for a static `DATABASES` entry. The multi-tenant package registers its runtime aliases
   with `CONN_MAX_AGE = 0` on purpose, so its LRU bound and Django's end-of-request cleanup close
   each tenant's WebSocket; see the package README's connection-lifecycle section.
2. **Idle-flush timing.** A tenant goes cold after `SHARD_IDLE_MS` of no activity (flush + drop).
   Raise it so active tenants stay resident longer (fewer cold-opens) at the cost of more open
   shards per node — trade it against your node density (`docs/configuration.md`,
   `docs/reviews/fleet-density-2026-07-10.md`).
3. **Pre-warm on login (optional).** A2 quorum replication covers *failover*, not
   *first-touch of a cold tenant*. To hide the cold-open from the user's first real request, open a
   cheap stream (e.g. `SELECT 1`) against the tenant's subdomain when they log in / land — that
   triggers the cold-open ahead of the work. Provisioning already returns the tenant URL, so this is
   a client-side pattern, not a fathom feature.

## Write concurrency — set `transaction_mode: IMMEDIATE` (important)

Each shard is one SQLite database in WAL mode: **one writer at a time.** With more than one Django
worker/thread writing the *same tenant* (the default multi-worker gunicorn/uwsgi deployment),
you'll hit a footgun. Django issues a plain deferred `BEGIN`, so the common
`with transaction.atomic(): obj = Model.objects.get(...); obj.save()` reads first, then upgrades to
a write — and if another writer advanced the WAL in between, SQLite returns `SQLITE_BUSY_SNAPSHOT`
**immediately**. The busy-timeout does *not* wait for this case, so the transaction fails
**non-retryably** with a "database is locked"-class error (fathom surfaces the real `SQLITE_BUSY`
code, review #3).

The fix is client-side and one line — take the write lock up front so the upgrade conflict can't
happen:

```python
DATABASES = {
    "default": {
        "ENGINE": "django_fathom.backend",
        "NAME": "ws://acme.localhost:8080",
        # Begin every transaction as BEGIN IMMEDIATE (grabs the write lock up front).
        "OPTIONS": {"transaction_mode": "IMMEDIATE"},
    }
}
```

With `django-fathom`'s multi-tenant routing there is no `DATABASES` entry per tenant; set the same
option for every tenant alias instead:

```python
FATHOM_DATABASE_OPTIONS = {"transaction_mode": "IMMEDIATE"}
```

Read-only (`ro` scope) aliases leave it out: they take no write lock, and a `:ro` handle guarded
by `PRAGMA query_only` refuses `BEGIN IMMEDIATE`. fathom deliberately
does **not** rewrite your SQL server-side — you control the writes, so this stays a one-line client
setting (review #18). Set it whenever a tenant sees concurrent writers.
