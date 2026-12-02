# Fathom — schema migration (how the built engine works)

> Status: **BUILT.** This describes the migration engine as it exists in code today
> (`lib/fathom/migrator/*`, `Fathom.Directory`, the Oban jobs). The design/decision
> drafts are `docs/migration-plan.md` and `docs/migration-engine-plan.md`; this file is
> the "how it actually works + how it behaves mid-rollout" reference.

## The problem sharding creates

Every tenant is its own SQLite file. A schema change is not one `ALTER TABLE` — it is the *same*
change applied to (eventually) millions of separate databases, **most of which aren't open** at any
moment (they're cold in `Fathom.Shard.Storage`). So the engine has to: never stop the world, never
require opening every shard at once, converge the cold tail on its own, and keep a working undo.

## The version stamp lives in three places

The same schema version `N` is recorded three times, each for a different job:

| Where | What it is | Why |
|---|---|---|
| `django_migrations` table, inside each shard | the migrations that shard has applied (Django's own migration ledger — `Migrator.Copy` replays its `INSERT INTO django_migrations` rows) | **source of truth** |
| `PRAGMA user_version`, inside each shard | the integer `N` | **O(1) gate** — "is this shard at vN?" without reading a table (`Migrator.ShardMigration` skips a shard whose `user_version` already equals the target — the migration is idempotent) |
| `shards.schema_version`, in Postgres (`Fathom.Directory`) | the version the fleet thinks the shard is at | **find who's behind without opening shards** — laggard queries over millions of tenants are a Postgres index scan, not millions of file opens |

That third stamp is load-bearing: it's what makes "which of my millions of shards still need migrating?" a cheap question (`Fathom.Directory.laggards/2`).

**And it is the one that can lie.** `laggards/2` reads `schema_version` alone, so a shard whose
stored *file* is behind while its Postgres row says HEAD is counted as converged — which
`Migrator.status/0` publishes as `converged: true`, and `GET /api/migrations/status` hands to a
release gate. A directory row rolled back by a Postgres PITR, or a cutover transaction that failed
after the file was stamped, produces exactly that.

Since 2026-08-26 `status/0` also publishes **`stamp_drift`** — active shards whose last restore
drill found the object's `user_version` disagreeing with the row — and **`stamp_drift_checked`**,
how many have ever been drilled. Read them together, because the drill is off by default and
samples: `stamp_drift: 0` with `stamp_drift_checked: 0` means *nobody has looked*, not *the fleet is
clean*. Turn `RESTORE_DRILL_SAMPLE` on to get a real denominator.

They sit **beside** `converged` rather than inside it on purpose. `last_verify_status` is
point-in-time — a shard repaired since its last drill still carries the old status — so folding it
into the boolean would block deploys on stale evidence. Gate on it explicitly if you want to.

The ledger leg is checked. `Fathom.Migrator.Ledger` compares `django_migrations` against
`PRAGMA user_version` **by migration name** (not by row count) before and after every replay, on the
migrate path since 2026-09-30 (`MIGRATION_LEDGER_CHECK`, default `enforce`; see
`docs/configuration.md`), and in the restore drill since 2026-10-01. A ledger that is provably ahead
of its label is migrated from the real version; one that cannot be reconciled is refused and
quarantined as `ledger_mismatch`.

One gap remains open: the directory-vs-storage sweep (`mix fathom.directory`, which reconciles
`schema_version`, `token_version`, the deleted status and `retained_version`) repairs only when a
human runs it with `--fix`, and it pulls each shard's header, so its cadence is a real S3 spend. It
does not look for storage objects that have no directory row. Suspension state is not recovered by
a Postgres PITR (see `docs/durability.md`).

## Blue/green, per shard — a pointer flip, never in-place

The migration copies to a **fresh file** and flips a pointer; it never mutates a live shard in place.

1. **`Migrator.Capture`** records a template's migrations as a fleet **version** (vN);
   **`Migrator.Release`** publishes the fleet **HEAD** (the target version), cached by
   `Migrator.HeadCache`.
2. Per shard, **`Migrator.Copy`** replays a version's captured SQL into a fresh file **in a single
   transaction** and stamps `PRAGMA user_version` **after** commit — so a failure rolls the whole
   thing back and leaves the shard untouched at its prior version. A shard more than one version
   behind is walked forward **one version at a time** (`current+1 … HEAD`), each step its own
   copy-and-stamp transaction, so a cold-tail laggard converges the whole way in one job.
   **`Migrator.ShardMigration`** orchestrates it and is **idempotent** (re-run on an
   already-migrated shard is a no-op).
   Before the replay, **`Migrator.Ledger`** reads the shard's `django_migrations` **by name** and
   checks it against the `user_version` label (every release stores Django's own bookkeeping rows,
   so the names each version adds are known). A label provably ahead of the ledger — the file says
   v7, Django applied only through v5 — is replayed from the **real** version, in order. A ledger
   that cannot be reconciled (a later version's migration already present, a partial release, an
   ambiguous history, a count that disagrees) is refused: the shard stays put and is quarantined
   with `last_verify_status: ledger_mismatch`. `MIGRATION_LEDGER_CHECK=warn|off` relaxes it.
3. Validate (per-table row counts conserved across the replay, rolled back with
   `{:row_count_mismatch, …}` otherwise — a `Transform` opts out by not defining
   `row_count_deltas/0` or declares its deltas, see `Fathom.Migrator.RowCounts`; then `quick_check`, and
   the same ledger check on the migrated copy, which must match the
   target exactly), then **`Fathom.Directory.cutover/2`** flips the shard's pointer to vN and stamps
   `cutover_at` (the same instant as `last_active_at`, so "written since cutover" is exactly
   `last_active_at > cutover_at`). The old vN-1 version is **retired with a `retain_until`** — kept
   for the revert window, not deleted.

Because it's copy-then-flip on a fresh file, a shard being read *during* its migration never sees a
half-applied schema.

### Data migrations are gated for review (`requires_review`)

Django DDL is safe to replay verbatim onto every shard; a **data** migration is not. A RunPython
backfill (`for u in User.objects.all(): u.slug = slugify(u.name); u.save()`) crosses the wire as
template-literal `INSERT/UPDATE/DELETE` carrying the *template's* row values — replayed onto every
tenant it overwrites their data (or, from an empty template, silently backfills nothing) while all
three stamps say "applied" (expert review #1). So capture **lints** each version's buffer: any DML
on a table other than `django_migrations` flags the release `requires_review: true`. The version is
still *recorded* (refusing would fork the template from the fleet — #19), but a flagged version
**caps the fleet HEAD below it** (`Migrator.head/0`), so the rollout never replays that DML until an
operator reviews it. `Migrator.pending_review/0` lists flagged versions; `Migrator.approve_review/1`
clears the flag after the operator confirms it's safe (or supplies a real per-shard data-migration
hook), and HEAD then advances. A flagged version blocks everything above it too (the linear graph
has no skip).

**One DML shape is exempt: Django's SQLite table rebuild.** SQLite can't `ALTER` most things in
place, so Django's backend rebuilds the table (`_remake_table`): `CREATE TABLE new__x` →
`INSERT INTO new__x (cols) SELECT cols FROM x` → `DROP TABLE x` → `RENAME`. That INSERT is DML, but
its rows come from a `SELECT` over a table in the **same file** (a shard is one SQLite database and
fathom never `ATTACH`es another), so replaying it onto another tenant copies *that* tenant's rows and
carries no template values. Flagging it froze HEAD below almost every real Django migration —
`AlterField`, `AddField` with a default, `unique_together`, index changes all take the rebuild path —
which made the unattended rollout unusable for the exact stack this engine targets. So an `INSERT`
drawing from a `SELECT` with no `VALUES` row-source is not treated as a data migration. The check
fails closed: anything carrying `VALUES` (including `INSERT … VALUES ((SELECT …))`) stays flagged, as
does every `UPDATE`/`DELETE`/`REPLACE`, which is the RunPython shape the lint exists for.

### The migration boundary is not always the `COMMIT`

Capture's boundary is "the template's `django_migrations` count rose", but Django's SQLite backend
must commit before it can re-enable foreign-key checks, so for any migration that disables them (a
`CreateModel` carrying a ForeignKey, say) it records the migration *after* the transaction:

```
BEGIN / CREATE TABLE … / CREATE INDEX … / COMMIT / PRAGMA foreign_keys = ON / INSERT INTO django_migrations …
```

At `COMMIT` the count has not moved. So a no-rise commit **parks** its buffer awaiting bookkeeping,
and the version is recorded when the `django_migrations` INSERT arrives (`Capture.bookkeeping/4`);
statements in between (that `PRAGMA`) are not part of the migration and are dropped. An awaiting
buffer that never gets its row is discarded on the next `BEGIN` or on stream close, so an empty
transaction is still a no-op. Before this, such a migration read as a no-op: the version was never
recorded and the template silently advanced past the fleet **with no alarm** — the fork this whole
section exists to prevent, reached through an ordinary migration rather than an `atomic = False` one.

### Django's `post_migrate` rows ride with the version they follow

`manage.py migrate` finishes by emitting `post_migrate`, and `django.contrib.contenttypes` / `auth`
answer with one `BEGIN … COMMIT` per `bulk_create`: the new model's `django_content_type` row, then
its `auth_permission` rows. They land **after** the last migration's version was recorded and never
raise the `django_migrations` count, so the count-rise boundary never saw them (expert review #53:
a rollout-migrated tenant lacked the new model's content type and permissions, 5/20 vs 6/24 for a
fork from `template@HEAD`), and each parked as awaiting-bookkeeping DDL, tripping the "superseded …
AWAITING" alarm on every `migrate`.

Capture now handles them in three steps (`Fathom.Migrator.PostMigrate`):

1. **Rewrite at capture time.** The executor's hook resolves each `content_type_id` Django bound (the
   TEMPLATE's literal id) back to `(app_label, model)` on the template connection, and buffers
   natural-key idempotent statements instead (`INSERT … SELECT … WHERE NOT EXISTS`, one per row). A
   tenant's ids may differ from the template's; a verbatim replay would attach permissions to the
   wrong content type. Only the two exact Django 5.0 INSERT shapes are recognized; anything else, or
   an id the template cannot resolve, stays RAW and fails loud (parks, alarms, is flagged by the lint).
2. **Attach, never mint.** A no-rise transaction whose only writes are those rewritten statements is
   **appended to the newest version** (`Migrator.attach_post_migrate/2`), not recorded as its own.
   A version with no `django_migrations` row would break the count invariant (the gap check, the ledger's
   expected count) and leave `PRAGMA user_version` / `shards.schema_version` one ahead of Django's
   ledger on every tenant.
3. **Same gate as a transform attach.** The append takes the release row `FOR UPDATE` and is refused
   if any non-template shard is already at or above the version, or migrating onto it
   (`attach_transform/2`'s protocol). A refusal alarms (`[:fathom, :migrator, :post_migrate_unattached]`
   + an error log): tenants that crossed the version before the rows arrived are **not** healed
   automatically — run `manage.py migrate` against them. If the version is still queued behind a
   control-plane outage, the rows join the queued capture instead.

The lint (`data_migration_statements/1`) accepts exactly the two rewritten texts. A revert of the
version stays a pointer flip (the retained pre-migration object has no such rows); re-rolling it is
idempotent.

### Uncaptured template moves are detected (backwards + non-atomic)

Capture's boundary detection is "the template's `django_migrations` count rose inside a tracked
transaction." Two ordinary Django operations move the template *outside* that (expert review #6), and
both are now caught instead of silently forking the fleet:

- **Backwards migrate** (`manage.py migrate <app> <prev>`) deletes a `django_migrations` row — the
  count *falls*. Capture alarms (`[:fathom, :migrator, :backwards_migrate]`) rather than treating it
  as a no-op. **Fleet undo is a fathom revert, never a Django backwards migrate** — reconcile before
  the next capture.
- **Non-atomic migration** (`atomic = False`, Django's escape hatch for big-table ops) runs
  autocommit, so capture never sees it. It's caught at the **next** capture: that transaction's
  pre-count exceeds the last captured count (the *gap*), so capture alarms
  (`[:fathom, :migrator, :migration_gap]`) **and flags the new version `requires_review`**, freezing
  the rollout below it until an operator reconciles template↔fleet. The gap is measured against the
  durable per-release count (not in-memory state), so it doesn't false-alarm across independent
  capture sequences.

## Oban jobs drive it, and the cold tail converges on its own

- **`ShardMigrationJob`** (unique per shard) migrates one shard. A shard whose lease was released
  **dirty** — a node's drop flush failed and it kept a local copy holding writes the store never
  received — is NOT migrated over: the job snoozes `{:retry, :released_dirty}` (a revert likewise),
  because the migration would pull the stale stored object and the keeper's next open would
  quarantine its acked writes. It surfaces as a `stalled` migration (`Migrator.status/0`, the
  `[:fathom, :migrator, :migration_stalled]` event with `reason: :released_dirty`) and clears when
  the keeper reopens the shard and flushes. If the keeper's disk is gone for good, open the tenant
  once from any node (a request to it): that overwrites the marker — and accepts the loss of the
  keeper's tail — and the next retry proceeds. A lock that cannot be READ is treated the same way
  (`{:retry, {:released_dirty_unknown, reason}}`), not as "clean". Inline migrate-on-touch runs with
  `remote_drain: false`: a lease held by another node answers `{:retry, {:held, _}}` at once and the
  async job does the asking over the command channel.
- **A shard on a YANKED version is not always a laggard** (expert review 2026-12-01 #11). If the next
  live release was captured on a template that no longer had that version applied (the operator
  walked the template back after an unforced revert refused this shard), `ShardMigration.run/3`
  refuses it with `:stranded_on_yanked` (the job cancels without quarantining, the rollout leaves it
  out via `unbuildable_versions/1`); only a forced `revert(yanked, target, force: true)` moves it.
  Decided from the release counts (`Migrator.stranded_on_yanked?/2`); a middle version yanked after
  later ones were captured ON TOP of it, or a release with no count, is unaffected.
- **`ReconcileJob`** (hourly cron) is the key to *millions*: it asks the directory for laggards
  (`schema_version < HEAD`, `active`, and having **flushed at least once** — a row minted by a
  read-only request has no stored object to migrate, so it is not a laggard and cannot wedge
  `converged`) and enqueues them. You never push to millions of shards — a tenant that
  was asleep during the rollout gets migrated the next time reconcile sweeps (or when it next
  wakes). The tail **converges**.
- **`RetirementJob`** drops a retained old version 7 days after its cutover. It retries for about
  ten hours with a capped backoff, and the hourly `ErasureSweepJob` **re-drives** any row that
  still names a retained copy a day past its window (a job that was discarded, pruned or lost):
  there is no S3 lifecycle rule behind it, so without the re-drive a missed retirement leaks a full
  duplicate of the tenant forever. A successful revert drops its own restore source
  (`<shard>@<landing>`) once its cutover commits.
- **`RevertJob`** flips the fleet pointer back (see below).

Directory lifecycle `status` runs `active ⇄ migrating` on the migrate path — a shard returns to
`active` after cutover (`Directory.cutover/2`); it is the retained **`<shard>@<version>` storage
object**, not the shard's directory row, that `RetirementJob` retires. Other statuses are reached by
their own paths: `migration_failed` (quarantine on exhausted attempts), and the tenant-lifecycle
`deleted`/`suspended`. `retired` is a valid status (and hand-editable) but has no autonomous caller
today — `Directory.retire/2` exists for a future decommission-but-not-delete flow (expert review
2026-07-18 #17).

## Cross-version tolerance — the fleet is mixed mid-rollout

During a rollout the fleet is a **mix**: some tenants are still vN-1, some are vN, at the same
wall-clock time. This is the subtle part, because **fathom is a SQL proxy over opaque client SQL** —
it forwards the app's queries to a shard; it does **not** and cannot rewrite them to bridge schema
versions. So the burden of tolerating the mix is split:

**A request hits one tenant at one version, so a query never sees a mixed schema.** The mixing is
*across* tenants, not within a query — tenant A's request runs against vN, tenant B's against vN-1.
What that means for the app: **the same code path must work against both schema versions**, because
it can't control which tenant the next request is for.

**The engine's contract that makes this safe: migrations are backward-compatible (expand-contract /
parallel-change).** A released vN is a **superset** old code still reads. The rollout is:

1. **Expand** — release vN that only *adds* (new tables, nullable/defaulted columns); never rename
   or drop in the same step. Migrate the whole fleet; `ReconcileJob` converges the tail.
2. **Observe** — `Fathom.Directory.laggards(HEAD, _)` tells you exactly when **zero** shards are
   behind, i.e. the whole fleet is at vN. The mixed window is now closed.
3. **Then** deploy app code that assumes vN, and only **later** release a `vN+1` **contract**
   migration that drops the now-unused old columns — safe because no shard and no code needs them.

fathom's job in all this is to keep the mixed window **bounded** (reconcile converges it) and
**observable** (`schema_version` + `laggards` say precisely when it's closed), so you know when each
step above is safe. The discipline is enforced: every migration ships a **cross-version-tolerance
test** proving the app reads both vN-1 and vN. A migration the running app *can't* tolerate
mid-rollout (a rename/drop with no expand-contract dance) is, by definition, **not done**.

## Undo is a guarded pointer flip

**`RevertJob`** flips the fleet pointer back to vN-1 (which is why vN-1 was retained). It **backs up
the live vN first**, and it has a **write-age force-guard**: if the directory shows the shard was
*written since its `cutover_at`* (`last_active_at > cutover_at`), reverting would silently discard
those post-cutover writes, so the job **cancels deterministically** unless `force: true` confirms
you are throwing them away. A revert must be a pointer flip *within the retention window* — past
`retain_until` the old version is gone and there's nothing to flip back to.

A **non-adjacent** revert (`revert(3, 1)`) is refused per shard with
`{:intermediate_writes_discarded, ...}` when the shard took writes on the retained intermediate
version (v2): flipping to v1 would discard them, and the write-age guard only sees v3's cutover.
`force: true` confirms it (expert review 2026-12-01 #5).

**A cold-tail shard may not be able to flip to the version you named**, and since 2026-08-26 the
revert handles that instead of quarantining it. A forward migration retains exactly one object,
`<shard>@<current>` — the version the shard came *from* — and a cold shard walks `current+1 … target`
in a **single** job. So a tenant that sat at v5 while the fleet reached v9 has only `<shard>@5`, and
`Migrator.revert(9, 8)` asks it for a `<shard>@8` that was never created. `shards.retained_version`
records what the retain actually wrote, in the cutover's own transaction; when it sits below the
requested target, `RevertJob` restores it and then **enqueues a forward migration to the requested
version**, so the shard rejoins the fleet at v8 rather than parking at v5.

It lands on the requested version deliberately rather than "as far back as it can go": the fleet is
only committed to **vN-1/vN** tolerance (below), so leaving a tenant three versions down trades *on
the bad schema* for *on a schema nothing running can read*. The climb is briefly visible — those
shards are below the fleet version until the forward job lands, they emit
`fathom_migrator_revert_climb_back_count`, and they show up in `laggards`. **A count that stays
non-zero after the migration queue drains means the climb is not completing**, and those tenants are
outside the tolerance window until it does.

`fathom_migrator_revert_no_retained_version_count` now means something narrower: the column is NULL
(a pre-column row, or `RetirementJob` dropped the copy past retention) or names a version storage
does not have. Those shards are still quarantined and still need a human — and `revert_status/1`
counts only active rows, so `remaining: 0` there does **not** mean the fleet revert landed. Check
the failed count.

### Reverting a bad Django migration — the full loop (the template gotcha)

The fathom-side pointer flip is only half the story (expert review #32). A fleet revert yanks vN and
flips tenants back to vN-1, but the **template** shard still has vN applied — in its schema *and* its
`django_migrations` table. Django's migration graph is **linear**: the next `makemigrations` builds
on vN, so the next captured version emits DDL that assumes schema the fleet reverted away from, and
its fleet-wide replay fails (the #6 fork). So a revert isn't done until the template is walked back
too:

1. **Yank + fleet revert** (fathom side): `Fathom.Migrator.revert(vN, vN-1)` (or the `RevertJob`)
   yanks vN, backs up the live vN, and flips active tenants to vN-1 (within the retention window,
   write-age guard as above). HEAD is now vN-1.
2. **Backwards-migrate the template** (Django side): `manage.py migrate <app> <prev>` against the
   template shard, walking its `django_migrations` back to vN-1. Capture **ignores** a backwards
   migrate for the fleet (it only alarms — fleet undo is the fathom revert above), so this is
   harmless post-yank and is exactly the step that realigns the template with HEAD.
3. **Author the fixed migration**: `makemigrations` now builds on vN-1 (the aligned template), so the
   corrected migration and its captured version assume the schema the fleet actually has.
4. **Re-release** it forward as vN+1 through the normal rollout.

**The consistency check.** `Fathom.Migrator.template_drift/0` catches a skipped step 2: it compares
the template's captured `django_migrations` count (recorded per release) against HEAD's, and reports
`{:drift, _}` when a yanked version above HEAD was captured with a higher count — i.e. the template
is left ahead of the live fleet. `yank/1` runs it automatically and, on drift, emits
`[:fathom, :migrator, :template_drift]` telemetry + a loud `Logger.error` naming the step-2 fix, so a
wedged pipeline is an alert, not a surprise at the next `makemigrations`. (Releases captured before
this feature carry no count and report `:unknown` rather than false-alarming.)

**How the reverted shards reach vN+1** (expert review 2026-09-29 #16). A shard reverted to vN-1
needs the chain `vN-1 → vN+1`, which passes through the yanked vN. The rollout **skips** vN only when
it can prove step 2 happened: vN+1's pre-capture `django_migrations` count (its recorded count minus
the bookkeeping rows it inserts) must equal vN-1's count. If it does not — the fix was captured on a
template still carrying vN — the chain halts on vN exactly as before (`unbuildable_chain`), because
skipping would silently cut shards over to schema vN+1 was never authored against.

Capture enforces the same rule at the source: a version captured on a template that was not walked
back is recorded (the migration already committed on the template) but held `requires_review` with
reason `template_drift`, so it never becomes HEAD, and `approve_review/1` **refuses** it
(`{:error, :template_drift_requires_recapture}`). The remedy is: yank it, do step 2, and re-run the
migration so it is captured again on the aligned template.

## The gate (a migration isn't done without these)

1. **Forward** — seed a vN-1 shard, run the copy+transform, validate vN by row counts / checksums.
2. **Revert** — the pointer-flip back to vN-1 works.
3. **Cross-version tolerance** — the app reads a mixed fleet (both vN-1 and vN).

A migration that can't be reverted by pointer-flip within the retention window, or that the running
app can't tolerate mid-rollout, is not done.

## One-line summary

Capture a version → copy each shard into a fresh file and flip a Postgres-tracked pointer (retiring
the old version for a retain window) → let an hourly reconcile sweep converge the cold tail → keep
migrations backward-compatible so the app tolerates the mixed fleet until `laggards` hits zero →
revert, if needed, is a guarded flip back to the retained version.
