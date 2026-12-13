# Django ↔ fathom validation harness

The end-to-end proof of fathom backlog **item #1**: that a **real** Django project, on the
[`django-fathom`](https://github.com/cwisecarver/django-fathom) backend, (a) works against fathom
over the Hrana protocol, and (b) emits transactions whose framing fathom's migration auto-capture
recognizes.

This is a stock Django project. The only non-default thing is `DATABASES` in
`validation/settings.py`, which points at fathom's Hrana endpoint:

```python
DATABASES = {"default": {
    "ENGINE": "django_fathom.backend",
    "NAME": "ws://localhost:8080",   # plaintext WebSocket Hrana; no auth token
}}
```

`django_fathom.backend` is Django's own SQLite backend with only the driver swapped for
`libsql-client`, so the schema editor, introspection and SQL compilation are whatever the installed
Django ships. This harness uses it as a single static database; the package's per-request tenant
routing (`TenantManager`, `ShardRouter`) is not needed for one shard.

`ws://localhost:8080` routes to fathom's default **`demo`** shard. With
`config :fathom, template_shard_id: "demo"` (set in `config/dev.exs`), fathom
captures the migrations it serves on that shard into fleet versions.

## Result (proven 2026-12-13, Django 6.1.4, django-fathom 0.1.0, Python 3.12)

- `manage.py migrate` applied **all 15 migrations** (contenttypes, the full auth chain, widgets)
  cleanly over Hrana.
- CRUD via the ORM round-trips: created/read a `Widget` and a `User`. A raw
  `cursor.execute("SELECT created_at ...")` returns a `datetime`, as on stock SQLite (fathom sends
  each column's declared type since `a1a686c3`).
- fathom auto-captured **15 fleet versions** (`Fathom.Migrator.list/0`), one per migration, each
  named `auto-captured`, each holding its Django DDL **and** the `INSERT INTO django_migrations`
  bookkeeping: the captured framing matches the real client. The recorder's own
  `CREATE TABLE django_migrations` bootstrap is still not captured: version 1 is
  `contenttypes.0001`'s DDL plus its bookkeeping insert.

The previous run (2026-06-29, Django 5.0.6 on `django-libsql` 0.1.3) captured 14 versions for the
same 15 migrations. That stack is retired: `django-libsql` 0.1.3 breaks on Django 5.1+, and on
`libsql-client` 0.3.1 it loses data without an error (see `requirements.txt`).

## Version constraints

- **Python 3.12 or 3.13.** 3.14 removed `sqlite3.dbapi2.version`, which `libsql-client` 0.3.1
  reads at import.
- **Django 5.2 or later.** Django 5.0 and earlier introspect constraints with double-quoted string
  literals, which fathom's SQLite rejects. The harness pins the version it was last proven on.
- **`libsql-client` 0.3.1 exactly**, pinned by `django-fathom`: its backend works around two
  data-losing bugs in that release.

## Reproduce

From the repo root (`fathom/`):

```bash
# 1. Python env (once). uv installs 3.12; the harness venv lives at fathom/.venv.
uv venv .venv --python 3.12
uv pip install --python .venv -r test/django_validation/requirements.txt
#    Until django-fathom is published, install it from a checkout instead:
#    uv pip install --python .venv Django==6.1.4 -e ../django-fathom

# 2. Postgres must be running and fathom_dev migrated (Oban + shard_migrations).
mix ecto.migrate

# 3. Start fathom serving Hrana on :8080 (no web server / asset watchers).
#    config/dev.exs already sets template_shard_id: "demo".
mix run --no-halt        # leave running; Hrana listener binds 0.0.0.0:8080

# 4. In another shell: run Django migrate + a CRUD smoke against fathom.
cd test/django_validation
../../.venv/bin/python manage.py migrate
../../.venv/bin/python manage.py shell -c "from widgets.models import Widget; \
  w=Widget.objects.create(name='hi'); print(Widget.objects.get(pk=w.pk))"

# 5. Verify capture (from the repo root; needs only Postgres, so fathom can keep running):
mix run --no-start -e '
  Application.ensure_all_started(:ecto_sql); {:ok, _} = Fathom.Repo.start_link()
  IO.inspect Enum.map(Fathom.Migrator.list(), &{&1.version, &1.name, length(&1.statements)})'
```

To re-run from a clean slate, stop fathom, then drop the demo shard and the captured versions:

```bash
rm -f "$TMPDIR"/fathom_shards/demo.db* "$TMPDIR"/fathom_remote/demo.db* "$TMPDIR"/fathom_remote/demo.lock
mix run -e 'Fathom.Repo.query!("TRUNCATE shard_migrations RESTART IDENTITY")'
```
