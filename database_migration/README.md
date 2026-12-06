# Database migration

Commands to add a read-only role to the tiled Postgres database running in
Kubernetes, back up every database as that role, and move runs into the
`beamline/visit/raw` layout. Start with the [migration plan](#migration-plan).

## Migration plan

The layout, the tags and what tiled asks OPA all change together, so authz,
dls-tiled, blueapi and the catalog have to be switched in one go, with tiled down.

| | Before | After |
| --- | --- | --- |
| Runs | `<run>` or `i22/cm12345/cm12345-1/<run>` | `i22/cm12345-1/raw/<run>` |
| Users' results | | `i22/cm12345-1/processed/<uuid>` |
| Public data | | `i22/public/...` |
| tiled | 0.2.18 | 0.2.23, with a new catalog and auth schema |

**Beforehand**

1. Release authz, then dls-tiled, then blueapi. In dls-tiled, point
   `AUTHZ` and `AUTHZ_REF` in `test_integration.py` at the authz release.
2. Rehearse on a copy: take a backup (steps 1 and 2 below) and run
   `PROD_DUMP=backup/tiled.dump uv run pytest database_migration/test_integration.py`.
   It migrates the dump and reads every run back. Note how long it takes, and
   decide what to do about the runs it prints as skipped.
3. Change the deployment's tiled config: remove `empty_access_blob_public`, set
   `visit_directory` if `/dls/{beamline}/data/*/{visit}` is wrong, and give
   users the write scopes in `scopes_map`.
4. Tell users that paths change. Links and scripts using the old paths stop
   working; a run's uid stays the same.

**Switching over**

1. Stop blueapi on every beamline, so that no scan is being written.
2. Scale every tiled deployment to 0.
3. Back up every database (step 2 below) and check the files.
4. Migrate the catalog (step 3 below).
5. Upgrade the auth database, from a pod with the new image:
   `tiled admin upgrade-database postgresql+asyncpg://...:5432/auth`
6. Switch OPA to the new policy release.
7. Deploy the new dls-tiled and check that:
   - a user on a visit can open a migrated run, and one who isn't gets a 404
   - that user can create a node in the visit's `processed`, but not in `raw`
   - registering a file from another visit is refused with a 403
8. Deploy the new blueapi, run a scan, and find it under `raw`.

**Going back**

Once the catalog is migrated the old dls-tiled can't read it. Scale tiled to 0,
[restore](#restore-from-the-backup-as-postgres) the `tiled` and `auth`
databases, and go back to the previous authz, dls-tiled and blueapi releases
together. Scans written since the switch are lost from tiled, though not their
files, so finish step 7 before starting blueapi.

## Commands

Set these once in your shell:

```bash
NS=<namespace>
POD=<postgres-pod>      # find it with: kubectl get pods -n $NS
```

## Passwords

Postgres tools have no password option on the command line. `-W` only forces
a prompt, and a prompt can't be answered through `kubectl exec` unless it has
`-it`. `-t` must never be used when writing a dump to a file: it turns
newlines into `\r\n` and corrupts the dump.

So the commands below pass the password in the `PGPASSWORD` environment
variable. Read it once without it showing on screen:

```bash
read -rs -p "Password: " PGPASSWORD; echo
```

It ends up on the `kubectl exec` command line, so it is briefly visible in the
process list on your machine and in the pod. Run `unset PGPASSWORD` when
you're done.

## 1. Create the read-only role (as postgres)

This step needs the `postgres` superuser, once. Open `psql` in the pod; it
asks for the postgres password itself:

```bash
kubectl exec -it -n $NS $POD -- psql -U postgres
```

Inside `psql`, create the role and set its password (`\password` asks without
showing it):

```sql
CREATE ROLE tiled_readonly LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION;
\password tiled_readonly
ALTER ROLE tiled_readonly SET default_transaction_read_only = on;
```

Find which role owns tiled's tables, needed below:

```sql
\c tiled
SELECT DISTINCT tableowner FROM pg_tables WHERE schemaname = 'public';
```

Then, still connected to `tiled`, grant read access. Replace `<owner>` with
the owner from the query above:

```sql
GRANT CONNECT ON DATABASE tiled TO tiled_readonly;
GRANT USAGE ON SCHEMA public TO tiled_readonly;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO tiled_readonly;
GRANT SELECT ON ALL SEQUENCES IN SCHEMA public TO tiled_readonly;
-- tables created later (e.g. by a tiled schema upgrade) are readable too
ALTER DEFAULT PRIVILEGES FOR ROLE <owner> IN SCHEMA public GRANT SELECT ON TABLES TO tiled_readonly;
ALTER DEFAULT PRIVILEGES FOR ROLE <owner> IN SCHEMA public GRANT SELECT ON SEQUENCES TO tiled_readonly;
\q
```

Repeat the `\c <database>` and grant block for every other database you want
backed up.

Why not `GRANT pg_read_all_data`: it also lets the role read `pg_authid`, the
stored password hash of every role including `postgres`. The grants above
don't.

### Check it can read but not write

Read the `tiled_readonly` password into `PGPASSWORD` (see
[Passwords](#passwords)), then:

```bash
kubectl exec -n $NS $POD -- env PGPASSWORD=$PGPASSWORD psql -U tiled_readonly -d tiled -c "SELECT count(*) FROM nodes"
kubectl exec -n $NS $POD -- env PGPASSWORD=$PGPASSWORD psql -U tiled_readonly -d tiled -c "DELETE FROM nodes WHERE false"
kubectl exec -n $NS $POD -- env PGPASSWORD=$PGPASSWORD psql -U tiled_readonly -d postgres -c "SELECT count(*) FROM pg_authid"
```

The first prints a count. The second must fail with
`cannot execute DELETE in a read-only transaction`. The third must fail with
`permission denied for table pg_authid`.

## 2. Back up every database (as tiled_readonly)

With the `tiled_readonly` password in `PGPASSWORD`:

```bash
mkdir -p backup

# Roles and tablespaces (pg_dump doesn't include them). --no-role-passwords
# because tiled_readonly can't read password hashes; restored roles get no
# password and need one set again.
kubectl exec -n $NS $POD -- env PGPASSWORD=$PGPASSWORD \
  pg_dumpall -U tiled_readonly -l postgres --globals-only --no-role-passwords > backup/globals.sql

# List the databases
kubectl exec -n $NS $POD -- env PGPASSWORD=$PGPASSWORD psql -U tiled_readonly -d postgres -AtXc \
  "SELECT datname FROM pg_database WHERE datallowconn AND NOT datistemplate"

# Dump each database listed above, one command per database
kubectl exec -n $NS $POD -- env PGPASSWORD=$PGPASSWORD \
  pg_dump -U tiled_readonly --format=custom -d tiled > backup/tiled.dump
```

A database the role wasn't granted in step 1 fails with
`permission denied`; grant it or skip it.

Check the files aren't empty before going further:

```bash
ls -lh backup
```

## 3. Move runs into the new layout

`migrate_node_structure.py` writes to the database, so it runs as the tiled
owner or `postgres`, not `tiled_readonly`. It connects from your machine, so
forward the Postgres port first. Leave this running in its own terminal:

```bash
kubectl port-forward -n $NS pod/$POD 5432:5432
```

In another terminal (uv installs the script's dependencies, pinned to the
tiled version in the runtime image):

```bash
URI=postgresql://postgres:<password>@localhost:5432/tiled

# Preview: prints what would move, changes nothing
uv run --script migrate_node_structure.py $URI --dry-run

# Upgrade the catalog to tiled 0.2.23's schema, then move and tag the runs
uv run --script migrate_node_structure.py $URI --authz-data data.json
```

The move is one transaction: if it fails, only the schema upgrade has happened,
and it can be run again. Running it twice is safe. The preview needs the
database to be at tiled schema revision `e05e918092c3` or later, and says so if
it isn't.

It moves runs from both earlier layouts, creates `processed` for each visit and
`public` for each beamline, deletes the proposal containers that are left empty,
and gives every node the tag the new policy has for its path.

Runs at the root without a usable `start.instrument` and
`start.instrument_session` can't be placed, so they stay there and are listed.
If one is tagged with its visit it gets the visit's new tag, so its users still
see it. The oldest ones are tagged with a numeric session id, which takes
`--authz-data` to translate: the authz bundle's `data.json` (in `bundle.tar.gz`
from authz.diamond.ac.uk, or `GET /v1/data` from an OPA that has it loaded).
Only super admins see what is left after that.

## Restore from the backup (as postgres)

With the `postgres` password in `PGPASSWORD`:

```bash
# Roles, only when restoring onto a fresh server
kubectl exec -i -n $NS $POD -- env PGPASSWORD=$PGPASSWORD psql -U postgres -d postgres < backup/globals.sql

# Stop tiled first: on startup it creates the schema in an empty database,
# and the restore then fails with "already exists" errors
kubectl scale -n $NS deploy/<tiled-deployment> --replicas=0

# Drop the broken database first if it still exists:
#   kubectl exec -n $NS $POD -- env PGPASSWORD=$PGPASSWORD dropdb -U postgres --force tiled
kubectl exec -n $NS $POD -- env PGPASSWORD=$PGPASSWORD createdb -U postgres tiled
kubectl exec -i -n $NS $POD -- env PGPASSWORD=$PGPASSWORD pg_restore -U postgres -d tiled --exit-on-error < backup/tiled.dump

kubectl scale -n $NS deploy/<tiled-deployment> --replicas=1
```

If the restore fails partway, drop the database and start again; don't try
to patch a partial restore.

## Troubleshooting

### `KeyError: 'postgresql://<host>:5432/data'` when reading data

After you restore a backup into a different deployment (for example, a prod
dump restored into tiled-testing), reads of tabular data fail in
`tiled/storage.py`, in `get_storage`.

Each row in the catalog's `assets` table has a `data_uri` that names the
storage it was written to. Tiled keys its storage by URI without credentials,
built from the `writable_storage` and `readable_storage` entries in its config.
If the restored rows still name the old host, the lookup fails. The migration
script doesn't touch `data_uri`.

To fix it, point the assets at the new host. Run this against the catalog
database (`tiled`), not `data`. The `data` database must already exist in
the new deployment with the same tables, or the `KeyError` becomes a
missing-table error. Tiled reads `data_uri` on every request, so it doesn't
need a restart.

With the `postgres` password in `PGPASSWORD`, set the host that's in the
error (`OLD`) and the host in this deployment's `writable_storage` (`NEW`):

```bash
OLD=tiled-postgres
NEW=tiled-testing-postgres

# Preview: the rows that will change
kubectl exec -i -n $NS $POD -- env PGPASSWORD=$PGPASSWORD psql -U postgres -d tiled <<SQL
SELECT data_uri, count(*) FROM assets
WHERE data_uri LIKE 'postgresql://$OLD:5432/%'
GROUP BY data_uri;
SQL

# Rewrite the host
kubectl exec -i -n $NS $POD -- env PGPASSWORD=$PGPASSWORD psql -U postgres -d tiled -v ON_ERROR_STOP=1 <<SQL
BEGIN;
UPDATE assets
SET data_uri = replace(data_uri, '//$OLD:5432/', '//$NEW:5432/')
WHERE data_uri LIKE 'postgresql://$OLD:5432/%';
COMMIT;
SQL
```

Don't add the old URI to `readable_storage` instead. The deployment would
then read from the other deployment's database, if it can reach it at all.
