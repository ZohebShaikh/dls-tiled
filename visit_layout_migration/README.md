# Migration to the beamline/visit/raw layout

This follows on from [database_migration](../database_migration/README.md), which
moved runs into the `beamline/proposal/visit` tree. That has to have been run
first; the script here checks, and stops before changing anything if it hasn't.

The layout, the tags and what tiled asks OPA all change together, so authz,
dls-tiled, blueapi and the catalog have to be switched in one go, with tiled down.

| | Before | After |
| --- | --- | --- |
| Runs | `i22/cm12345/cm12345-1/<run>` | `i22/cm12345-1/raw/<run>` |
| Users' results | | `i22/cm12345-1/processed/<uuid>` |
| Public data | | `i22/public/...` |
| tiled | 0.2.18 | 0.2.23, with a new catalog and auth schema |

## Beforehand

1. Release authz, then dls-tiled, then blueapi. In dls-tiled, point
   `AUTHZ` and `AUTHZ_REF` in `test_visit_layout_integration.py` at the authz release.
2. Rehearse on a copy. [Back up the databases](../database_migration/README.md#2-back-up-every-database-as-tiled_readonly),
   then migrate the dump and read every run back with:

   ```bash
   PROD_DUMP=backup/tiled.dump uv run pytest visit_layout_migration/test_visit_layout_integration.py
   ```

   Note how long the migration takes.
3. Change the deployment's tiled config: remove `empty_access_blob_public`, set
   `visit_directory` if `/dls/{beamline}/data/*/{visit}` is wrong, and give
   users the write scopes in `scopes_map`.
4. Tell users that paths change. Links and scripts using the old paths stop
   working; a run's uid stays the same.

## Switching over

1. Stop blueapi on every beamline, so that no scan is being written.
2. Scale every tiled deployment to 0.
3. [Back up every database](../database_migration/README.md#2-back-up-every-database-as-tiled_readonly) and check the files.
4. [Migrate the catalog](#migrating-the-catalog).
5. Upgrade the auth database, from a pod with the new image:
   `tiled admin upgrade-database postgresql+asyncpg://...:5432/auth`
6. Switch OPA to the new policy release.
7. Deploy the new dls-tiled and check that:
   - a user on a visit can open a migrated run, and one who isn't gets a 404
   - that user can create the visit's `processed` and a node in it, but nothing
     in `raw`
   - registering a file from another visit is refused with a 403
8. Deploy the new blueapi, run a scan, and find it under `raw`.

## Going back

Once the catalog is migrated the old dls-tiled can't read it. Scale tiled to 0,
[restore](../database_migration/README.md#restore-from-the-backup-as-postgres) the `tiled` and `auth`
databases, and go back to the previous authz, dls-tiled and blueapi releases
together. Scans written since the switch are lost from tiled, though not their
files, so finish step 7 before starting blueapi.

## Migrating the catalog

`migrate_to_visit_layout.py` writes to the database, so it runs as the tiled
owner or `postgres`. Forward the Postgres port, and leave this running:

```bash
kubectl port-forward -n $NS pod/$POD 5432:5432
```

In another terminal:

```bash
URI=postgresql://postgres:<password>@localhost:5432/tiled

# Preview: prints what would move, changes nothing
uv run --script visit_layout_migration/migrate_to_visit_layout.py $URI --dry-run

# Upgrade the catalog to tiled 0.2.23's schema, then move and tag the runs
uv run --script visit_layout_migration/migrate_to_visit_layout.py $URI
```

The move is one transaction: if it fails, only the schema upgrade has happened,
and it can be run again. Running it twice is safe.

It creates `public` for each beamline, deletes the proposal containers that are
left empty, and gives every node the tag the new policy has for its path.

Runs the previous migration had to leave at the root stay there. The ones tagged
with a visit get its new tag, so its users still see them. Only super admins see
the others.

Beamline folders keep their names. Before migrating, check in the preview that
each is a beamline authz knows by exactly that name (`i22`, not `I22`): users
can't see into one that isn't. The script doesn't check this.
