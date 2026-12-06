#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.11"
# dependencies = ["tiled[server]==0.2.23"]
# ///
"""Move runs from the beamline/proposal/visit tree to beamline/visit/raw.

Before:  root/<beamline>/<proposal>/<visit>/<run>   e.g. i22/cm12345/cm12345-1/<run>
After:   root/<beamline>/<visit>/raw/<run>          e.g. i22/cm12345-1/raw/<run>

This follows on from database_migration/migrate_node_structure.py, which made the
tree it starts from, and stops if that hasn't been run.

The catalog schema is upgraded to tiled 0.2.23 first. Everything after that is
one transaction, so it happens completely or not at all.

Each beamline also gets a public container, and proposal and visit containers
left empty by the move are deleted. Tags are the ones tiled.rego gives each
path: the beamline, "public", and 12345-1 for a visit and its raw data. Whatever
a moved run's nodes were tagged with before is replaced, including nodes that
had no tags.

Runs the previous migration had to leave at the root stay there. If they are
tagged with a visit they get its new tag, so its users can still find them.

Safe to rerun: anything already moved isn't looked at again. Postgres only.

Example:
    uv run --script visit_layout_migration/migrate_to_visit_layout.py \\
        postgresql://user:pass@host:5432/tiled --dry-run
"""

import argparse
import asyncio
import re
from collections import Counter

from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine
from tiled.alembic_utils import get_current_revision, upgrade
from tiled.catalog.alembic_constants import ALEMBIC_DIR, ALEMBIC_INI_TEMPLATE_PATH
from tiled.catalog.core import ALL_REVISIONS
from tiled.utils import ensure_specified_sql_driver

ROOT_ID = 0
# The closure table migration adds the explicit root node (id 0) and
# nodes_closure. The previous migration upgraded past it.
CLOSURE_REVISION = "e05e918092c3"
# The visits tiled.rego accepts, e.g. "cm12345-1"
VISIT_RE = re.compile(r"^(?P<proposal>[a-z]{2}(?P<number>[1-9]\d*))-(?P<visit>\d+)$")
# A visit's tag under the previous policy
OLD_VISIT_TAG_RE = re.compile(r"^beamline:[^,]+,proposal:\d+,session:(\d+-\d+)$")

# Runs at the root that the previous migration would have moved
UNMIGRATED = """
SELECT count(*) FROM nodes WHERE parent = 0
AND metadata #>> '{start,instrument}' != ''
AND metadata #>> '{start,instrument_session}' ~ '^[a-z]{2}[0-9]+-[0-9]+$'
"""
# Candidates for the visit containers of the previous tree
OLD_VISITS = """
SELECT v.id, b.key, p.key, v.key
FROM nodes v JOIN nodes p ON p.id = v.parent JOIN nodes b ON b.id = p.parent
WHERE b.parent = 0 AND v.structure_family = 'container'
"""


def visit_tag(visit: str) -> str:
    match = VISIT_RE.match(visit)
    assert match, visit
    return f"{int(match['number'])}-{int(match['visit'])}"


def plan_old_visits(nodes):
    """The (id, beamline, visit) of the nodes, (id, beamline, proposal, visit),
    that are visit containers in the previous tree."""
    return [
        (node_id, beamline, visit)
        for node_id, beamline, proposal, visit in nodes
        if (match := VISIT_RE.match(visit)) and match["proposal"] == proposal
    ]


def translate_tag(tag: str) -> str | None:
    """The new tag for a visit's tag under the previous policy, if it is one."""
    return match[1] if (match := OLD_VISIT_TAG_RE.match(tag)) else None


async def check_previous_migration(uri: str) -> None:
    """Its script can't be run once the schema is upgraded, so check first."""
    engine = create_async_engine(uri)
    try:
        revision = await get_current_revision(engine, ALL_REVISIONS)
        if revision is None:
            raise SystemExit("Database is not a tiled catalog.")
        print(f"Catalog schema at revision {revision}")
        unmigrated = ALL_REVISIONS.index(revision) > ALL_REVISIONS.index(
            CLOSURE_REVISION
        )
        if not unmigrated:
            async with engine.connect() as conn:
                unmigrated = await conn.scalar(text(UNMIGRATED))
    finally:
        await engine.dispose()
    if unmigrated:
        raise SystemExit(
            "Run database_migration/migrate_node_structure.py first: this catalog "
            "has runs at the root, or a schema, from before it."
        )


async def get_or_create(conn, parent: int, key: str) -> int:
    params = {"parent": parent, "key": key}
    node_id = await conn.scalar(
        text(
            "INSERT INTO nodes (parent, key, structure_family, metadata, specs) "
            "VALUES (:parent, :key, 'container', '{}', '[]') ON CONFLICT ON "
            "CONSTRAINT key_parent_unique_constraint DO NOTHING RETURNING id"
        ),
        params,
    )
    return node_id or await conn.scalar(
        text("SELECT id FROM nodes WHERE parent = :parent AND key = :key"), params
    )


async def move(conn, rows: list[dict]) -> None:
    """Reparent nodes. nodes_closure is only kept up to date by an insert
    trigger, so fix it by hand: unlink each moved subtree from its old ancestors,
    then link it to its new parent and that one's ancestors."""
    await conn.execute(
        text(
            "CREATE TEMP TABLE moves (node_id integer PRIMARY KEY, "
            "new_parent integer NOT NULL) ON COMMIT DROP"
        )
    )
    await conn.execute(text("INSERT INTO moves VALUES (:node_id, :new_parent)"), rows)
    await conn.execute(
        text(
            "DELETE FROM nodes_closure nc USING moves m, nodes_closure sub, "
            "nodes_closure up WHERE sub.ancestor = m.node_id "
            "AND up.descendant = m.node_id AND up.ancestor != m.node_id "
            "AND nc.descendant = sub.descendant AND nc.ancestor = up.ancestor"
        )
    )
    await conn.execute(
        text(
            "INSERT INTO nodes_closure (ancestor, descendant, depth) "
            "SELECT p.ancestor, c.descendant, p.depth + c.depth + 1 FROM moves m "
            "JOIN nodes_closure c ON c.ancestor = m.node_id "
            "JOIN nodes_closure p ON p.descendant = m.new_parent"
        )
    )
    await conn.execute(
        text(
            "UPDATE nodes n SET parent = m.new_parent FROM moves m "
            "WHERE n.id = m.node_id"
        )
    )


async def add_tags(conn, names) -> None:
    if names:
        await conn.execute(
            text(
                "INSERT INTO access_tags (name, is_public) "
                "VALUES (:name, :name_is_public) ON CONFLICT (name) DO NOTHING"
            ),
            [{"name": n, "name_is_public": n == "public"} for n in sorted(names)],
        )


async def set_tags(conn, rows: list[dict]) -> int:
    """Make `tag` the only tag of each node, and of all below it if `subtree`."""
    await add_tags(conn, {row["tag"] for row in rows})
    await conn.execute(
        text(
            "CREATE TEMP TABLE tagged (node_id integer PRIMARY KEY, "
            "tag_id integer NOT NULL) ON COMMIT DROP"
        )
    )
    await conn.execute(
        text(
            "INSERT INTO tagged SELECT c.descendant, t.id "
            "FROM nodes_closure c, access_tags t WHERE c.ancestor = :node_id "
            "AND (c.depth = 0 OR :subtree) AND t.name = :tag"
        ),
        rows,
    )
    await conn.execute(
        text(
            "DELETE FROM node_access_tags_association a USING tagged t "
            "WHERE a.node_id = t.node_id AND a.tag_id != t.tag_id"
        )
    )
    await conn.execute(
        text(
            "INSERT INTO node_access_tags_association (node_id, tag_id) "
            "SELECT node_id, tag_id FROM tagged ON CONFLICT DO NOTHING"
        )
    )
    return await conn.scalar(text("SELECT count(*) FROM tagged"))


async def translate_tags(conn) -> None:
    """Give what wasn't moved the new tag of the visit it was tagged with."""
    used = (
        await conn.execute(
            text(
                "SELECT t.id, t.name, count(*) FROM access_tags t "
                "JOIN node_access_tags_association a ON a.tag_id = t.id GROUP BY t.id"
            )
        )
    ).all()
    new = {i: tag for i, name, _ in used if (tag := translate_tag(name))}
    await add_tags(conn, set(new.values()))
    for old_id, tag in new.items():
        params = {"old": old_id, "new": tag}
        await conn.execute(
            text(
                "INSERT INTO node_access_tags_association (node_id, tag_id) "
                "SELECT a.node_id, t.id FROM node_access_tags_association a, "
                "access_tags t WHERE a.tag_id = :old AND t.name = :new "
                "ON CONFLICT DO NOTHING"
            ),
            params,
        )
        await conn.execute(
            text("DELETE FROM node_access_tags_association WHERE tag_id = :old"),
            params,
        )
    print(f"Translated {sum(n for i, _, n in used if i in new)} tags on other nodes.")


async def migrate(uri: str, dry_run: bool) -> None:
    engine = create_async_engine(uri)
    try:
        async with engine.begin() as conn:
            if not dry_run:
                # Readers may carry on; anything that writes nodes waits.
                await conn.execute(text("LOCK TABLE nodes IN SHARE ROW EXCLUSIVE MODE"))
            old_visits = plan_old_visits((await conn.execute(text(OLD_VISITS))).all())
            moves = []
            for node_id, beamline, visit in old_visits:
                children = await conn.scalars(
                    text("SELECT id FROM nodes WHERE parent = :id"), {"id": node_id}
                )
                moves += [(child, beamline, visit) for child in children]

            counts = Counter((beamline, visit) for _, beamline, visit in moves)
            for (beamline, visit), n in sorted(counts.items()):
                print(f"  root/{beamline}/{visit}/raw: {n} runs")
            print(f"{len(moves)} runs to move into {len(counts)} visits.")
            if dry_run:
                print("Nothing changed.")
                return

            visits = sorted(counts.keys() | {(b, v) for _, b, v in old_visits})
            # Beamline containers with nothing to move still need the new tag, or
            # blueapi can't see them.
            beamlines = {beamline for beamline, _ in visits} | set(
                await conn.scalars(
                    text(
                        "SELECT n.key FROM nodes n "
                        "JOIN node_access_tags_association a ON a.node_id = n.id "
                        "JOIN access_tags t ON t.id = a.tag_id "
                        "WHERE n.parent = 0 AND t.name = 'beamline:' || n.key"
                    )
                )
            )
            tags, beamline_ids, raw_ids = [], {}, {}

            def tag(node_id: int, name: str, subtree: bool = True) -> None:
                tags.append({"node_id": node_id, "tag": name, "subtree": subtree})

            for beamline in sorted(beamlines):
                node_id = await get_or_create(conn, ROOT_ID, beamline)
                beamline_ids[beamline] = node_id
                tag(node_id, beamline, subtree=False)
                tag(await get_or_create(conn, node_id, "public"), "public")
            for beamline, visit in visits:
                name = visit_tag(visit)
                node_id = await get_or_create(conn, beamline_ids[beamline], visit)
                raw = await get_or_create(conn, node_id, "raw")
                raw_ids[beamline, visit] = raw
                tag(node_id, name, subtree=False)
                tag(raw, name)

            if moves:
                await move(
                    conn,
                    [
                        {"node_id": node_id, "new_parent": raw_ids[beamline, visit]}
                        for node_id, beamline, visit in moves
                    ],
                )
            if old_visits:
                # Their children have all moved. Then the proposals, unless
                # something other than a visit is in them.
                ids = {"ids": [node_id for node_id, *_ in old_visits]}
                proposals = list(
                    await conn.scalars(
                        text("SELECT DISTINCT parent FROM nodes WHERE id = ANY(:ids)"),
                        ids,
                    )
                )
                await conn.execute(text("DELETE FROM nodes WHERE id = ANY(:ids)"), ids)
                await conn.execute(
                    text(
                        "DELETE FROM nodes p WHERE id = ANY(:ids) AND NOT EXISTS "
                        "(SELECT FROM nodes c WHERE c.parent = p.id)"
                    ),
                    {"ids": proposals},
                )
            tagged = await set_tags(conn, tags) if tags else 0
            print(f"Moved {len(moves)} runs, tagged {tagged} nodes.")
            await translate_tags(conn)
    finally:
        await engine.dispose()


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("database_uri", help="e.g. postgresql://user:pass@host/db")
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Skip the schema upgrade and only print what would move",
    )
    args = parser.parse_args()
    uri = ensure_specified_sql_driver(args.database_uri)

    asyncio.run(check_previous_migration(uri))
    if not args.dry_run:
        # Alembic runs its own event loop, so this has to sit outside asyncio.run.
        upgrade(ALEMBIC_INI_TEMPLATE_PATH, ALEMBIC_DIR, uri, "head")
    asyncio.run(migrate(uri, args.dry_run))


if __name__ == "__main__":
    main()
