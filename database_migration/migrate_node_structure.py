#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.11"
# dependencies = ["tiled[server]==0.2.23"]
# ///
"""Move runs into the beamline/visit/raw tree and tag them for the new policy.

Before, either of:  root/<run>
                    root/<beamline>/<proposal>/<visit>/<run>
After:              root/<beamline>/<visit>/raw/<run>
                    e.g. root/i22/cm12345-1/raw/<run>

The catalog schema is upgraded to tiled 0.2.23 first. Everything after that is
one transaction, so it happens completely or not at all.

Each visit also gets a processed container and each beamline a public one, and
proposal and visit containers left empty by the move are deleted. Tags are the
ones tiled.rego gives each path: the beamline, "public", 12345-1, and
"12345-1,p" for processed. Whatever a moved run's nodes were tagged with before
is replaced, including nodes that had no tags.

Runs at the root without start.instrument / start.instrument_session, or whose
instrument_session doesn't parse, are left where they are and listed. If they
are tagged with a visit under an earlier policy they get its new tag, so the
visit's users can still find them. A bare numeric session id can only be
translated with --authz-data (the authz bundle's data.json).

Safe to rerun: anything already moved isn't looked at again. Postgres only.

Example:
    uv run --script database_migration/migrate_node_structure.py \\
        postgresql://user:pass@host:5432/tiled --dry-run
"""

import argparse
import asyncio
import json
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
# nodes_closure, both of which planning the move relies on.
CLOSURE_REVISION = "e05e918092c3"
# The visits tiled.rego accepts, e.g. "cm12345-1"
VISIT_RE = re.compile(r"^(?P<proposal>[a-z]{2}(?P<number>[1-9]\d*))-(?P<visit>\d+)$")
# A visit's tag under the previous policy
OLD_VISIT_TAG_RE = re.compile(r"^beamline:[^,]+,proposal:\d+,session:(\d+-\d+)$")

# Runs at the root, and everything in a visit container of the previous tree
ROOT_RUNS = """
SELECT id, key, metadata #>> '{start,instrument}',
       metadata #>> '{start,instrument_session}'
FROM nodes WHERE parent = 0
"""
OLD_VISITS = """
SELECT v.id, b.key, p.key, v.key
FROM nodes v JOIN nodes p ON p.id = v.parent JOIN nodes b ON b.id = p.parent
WHERE b.parent = 0 AND v.structure_family = 'container'
"""


def visit_tag(visit: str) -> str:
    match = VISIT_RE.match(visit)
    assert match, visit
    return f"{int(match['number'])}-{int(match['visit'])}"


def plan_root_runs(runs):
    """Split root nodes, (id, key, beamline, visit), into (moves, skipped).

    moves: (node_id, beamline, visit)
    """
    moves, skipped = [], []
    for node_id, key, beamline, visit in runs:
        if beamline and "/" not in beamline and VISIT_RE.match(visit or ""):
            moves.append((node_id, beamline, visit))
        else:
            skipped.append((key, beamline, visit))
    return moves, skipped


def plan_old_visits(nodes):
    """The (id, beamline, visit) of the nodes, (id, beamline, proposal, visit),
    that are visit containers in the previous tree."""
    return [
        (node_id, beamline, visit)
        for node_id, beamline, proposal, visit in nodes
        if (match := VISIT_RE.match(visit)) and match["proposal"] == proposal
    ]


def translate_tag(tag: str, sessions: dict) -> str | None:
    """The new tag for a visit's tag under an earlier policy, if it is one.

    sessions is authz data's, keyed by the id used as a tag at first.
    """
    if match := OLD_VISIT_TAG_RE.match(tag):
        return match[1]
    if session := sessions.get(tag):
        return f"{session['proposal_number']}-{session['visit_number']}"
    return None


async def current_revision(uri: str) -> str | None:
    engine = create_async_engine(uri)
    try:
        return await get_current_revision(engine, ALL_REVISIONS)
    finally:
        await engine.dispose()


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


async def translate_tags(conn, sessions: dict) -> None:
    """Give what wasn't moved the new tag of the visit it was tagged with."""
    used = (
        await conn.execute(
            text(
                "SELECT t.id, t.name, count(*) FROM access_tags t "
                "JOIN node_access_tags_association a ON a.tag_id = t.id GROUP BY t.id"
            )
        )
    ).all()
    new = {i: tag for i, name, _ in used if (tag := translate_tag(name, sessions))}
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
    if unknown := sum(n for i, name, n in used if name.isdigit() and i not in new):
        print(f"{unknown} nodes keep a session id --authz-data doesn't have.")


async def migrate(uri: str, dry_run: bool, sessions: dict) -> None:
    engine = create_async_engine(uri)
    try:
        async with engine.begin() as conn:
            if not dry_run:
                # Readers may carry on; anything that writes nodes waits.
                await conn.execute(text("LOCK TABLE nodes IN SHARE ROW EXCLUSIVE MODE"))
            moves, skipped = plan_root_runs((await conn.execute(text(ROOT_RUNS))).all())
            # Root nodes with no start doc are beamline containers (or anything
            # else that isn't a run) - not worth reporting.
            for key, beamline, visit in skipped:
                if beamline or visit:
                    print(f"Skipping {key}: {beamline=} {visit=}")
            old_visits = plan_old_visits((await conn.execute(text(OLD_VISITS))).all())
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
                tag(await get_or_create(conn, node_id, "processed"), f"{name},p")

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
            await translate_tags(conn, sessions)
    finally:
        await engine.dispose()


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("database_uri", help="e.g. postgresql://user:pass@host/db")
    parser.add_argument(
        "--authz-data",
        type=argparse.FileType(),
        help="the authz bundle's data.json, to translate the numeric session ids "
        "that runs left at the root may be tagged with",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Skip the schema upgrade and only print what would move",
    )
    args = parser.parse_args()
    uri = ensure_specified_sql_driver(args.database_uri)
    sessions = {}
    if args.authz_data:
        data = json.load(args.authz_data)
        sessions = data.get("diamond", {}).get("data", data)["sessions"]

    if (revision := asyncio.run(current_revision(uri))) is None:
        raise SystemExit("Database is not a tiled catalog; run `tiled catalog init`.")
    if not args.dry_run:
        # Alembic runs its own event loop, so this has to sit outside asyncio.run.
        upgrade(ALEMBIC_INI_TEMPLATE_PATH, ALEMBIC_DIR, uri, "head")
        revision = asyncio.run(current_revision(uri))
    print(f"Catalog schema at revision {revision}")
    if revision not in ALL_REVISIONS or ALL_REVISIONS.index(
        revision
    ) > ALL_REVISIONS.index(CLOSURE_REVISION):
        raise SystemExit(
            f"Revision {revision} predates the closure table ({CLOSURE_REVISION}), "
            "so a dry run can't tell what would move. Try it on a restored backup."
        )
    asyncio.run(migrate(uri, args.dry_run, sessions))


if __name__ == "__main__":
    main()
