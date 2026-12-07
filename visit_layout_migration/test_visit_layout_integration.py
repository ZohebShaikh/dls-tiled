"""Migrate a real tiled dump and use it through dls-tiled, Keycloak and OPA.

Needs docker compose, git and uv. Runs against a small seeded catalog in the old
layout (what CI does):

    uv run pytest visit_layout_migration/test_visit_layout_integration.py

or against a custom-format dump of the real database, taken after
database_migration was run on it:

    PROD_DUMP=backup/tiled.dump uv run pytest \\
        visit_layout_migration/test_visit_layout_integration.py

The stack in integration/compose.yaml is torn down afterwards; set KEEP_STACK=1
to leave it up for poking at.

What it checks:
  - every run is at <beamline>/<visit>/raw/<run> with its metadata unchanged, and
    its whole subtree came with it and is tagged with its visit
  - an admin can read it through tiled, a user on one visit sees only that
    visit's runs
  - blueapi's service account can write raw data, and only users on the visit
    can write processed data and register the visit's files
Array data isn't read back: the dump holds the catalog, not the files.
"""

import json
import os
import subprocess
import tempfile
from collections import Counter
from pathlib import Path

import httpx2 as httpx
import pytest
from migrate_to_visit_layout import OLD_VISITS, VISIT_RE, plan_old_visits, visit_tag

HERE = Path(__file__).parent
STACK = HERE / "integration"
PREVIOUS = HERE.parent / "database_migration" / "migrate_node_structure.py"
COMPOSE = ["docker", "compose", "-f", str(STACK / "compose.yaml")]
URI = "postgresql://postgres:postgres@localhost:5433/tiled"
KEYCLOAK = "http://localhost:8081"
TILED = "http://localhost:8407/api/v1"
DUMP = os.environ.get("PROD_DUMP")
# The tiled production is on, so the catalog starts from its schema
OLD_TILED = ["uv", "run", "--no-project", "--with", "tiled[server]==0.2.18", "tiled"]
# The policy, until it is in a release of DiamondLightSource/authz
AUTHZ = "https://github.com/ZohebShaikh/authz"
AUTHZ_REF = "fc00542eb019b5beff0e737567cbd9fdbc6c59bb"
# Runs as they were before the previous migration, at the root, tagged with the
# id of their session: (key, beamline, session). It can't place the last one.
SEED_RUNS = [
    ("run-1", "i22", "cm12345-1"),
    ("run-2", "i22", "cm12345-1"),
    ("run-3", "i22", "cm12345-2"),
    ("run-4", "p45", "mx67890-3"),
    ("no-session", "i22", None),
]


def compose(*args: str, **kwargs) -> subprocess.CompletedProcess:
    return subprocess.run([*COMPOSE, *args], check=True, **kwargs)


def psql(query: str) -> str:
    return compose(
        "exec",
        "-T",
        "postgres",
        "psql",
        "-U",
        "postgres",
        "-d",
        "tiled",
        "-AtXc",
        query,
        capture_output=True,
        text=True,
    ).stdout


def sql(query: str):
    """Run a query that returns one JSON value and decode it."""
    return json.loads(psql(query))


def seed() -> None:
    """A catalog as the previous migration leaves it, by running that on one with
    SEED_RUNS at the root, each with a tagged and an untagged child."""
    subprocess.run([*OLD_TILED, "catalog", "init", URI], check=True)
    columns = "(parent, key, structure_family, metadata, specs, access_blob)"
    for i, (key, beamline, session) in enumerate(SEED_RUNS, start=1):
        start = {"uid": key, "instrument": beamline, "instrument_session": session}
        metadata, blob = json.dumps({"start": start}), json.dumps({"tags": [str(i)]})
        psql(
            f"INSERT INTO nodes {columns} VALUES "
            f"(0, '{key}', 'container', '{metadata}', '[]', '{blob}')"
        )
    # Separate statements, so the closure trigger has the runs' rows to join.
    for child, blob in (("primary", "access_blob"), ("untagged", "'{}'")):
        psql(
            f"INSERT INTO nodes {columns} SELECT id, '{child}', 'container', "
            f"'{{}}', '[]', {blob} FROM nodes WHERE parent = 0"
        )

    with pytest.raises(subprocess.CalledProcessError):
        migrate()  # not before the previous one
    with tempfile.NamedTemporaryFile("w", suffix=".json") as data:
        visit = {"beamline": "i22", "proposal_number": 12345, "visit_number": 1}
        json.dump({"sessions": {str(len(SEED_RUNS)): visit}}, data)
        data.flush()
        subprocess.run(
            ["uv", "run", "--script", PREVIOUS, URI, "--authz-data", data.name],
            check=True,
        )
    # A beamline blueapi has made the container for and nothing else
    psql(
        f"INSERT INTO nodes {columns} VALUES (0, 'b07', 'container', '{{}}', '[]', "
        """'{"tags": ["beamline:b07", "visible:beamline:b07"]}')"""
    )


def rows(query: str) -> list:
    return sql(f"SELECT coalesce(json_agg(q), '[]') FROM ({query}) q")


def snapshot(where: str) -> dict[int, dict]:
    """Nodes with their metadata, subtree size and number of ancestors."""
    found = rows(
        "SELECT n.id, n.key, n.metadata, "
        "(SELECT count(*) FROM nodes_closure c WHERE c.ancestor = n.id) subtree, "
        "(SELECT count(*) FROM nodes_closure c WHERE c.descendant = n.id) ancestors "
        f"FROM nodes n WHERE {where}"
    )
    return {row["id"]: row for row in found}


def ids(node_ids) -> str:
    return "ANY(ARRAY[" + ",".join(map(str, node_ids)) + "]::int[])"


def migrate() -> None:
    # The way the README runs it, with the script's own pinned dependencies.
    subprocess.run(
        ["uv", "run", "--script", str(HERE / "migrate_to_visit_layout.py"), URI],
        check=True,
    )


def fetch_policy() -> None:
    where = STACK / "opa" / "authz"
    subprocess.run(["git", "init", "-q", str(where)], check=True)
    for args in (
        ["fetch", "-q", "--depth=1", AUTHZ, AUTHZ_REF],
        ["checkout", "-q", "FETCH_HEAD"],
    ):
        subprocess.run(["git", "-C", str(where), *args], check=True)


def make_client(
    admin: httpx.Client, name: str, claims: dict[str, str], *audiences: str
) -> None:
    """A service account whose tokens carry these claims and audiences."""
    client_id = f"migration-test-{name}"
    if admin.get("/clients", params={"clientId": client_id}).json():
        return
    mapper = {"protocol": "openid-connect", "consentRequired": False}
    admin.post(
        "/clients",
        json={
            "clientId": client_id,
            "secret": "secret",
            "standardFlowEnabled": False,
            "serviceAccountsEnabled": True,
            "protocolMappers": [
                {
                    **mapper,
                    "name": claim,
                    "protocolMapper": "oidc-hardcoded-claim-mapper",
                    "config": {
                        "claim.name": claim,
                        "claim.value": value,
                        "jsonType.label": "String",
                        "access.token.claim": "true",
                    },
                }
                for claim, value in claims.items()
            ]
            + [
                {
                    **mapper,
                    "name": f"{audience}-audience",
                    "protocolMapper": "oidc-audience-mapper",
                    "config": {
                        "included.custom.audience": audience,
                        "access.token.claim": "true",
                    },
                }
                for audience in audiences
            ],
        },
    ).raise_for_status()


def tiled_client(name: str) -> httpx.Client:
    token = httpx.post(
        f"{KEYCLOAK}/realms/master/protocol/openid-connect/token",
        data={
            "client_id": f"migration-test-{name}",
            "client_secret": "secret",
            "grant_type": "client_credentials",
        },
    )
    token.raise_for_status()
    return httpx.Client(
        base_url=TILED,
        headers={"Authorization": f"Bearer {token.json()['access_token']}"},
        timeout=30,
    )


def opa_data(sessions: list[tuple[str, int, int]]) -> dict:
    """OPA data giving admin everything and alice the first visit only."""
    ids = {s: i for i, s in enumerate(sessions, start=1)}
    beamlines: dict = {}
    proposals: dict = {}
    for (beamline, number, visit), i in ids.items():
        beamlines.setdefault(beamline, {"sessions": []})["sessions"].append(i)
        proposals.setdefault(str(number), {"sessions": {}})["sessions"][str(visit)] = i
    subject = {"permissions": [], "proposals": [], "sessions": []}
    return {
        "diamond": {
            "data": {
                "beamlines": beamlines,
                "proposals": proposals,
                "sessions": {
                    str(i): {
                        "beamline": beamline,
                        "proposal_number": number,
                        "visit_number": visit,
                    }
                    for (beamline, number, visit), i in ids.items()
                },
                "subjects": {
                    "admin": {**subject, "permissions": ["super_admin"]},
                    "alice": {**subject, "sessions": [1]},
                },
            }
        }
    }


def wait_for_tiled() -> None:
    for _ in range(60):
        try:
            if httpx.get(f"{TILED}/").status_code < 500:
                return
        except httpx.TransportError:
            pass
        subprocess.run(["sleep", "2"])
    compose("logs", "tiled")
    raise TimeoutError("tiled didn't come up")


@pytest.fixture(scope="module")
def migrated():
    """Restore the dump, migrate it, bring up tiled; yield before and plan."""
    compose("up", "-d", "--wait", "postgres", "keycloak")
    try:
        compose(
            "exec",
            "-T",
            "postgres",
            "dropdb",
            "-U",
            "postgres",
            "--if-exists",
            "--force",
            "tiled",
        )
        compose("exec", "-T", "postgres", "createdb", "-U", "postgres", "tiled")
        if DUMP:
            with open(DUMP, "rb") as f:
                # Production roles don't exist here, so drop ownership and grants.
                compose(
                    "exec",
                    "-T",
                    "postgres",
                    "pg_restore",
                    "-U",
                    "postgres",
                    "-d",
                    "tiled",
                    "--no-owner",
                    "--no-acl",
                    "--exit-on-error",
                    stdin=f,
                )
        else:
            seed()
        old = rows(
            OLD_VISITS.replace(
                "v.id, b.key, p.key, v.key", "v.id, b.key b, p.key p, v.key v"
            )
        )
        moves = [
            (child["id"], beamline, visit)
            for node_id, beamline, visit in plan_old_visits(
                [tuple(r.values()) for r in old]
            )
            for child in rows(f"SELECT id FROM nodes WHERE parent = {node_id}")
        ]
        assert moves, "the dump has no runs to move"
        before = snapshot(f"id = {ids(m[0] for m in moves)}")

        migrate()

        sessions = sorted(
            {
                (beamline, int(m["number"]), int(m["visit"]))
                for _, beamline, visit in moves
                if (m := VISIT_RE.match(visit))
            }
        )
        fetch_policy()
        data_dir = STACK / "opa" / "opa_data"
        data_dir.mkdir(exist_ok=True)
        (data_dir / "data.json").write_text(json.dumps(opa_data(sessions)))
        # Without roots each bundle claims everything and OPA refuses to load both.
        (data_dir / ".manifest").write_text(json.dumps({"roots": ["diamond/data"]}))

        with httpx.Client(base_url=f"{KEYCLOAK}/admin/realms/master") as admin:
            token = httpx.post(
                f"{KEYCLOAK}/realms/master/protocol/openid-connect/token",
                data={
                    "client_id": "admin-cli",
                    "username": "admin",
                    "password": "admin",
                    "grant_type": "password",
                },
            ).json()["access_token"]
            admin.headers["Authorization"] = f"Bearer {token}"
            for fedid in ("admin", "alice"):
                make_client(admin, fedid, {"fedid": fedid}, "account")
            writer = {"beamline": sessions[0][0]}
            make_client(admin, "blueapi", writer, "account", "tiled-writer")

        compose("up", "-d", "--build", "opa", "tiled")
        wait_for_tiled()
        yield before, moves
    finally:
        if not os.environ.get("KEEP_STACK"):
            compose("down", "-v")


def raw(beamline: str, visit: str) -> str:
    return f"{beamline}/{visit}/raw"


def first_visit(moves) -> tuple[str, str]:
    """The beamline and visit alice is on."""
    return min(
        ((b, v) for _, b, v in moves),
        key=lambda m: (m[0], *map(int, visit_tag(m[1]).split("-"))),
    )


def test_runs_moved_with_subtrees_and_tags(migrated):
    before, moves = migrated
    after = snapshot(f"id = {ids(before)}")
    tags = {
        row["id"]: row["tags"]
        for row in rows(
            "SELECT r.id, array_agg(DISTINCT coalesce(t.name, 'none')) tags "
            "FROM nodes r JOIN nodes_closure c ON c.ancestor = r.id "
            "LEFT JOIN node_access_tags_association a ON a.node_id = c.descendant "
            "LEFT JOIN access_tags t ON t.id = a.tag_id "
            f"WHERE r.id = {ids(before)} GROUP BY r.id"
        )
    }
    for node_id, _, visit in moves:
        assert after[node_id]["metadata"] == before[node_id]["metadata"]
        assert after[node_id]["subtree"] == before[node_id]["subtree"]
        # itself, raw, visit, beamline, root
        assert after[node_id]["ancestors"] == 5
        assert tags[node_id] == [visit_tag(visit)]


def test_containers(migrated):
    _, moves = migrated
    containers = {
        row["path"]: row["tags"]
        for row in rows(
            "SELECT (SELECT string_agg(p.key, '/' ORDER BY c.depth DESC) "
            "FROM nodes_closure c JOIN nodes p ON p.id = c.ancestor "
            "WHERE c.descendant = n.id AND p.id != 0) path, "
            "(SELECT array_agg(t.name) FROM node_access_tags_association a "
            "JOIN access_tags t ON t.id = a.tag_id WHERE a.node_id = n.id) tags "
            "FROM nodes n WHERE n.id != 0 AND NOT n.metadata ? 'start'"
        )
    }
    for _, beamline, visit in moves:
        tag = visit_tag(visit)
        assert containers[beamline] == [beamline]
        assert containers[f"{beamline}/public"] == ["public"]
        assert containers[f"{beamline}/{visit}"] == [tag]
        assert containers[f"{beamline}/{visit}/raw"] == [tag]
        # the proposal level is gone
        assert f"{beamline}/{visit.split('-')[0]}" not in containers
    if not DUMP:
        assert containers["b07"] == ["b07"]


def test_admin_reads_every_moved_run(migrated):
    before, moves = migrated
    expected = Counter(raw(beamline, visit) for _, beamline, visit in moves)
    with tiled_client("admin") as client:
        for node_id, beamline, visit in moves:
            run = before[node_id]
            response = client.get(f"/metadata/{raw(beamline, visit)}/{run['key']}")
            assert response.status_code == 200, response.text
            found = response.json()["data"]["attributes"]["metadata"]
            assert found == run["metadata"]
        for where, count in expected.items():
            response = client.get(f"/search/{where}", params={"page[limit]": 0})
            assert response.status_code == 200, response.text
            assert response.json()["meta"]["count"] == count, where


@pytest.mark.skipif(bool(DUMP), reason="about a seeded run")
def test_run_left_at_root_keeps_its_visit(migrated):
    with tiled_client("alice") as client:
        assert client.get("/metadata/no-session").status_code == 200
        assert client.get("/metadata/no-session/primary").status_code == 200


def test_user_sees_only_their_visit(migrated):
    before, moves = migrated
    mine = first_visit(moves)
    with tiled_client("alice") as client:
        top = client.get("/search/", params={"page[limit]": 300})
        assert top.status_code == 200, top.text
        # every beamline's container, since each leads to its public data
        beamlines = {beamline for _, beamline, _ in moves}
        assert beamlines <= {node["id"] for node in top.json()["data"]}
        for node_id, beamline, visit in moves:
            assert client.get(f"/metadata/{beamline}/public").status_code == 200
            where = f"{raw(beamline, visit)}/{before[node_id]['key']}"
            response = client.get(f"/metadata/{where}")
            expected = 200 if (beamline, visit) == mine else 404
            assert response.status_code == expected, where


def create(client: httpx.Client, path: str, **extra) -> int:
    parent, _, key = path.rpartition("/")
    body = {"id": key, "structure_family": "container", "metadata": {}, "specs": []}
    body |= {"data_sources": [], **extra}
    return client.post(f"/metadata/{parent}", json=body).status_code


def register(client: httpx.Client, path: str, file: str, family: str = "array") -> int:
    """Register a file's dataset "data", or all of it as a container."""
    parent, _, key = path.rpartition("/")
    data_type = {"endianness": "little", "kind": "f", "itemsize": 8}
    source = {
        "structure_family": "array",
        "structure": {
            "data_type": data_type,
            "chunks": [[1]],
            "shape": [1],
            "dims": None,
            "resizable": False,
        },
        "mimetype": "application/x-hdf5",
        "parameters": {"dataset": "data"},
        "management": "external",
        "assets": [
            {
                "data_uri": f"file://localhost{file}",
                "is_directory": False,
                "parameter": "data_uris",
                "num": 0,
            }
        ],
    }
    if family == "container":
        source |= {"structure": {"keys": ["entry"]}, "parameters": {}}
        source["structure_family"] = family
    body = {"id": key, "structure_family": family, "metadata": {}, "specs": []}
    body["data_sources"] = [source]
    return client.post(f"/register/{parent}", json=body).status_code


def test_user_makes_the_processed_folder(migrated):
    _, moves = migrated
    visit = "/".join(first_visit(moves))
    with tiled_client("blueapi") as client:
        assert create(client, f"{visit}/processed") == 403
    with tiled_client("alice") as client:
        assert create(client, f"{visit}/other") == 403
        beamline, name = first_visit(moves)
        file = f"/dls/{beamline}/data/2026/{name}/a.h5"
        for family in ("array", "container"):
            assert register(client, f"{visit}/processed", file, family) == 403
        assert create(client, f"{visit}/processed") == 200
        assert create(client, f"{visit}/processed") == 409
        # adding to the visit doesn't extend to changing it
        for body in ({"metadata": {"a": 1}}, {"metadata": {}, "specs": []}):
            assert client.put(f"/metadata/{visit}", json=body).status_code == 403


def test_who_writes_where(migrated):
    _, moves = migrated
    beamline, visit = first_visit(moves)
    base = f"{beamline}/{visit}"
    allowed = {
        "blueapi": [f"{base}/raw/new"],
        "alice": [f"{base}/processed/new"],
        "admin": [f"{beamline}/public/new"],
    }
    everywhere = [path for paths in allowed.values() for path in paths]
    for name, paths in allowed.items():
        with tiled_client(name) as client:
            for path in everywhere:
                # whatever tags are asked for, the path's are given
                status = create(client, f"{path}-{name}", access_tags=["public"])
                if path in paths:
                    assert status == 200, (name, path)
                elif (name, path) != ("admin", f"{base}/processed/new"):
                    # super admins have access to every visit
                    assert status in (403, 404), (name, path)
    tags = rows(
        "SELECT t.name FROM nodes n "
        "JOIN node_access_tags_association a ON a.node_id = n.id "
        "JOIN access_tags t ON t.id = a.tag_id WHERE n.key = 'new-alice'"
    )
    assert tags == [{"name": f"{visit_tag(visit)},p"}]


def test_register_only_the_visits_files(migrated):
    _, moves = migrated
    beamline, visit = first_visit(moves)
    processed = f"{beamline}/{visit}/processed"
    data = f"/dls/{beamline}/data/2026"
    with tiled_client("alice") as client:
        assert register(client, f"{processed}/ok", f"{data}/{visit}/a.h5") == 200
        for file in (
            f"{data}/{visit}9/a.h5",
            f"{data}/{visit}/../other/a.h5",
            "/etc/passwd",
        ):
            assert register(client, f"{processed}/bad", file) == 403, file


def test_browse_inside_a_registered_file(migrated):
    _, moves = migrated
    beamline, visit = first_visit(moves)
    file = f"/dls/{beamline}/data/2026/{visit}/browse.h5"
    script = (
        "import h5py, os, sys; os.makedirs(os.path.dirname(sys.argv[1]), exist_ok=True)"
        "; h5py.File(sys.argv[1], 'w')['entry/x'] = [1.0, 2.0]"
    )
    compose("exec", "-T", "-u", "root", "tiled", "python", "-c", script, file)
    node = f"{beamline}/{visit}/processed/browse"
    with tiled_client("alice") as client:
        assert register(client, node, file, "container") == 200
        for path, keys in ((node, ["entry"]), (f"{node}/entry", ["x"])):
            response = client.get(f"/search/{path}")
            assert response.status_code == 200, response.text
            assert [child["id"] for child in response.json()["data"]] == keys
        response = client.get(
            f"/array/full/{node}/entry/x", headers={"Accept": "application/json"}
        )
        assert response.json() == [1.0, 2.0]


def test_rerun_changes_nothing(migrated):
    # last, since it looks at everything the tests above wrote too
    state = (
        "SELECT n.id, n.parent, n.key, (SELECT array_agg(a.tag_id ORDER BY a.tag_id) "
        "FROM node_access_tags_association a WHERE a.node_id = n.id) tags "
        "FROM nodes n ORDER BY n.id"
    )
    before = rows(state)
    migrate()
    assert rows(state) == before
