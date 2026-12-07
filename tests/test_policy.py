import base64
import json
import uuid
from collections import defaultdict
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import h5py
import httpx2
import numpy
import pytest
import zarr
from fastapi import HTTPException
from pydantic import HttpUrl, SecretStr
from tiled.access_control import access_policies
from tiled.access_control.access_policies import ALL_ACCESS, NO_ACCESS
from tiled.access_control.protocols import ApprovedAccessTags
from tiled.adapters.mapping import MapAdapter
from tiled.catalog import in_memory
from tiled.config import parse_configs
from tiled.queries import AccessTagsFilter
from tiled.server.dependencies import get_entry
from tiled.server.schemas import Asset, DataSource, Principal, PrincipalType
from tiled.structures.container import ContainerStructure
from tiled.structures.core import StructureFamily
from tiled.structures.data_source import Management

from dls_tiled import policy as policy_module
from dls_tiled.policy import (
    SERVICE_ACCOUNT_TAGS_TTL,
    USER_TAGS_TTL,
    DiamondOpenPolicyAgentAuthorizationPolicy,
    _check_principal,
)

OPA = "http://opa.example:8181/v1/data/"
AUDIENCE = "tiled-audience"
TOKEN_INPUT = {"audience": AUDIENCE, "token": "the-token"}
RAW = ["i22", "cm1234-5", "raw"]
PROCESSED = ["i22", "cm1234-5", "processed"]
PUBLIC = ["i22", "public"]

# async tests run on anyio's pytest plugin, which ships with tiled's httpx2
pytestmark = pytest.mark.anyio


def make_principal(
    type: PrincipalType = PrincipalType.user, token: str | None = "the-token"
) -> Principal:
    return Principal(
        uuid=uuid.uuid4(),
        type=type,
        access_token=SecretStr(token) if token is not None else None,
    )


@pytest.fixture
def policy() -> DiamondOpenPolicyAgentAuthorizationPolicy:
    return DiamondOpenPolicyAgentAuthorizationPolicy(
        authorization_provider=HttpUrl(OPA), token_audience=AUDIENCE
    )


@pytest.fixture
def user() -> Principal:
    return make_principal()


class FakeOPA:
    """Records POSTs to the policy decision point and answers from a URL map."""

    def __init__(self, responses: dict[str, Any]):
        self.responses = responses
        self.requests: list[tuple[str, dict]] = []

    def handler(self, request: httpx2.Request) -> httpx2.Response:
        url = str(request.url)
        self.requests.append((url, json.loads(request.content)))
        return httpx2.Response(200, json=self.responses[url])


@pytest.fixture
def opa(monkeypatch) -> FakeOPA:
    fake = FakeOPA({})
    real_client = httpx2.AsyncClient

    def client(*args, **kwargs):
        return real_client(
            *args, transport=httpx2.MockTransport(fake.handler), **kwargs
        )

    monkeypatch.setattr(access_policies.httpx, "AsyncClient", client)
    return fake


class Node(Any):
    """A catalog node, as far as the policy looks at it."""

    def __init__(self, *path: str, tags: tuple[str, ...] = ()):
        self.path = path
        self.access_tags = frozenset(tags)
        self.node = SimpleNamespace(data_sources=[])

    async def path_segments(self):
        return list(self.path)


# --- principal checks ----------------------------------------------------------


def test_check_principal_none_is_401():
    with pytest.raises(HTTPException) as exc:
        _check_principal(None)

    assert exc.value.status_code == 401
    assert exc.value.headers == {"WWW-Authenticate": "Bearer"}


def test_check_principal_service_is_401():
    with pytest.raises(HTTPException) as exc:
        _check_principal(make_principal(type=PrincipalType.service))

    assert exc.value.status_code == 401
    assert "service" in exc.value.detail


def test_check_principal_user_passes(user):
    _check_principal(user)


@pytest.mark.parametrize(
    "principal", [make_principal(token=None), make_principal(PrincipalType.service)]
)
def test_build_input_omits_absent_token(policy, principal):
    body = json.loads(policy.build_input(principal, None, set()))

    assert body == {"input": {"audience": AUDIENCE}}


async def test_filters_rejects_service_principal(policy, opa):
    service = make_principal(type=PrincipalType.service)

    with pytest.raises(HTTPException) as exc:
        await policy.filters(Node(), service, None, set(), {"read:metadata"})

    assert exc.value.status_code == 401
    assert opa.requests == []


async def test_create_rejects_missing_principal(policy, opa):
    with pytest.raises(HTTPException) as exc:
        await policy.init_child_node(Node(*RAW), "scan", [], None, None, set())

    assert exc.value.status_code == 401
    assert opa.requests == []


# --- filters -------------------------------------------------------------------


@pytest.mark.parametrize(
    "node, path",
    [(Node(), []), (Node("i22"), ["i22"]), (Node(*RAW, "scan"), ["i22"])],
)
async def test_filters_asks_for_the_beamline(policy, user, opa, node, path):
    opa.responses[OPA + "tiled/user_sessions"] = {"result": ["2-1", "1-1"]}

    filters = await policy.filters(node, user, None, set(), {"read:metadata"})

    assert filters == [AccessTagsFilter(tags=["1-1", "2-1"])]
    assert opa.requests == [
        (OPA + "tiled/user_sessions", {"input": {**TOKEN_INPUT, "path": path}})
    ]


async def test_filters_wildcard_is_all_access(policy, user, opa):
    opa.responses[OPA + "tiled/user_sessions"] = {"result": ["*"]}

    assert await policy.filters(Node(), user, None, set(), set()) is ALL_ACCESS


async def test_filters_keeps_the_filter_on_configured_trees(policy, user, opa):
    opa.responses[OPA + "tiled/user_sessions"] = {"result": ["1-1"]}

    filters = await policy.filters(MapAdapter({}), user, None, set(), set())

    assert filters == [AccessTagsFilter(tags=["1-1"])]


@pytest.mark.parametrize("tags", [["1-1"], ["2-1"]])
@pytest.mark.parametrize("kind", ["hdf5", "zarr"])
async def test_browse_inside_a_registered_file(policy, user, opa, tmp_path, kind, tags):
    """Through tiled's own lookup: the file's tag covers all that is in it."""
    opa.responses[OPA + "tiled/user_sessions"] = {"result": tags}
    opa.responses[OPA + "tiled/scopes"] = {"result": ["read:metadata", "read:data"]}
    file = tmp_path / "file"
    if kind == "hdf5":
        with h5py.File(file, "w") as f:
            f["entry/x"] = numpy.ones(2)
    else:
        zarr.open_group(file, mode="w").create_group("entry").create_array(
            "x", data=numpy.ones(2)
        )
    source = DataSource(
        structure_family=StructureFamily.container,
        structure=ContainerStructure(keys=["entry"]),
        mimetype=f"application/x-{kind}",
        management=Management.external,
        assets=[
            Asset(
                data_uri=f"file://localhost{file}",
                is_directory=kind == "zarr",
                parameter="data_uris" if kind == "hdf5" else "data_uri",
                num=0 if kind == "hdf5" else None,
            )
        ],
    )
    metrics = defaultdict(lambda: defaultdict(float))
    catalog: Any = in_memory(readable_storage=[str(tmp_path)])
    await catalog.startup()
    try:
        await catalog.create_node(
            structure_family=StructureFamily.container,
            metadata={},
            key="file",
            data_sources=[source],
            access_tags=ApprovedAccessTags(["1-1"]),
        )

        async def get(path) -> Any:
            return await get_entry(
                path,
                ["read:data"],
                user,
                None,
                set(),
                catalog,
                {},
                metrics,
                None,
                policy,
            )

        if tags == ["1-1"]:
            assert list(await (await get("file")).keys_range()) == ["entry"]
            assert list((await get("file/entry")).keys()) == ["x"]
            assert (await get("file/entry/x")).structure().shape == (2,)
        else:
            for path in ("file", "file/entry", "file/entry/x"):
                with pytest.raises(HTTPException) as e:
                    await get(path)
                assert e.value.status_code == 404
    finally:
        await catalog.shutdown()


def jwt(claims: dict) -> str:
    payload = base64.urlsafe_b64encode(json.dumps(claims).encode()).rstrip(b"=")
    return f"header.{payload.decode()}.signature"


@pytest.fixture
def clock(monkeypatch) -> list[float]:
    now = [1000.0]
    monkeypatch.setattr(policy_module.time, "monotonic", lambda: now[0])
    return now


@pytest.mark.parametrize(
    "token, ttl",
    [
        (jwt({"fedid": "abc12345"}), USER_TAGS_TTL),
        (jwt({"fedid": "abc12345", "beamline": "i22"}), USER_TAGS_TTL),
        (jwt({"beamline": "i22"}), SERVICE_ACCOUNT_TAGS_TTL),
        ("not-a-jwt", USER_TAGS_TTL),  # unreadable: the shorter TTL
    ],
)
async def test_filters_cached_until_ttl(policy, opa, clock, token, ttl):
    opa.responses[OPA + "tiled/user_sessions"] = {"result": ["1-1"]}
    user = make_principal(token=token)

    first = await policy.filters(Node("i22"), user, None, set(), set())
    clock[0] += ttl - 1
    second = await policy.filters(Node(*RAW), user, None, set(), set())
    assert second == first
    # tiled writes per-request tag ids onto the filter, so it's never shared
    assert second[0] is not first[0]
    assert len(opa.requests) == 1
    clock[0] += 2
    await policy.filters(Node("i22"), user, None, set(), set())
    assert len(opa.requests) == 2


async def test_filters_cache_is_per_token_and_beamline(policy, opa, clock):
    opa.responses[OPA + "tiled/user_sessions"] = {"result": ["*"]}

    for token in ("token-a", "token-b"):
        for node in (Node(), Node("i22"), Node("b07")):
            await policy.filters(node, make_principal(token=token), None, set(), set())

    assert len(opa.requests) == 6


async def test_filters_no_result_not_cached(policy, user, opa, clock):
    opa.responses[OPA + "tiled/user_sessions"] = {}
    assert await policy.filters(Node(), user, None, set(), set()) is NO_ACCESS

    opa.responses[OPA + "tiled/user_sessions"] = {"result": ["*"]}
    assert await policy.filters(Node(), user, None, set(), set()) is ALL_ACCESS


# --- creating and modifying nodes ----------------------------------------------


@pytest.mark.parametrize("asked_for", [None, frozenset(), frozenset({"public"})])
async def test_created_node_gets_tags_from_opa(policy, user, opa, asked_for):
    opa.responses[OPA + "tiled/user_session"] = {"result": ["1234-5,p"]}

    result = await policy.init_child_node(
        Node(*PROCESSED), "a", [], user, None, set(), access_tags=asked_for
    )

    assert result == (True, frozenset({"1234-5,p"}))
    assert opa.requests == [
        (
            OPA + "tiled/user_session",
            {"input": {**TOKEN_INPUT, "path": [*PROCESSED, "a"]}},
        )
    ]


async def test_create_denied(policy, user, opa):
    opa.responses[OPA + "tiled/user_session"] = {}

    with pytest.raises(ValueError, match="Permission denied"):
        await policy.init_child_node(Node(*RAW), "scan", [], user, None, set())


async def test_create_without_a_path_is_refused(policy, user, opa):
    with pytest.raises(ValueError, match="path"):
        await policy.init_node(user, None, set(), frozenset({"public"}))


async def test_modify_node_identical_tags_still_asks_opa(policy, user, opa):
    # the metadata may be what changes
    opa.responses[OPA + "tiled/modify_session"] = {}
    node = Node("i22", "cm1234-5", tags=("1234-5",))

    with pytest.raises(ValueError, match="Permission denied"):
        await policy.modify_node(node, user, None, set(), frozenset({"1234-5"}))


async def test_modify_node_keeps_the_tags_opa_gives(policy, user, opa):
    opa.responses[OPA + "tiled/modify_session"] = {"result": ["1234-5,p"]}
    node = Node(*PROCESSED, tags=("1234-5,p",))

    result = await policy.modify_node(node, user, None, set(), frozenset({"public"}))

    assert result == (True, frozenset({"1234-5,p"}))
    assert opa.requests == [
        (OPA + "tiled/modify_session", {"input": {**TOKEN_INPUT, "path": PROCESSED}})
    ]


@pytest.mark.parametrize("answer", [{}, {"result": False}, {"result": None}])
async def test_modify_node_denied(policy, user, opa, answer):
    # tiled would write the returned tags even if told they weren't modified
    opa.responses[OPA + "tiled/modify_session"] = answer

    with pytest.raises(ValueError, match="Permission denied"):
        await policy.modify_node(Node(*RAW), user, None, set(), frozenset({"public"}))


# --- allowed_scopes ------------------------------------------------------------


@pytest.mark.parametrize(
    "node, sent", [(Node(*RAW), {"path": RAW}), (object(), {}), (None, {})]
)
async def test_allowed_scopes_sends_path(policy, user, opa, node, sent):
    # what is inside a registered file has no path of its own
    opa.responses[OPA + "tiled/scopes"] = {"result": ["read:metadata", "read:data"]}

    scopes = await policy.allowed_scopes(node, user, None, set())

    assert scopes == {"read:metadata", "read:data"}
    assert opa.requests == [(OPA + "tiled/scopes", {"input": {**TOKEN_INPUT, **sent}})]


async def test_allowed_scopes_without_result_is_empty(policy, user, opa):
    opa.responses[OPA + "tiled/scopes"] = {}

    assert await policy.allowed_scopes(Node(), user, None, set()) == set()


# --- registering files ---------------------------------------------------------


def external(*uris: str, **parameters) -> DataSource:
    return DataSource(
        structure_family=StructureFamily.array,
        structure=None,
        management=Management.external,
        parameters=parameters,
        assets=[Asset(data_uri=uri, is_directory=False) for uri in uris],
    )


@pytest.fixture
def dls(tmp_path) -> Path:
    for visit in ("cm1234-5", "cm1234-6"):
        directory = tmp_path / "i22" / "data" / "2026" / visit
        directory.mkdir(parents=True)
        (directory / "a.h5").touch()
    return tmp_path


async def register(dls, user, opa, path, data_source) -> str | None:
    """Check both ways of registering files, which must agree."""
    policy = DiamondOpenPolicyAgentAuthorizationPolicy(
        authorization_provider=HttpUrl(OPA),
        token_audience=AUDIENCE,
        visit_directory=f"{dls}/{{beamline}}/data/*/{{visit}}",
    )
    opa.responses[OPA + "tiled/user_session"] = {"result": ["tag"]}
    outcomes = []
    for check in (
        policy.init_child_node(Node(*path), "a", [data_source], user, None, set()),
        policy.modify_data_source(Node(*path, "a"), data_source, user, None, set()),
    ):
        try:
            await check
            outcomes.append(None)
        except ValueError as e:
            outcomes.append(str(e))
    assert outcomes[0] == outcomes[1]
    return outcomes[0]


async def test_register_files_in_the_visit(dls, user, opa):
    visit = f"file://localhost{dls}/i22/data/2026/cm1234-5"
    files = external(f"{visit}/a.h5", f"{visit}/processed/not/yet/written.h5")

    assert await register(dls, user, opa, PROCESSED, files) is None
    assert await register(dls, user, opa, [*PROCESSED, "group"], files) is None


@pytest.mark.parametrize(
    "uri, reason",
    [
        ("file://localhost{dls}/i22/data/2026/cm1234-6/a.h5", "is not in"),
        ("file://localhost{dls}/b07/data/2026/cm1234-5/a.h5", "is not in"),
        ("file://localhost{dls}/i22/data/2026/cm1234-55/a.h5", "is not in"),
        ("file://localhost{dls}/i22/data/2026", "is not in"),
        ("file://localhost{dls}/i22/data/x/2026/cm1234-5/a.h5", "is not in"),
        ("file://localhost/etc/passwd", "is not in"),
        (
            "file://localhost{dls}/i22/data/2026/cm1234-5/../cm1234-6/a.h5",
            "not a full path",
        ),
        ("file:a.h5", "not a full path"),
        ("a.h5", "not a local file"),
        ("file://elsewhere{dls}/i22/data/2026/cm1234-5/a.h5", "not a local file"),
        ("postgresql://tiled-postgres:5432/data", "not a local file"),
        ("s3://bucket/a.h5", "not a local file"),
    ],
)
async def test_register_other_files_refused(dls, user, opa, uri, reason):
    good = f"file://localhost{dls}/i22/data/2026/cm1234-5/a.h5"

    refusal = await register(
        dls, user, opa, PROCESSED, external(good, uri.format(dls=dls))
    )

    assert refusal and reason in refusal


@pytest.mark.parametrize("link", ["file", "directory"])
async def test_register_symlink_out_of_the_visit_refused(dls, user, opa, link):
    visits = dls / "i22" / "data" / "2026"
    if link == "file":
        (visits / "cm1234-5" / "link.h5").symlink_to(visits / "cm1234-6" / "a.h5")
        name = "link.h5"
    else:
        (visits / "cm1234-5" / "link").symlink_to(visits / "cm1234-6")
        name = "link/a.h5"

    refusal = await register(
        dls, user, opa, PROCESSED, external(f"file://localhost{visits}/cm1234-5/{name}")
    )

    assert refusal and "leads out of" in refusal


async def test_register_visit_behind_a_symlink(dls, user, opa):
    # the visit directory itself may be a link to other storage
    data = dls / "i22" / "data"
    (data / "2026").rename(dls / "storage")
    (data / "2026").symlink_to(dls / "storage")

    files = external(f"file://localhost{data}/2026/cm1234-5/a.h5")

    assert await register(dls, user, opa, PROCESSED, files) is None


@pytest.mark.parametrize("path", [PROCESSED, PUBLIC, [*PUBLIC, "raw"]])
async def test_location_in_parameters_refused(dls, user, opa, path):
    # an adapter would use these instead of the assets
    files = external(
        f"file://localhost{dls}/i22/data/2026/cm1234-5/a.h5",
        data_uris=["file://localhost/etc/passwd"],
    )

    assert "not parameters" in (await register(dls, user, opa, path, files) or "")


@pytest.mark.parametrize("path", [PUBLIC, [*PUBLIC, "raw"], [*PUBLIC, "processed"]])
async def test_public_takes_any_local_file(dls, user, opa, path):
    file = external("file://localhost/dls/i22/anywhere.h5")
    database = external("postgresql://tiled-postgres:5432/data")

    assert await register(dls, user, opa, path, file) is None
    assert "local file" in (await register(dls, user, opa, path, database) or "")


async def test_raw_is_not_restricted(dls, user, opa):
    files = external("file://localhost/dls/i22/commissioning/a.h5")

    assert await register(dls, user, opa, RAW, files) is None


@pytest.mark.parametrize("folder", [["i22"], RAW[:2], RAW, PROCESSED, PUBLIC])
async def test_folders_of_the_layout_are_plain_containers(user, opa, folder):
    where = (Node(*folder[:-1]), folder[-1])
    policy = DiamondOpenPolicyAgentAuthorizationPolicy(HttpUrl(OPA), AUDIENCE)
    opa.responses[OPA + "tiled/user_session"] = {"result": ["tag"]}
    written = DataSource(
        structure_family=StructureFamily.array,
        structure=None,
        management=Management.writable,
    )

    await policy.init_child_node(*where, [], user, None, set())
    for source in (written, external("file://localhost/dls/i22/a.h5")):
        with pytest.raises(ValueError, match="plain container"):
            await policy.init_child_node(*where, [source], user, None, set())


@pytest.mark.parametrize(
    "directory", ["data/{beamline}/{visit}", "/dls/{beamline}", "/dls/{visit}"]
)
def test_visit_directory_is_checked(directory):
    with pytest.raises(ValueError, match="visit_directory"):
        DiamondOpenPolicyAgentAuthorizationPolicy(
            HttpUrl(OPA), AUDIENCE, visit_directory=directory
        )


# --- loading through a tiled config --------------------------------------------


def test_loads_from_tiled_config(tmp_path):
    config_file = tmp_path / "config.yml"
    config_file.write_text(
        f"""
access_control:
  access_policy: dls_tiled.policy:DiamondOpenPolicyAgentAuthorizationPolicy
  args:
    authorization_provider: {OPA}
    token_audience: {AUDIENCE}
    create_node_endpoint: tiled/create
    allowed_tags_endpoint: tiled/tags
    scopes_endpoint: tiled/node_scopes
    modify_node_endpoint: tiled/modify
    visit_directory: /data/{{beamline}}/{{visit}}
    provider: diamond
trees:
  - path: /
    tree: tiled.examples.generated_minimal:tree
"""
    )

    config = parse_configs(config_file)

    policy = config.access_policy
    assert isinstance(policy, DiamondOpenPolicyAgentAuthorizationPolicy)
    assert policy._token_audience == AUDIENCE
    assert policy._create_node == OPA + "tiled/create"
    assert policy._user_tags == OPA + "tiled/tags"
    assert policy._node_scopes == OPA + "tiled/node_scopes"
    assert policy._modify_node == OPA + "tiled/modify"
    assert policy._visit_directory == "/data/{beamline}/{visit}"
    assert policy._provider == "diamond"
