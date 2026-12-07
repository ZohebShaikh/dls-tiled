"""Diamond Light Source tiled access policy, backed by Open Policy Agent.

The tree it serves, and who writes where, is described in authz's tiled.rego:

    <beamline>/public/...
    <beamline>/<visit>/raw/<scan>
    <beamline>/<visit>/processed/<uuid>

Ported from Zoheb Shaikh's diamond-tiled
(https://github.com/DiamondLightSource/diamond-tiled).
"""

import base64
import json
import logging
import time
from collections.abc import Sequence
from pathlib import Path, PurePosixPath
from urllib.parse import urlparse

import anyio.to_thread
from fastapi import HTTPException
from pydantic import HttpUrl
from starlette.status import (
    HTTP_401_UNAUTHORIZED,
)
from tiled.access_control.access_policies import (
    ALL_ACCESS,
    NO_ACCESS,
    ExternalPolicyDecisionPoint,
    ResultHolder,
)
from tiled.access_control.protocols import normalize_access_tags
from tiled.access_control.scopes import NO_SCOPES
from tiled.adapters.mapping import MapAdapter
from tiled.adapters.protocols import BaseAdapter
from tiled.catalog.adapter import file_uris_outside_directories
from tiled.queries import AccessTagsFilter
from tiled.server.schemas import DataSource, Principal, PrincipalType
from tiled.type_aliases import AccessTags, Filters, Scopes
from tiled.utils import path_from_uri

logger = logging.getLogger(__name__)

# How long a caller's user_sessions answer is reused before OPA is asked again,
# so a change in authz takes up to this long to reach tiled. Service accounts
# (tokens without a fedid, as tiled.rego tells them apart) change rarely.
USER_TAGS_TTL = 60  # seconds
SERVICE_ACCOUNT_TAGS_TTL = 450  # seconds, 7.5 minutes


def _tags_ttl(token: str) -> int:
    """How long to cache this token's tags. Reads the JWT payload unverified,
    since tiled has already verified the token; one that can't be read gets the
    shorter user TTL rather than the service-account one."""
    try:
        payload = token.split(".")[1]
        claims = json.loads(
            base64.urlsafe_b64decode(payload + "=" * (-len(payload) % 4))
        )
        is_user = "fedid" in claims
    except (IndexError, ValueError, TypeError):
        is_user = True
    return USER_TAGS_TTL if is_user else SERVICE_ACCOUNT_TAGS_TTL


def _check_principal(principal: Principal | None):
    if not isinstance(principal, Principal):
        raise HTTPException(
            status_code=HTTP_401_UNAUTHORIZED,
            detail="Principal is None",
            headers={"WWW-Authenticate": "Bearer"},
        )
    if principal.type != PrincipalType.user:
        raise HTTPException(
            status_code=HTTP_401_UNAUTHORIZED,
            detail=f"Principal of type {PrincipalType.user}"
            f" required but given {principal.type}",
            headers={"WWW-Authenticate": "Bearer"},
        )


async def _path(node: BaseAdapter | None) -> list[str] | None:
    """The node's keys from the root, or None for something inside a registered
    file, which isn't in the catalog."""
    if not hasattr(node, "path_segments"):
        return None
    return list(await node.path_segments())  # type: ignore


def _holds_file_contents(node: BaseAdapter) -> bool:
    """Whether the node's children are in a registered file, so have no tags."""
    if hasattr(node, "path_segments"):
        return bool(node.node.data_sources)  # type: ignore
    # A plain MapAdapter is what tiled joins several configured trees with.
    return type(node) is not MapAdapter


class DiamondOpenPolicyAgentAuthorizationPolicy(ExternalPolicyDecisionPoint):
    def __init__(
        self,
        authorization_provider: HttpUrl,
        token_audience: str,
        create_node_endpoint: str = "tiled/user_session",
        allowed_tags_endpoint: str = "tiled/user_sessions",
        scopes_endpoint: str = "tiled/scopes",
        modify_node_endpoint: str = "tiled/modify_session",
        visit_directory: str = "/dls/{beamline}/data/*/{visit}",
        provider: str | None = None,
    ):
        """visit_directory is where a visit's files are: files registered under
        its processed node must be inside. "*" matches one directory, the year."""
        if not PurePosixPath(visit_directory).is_absolute():
            raise ValueError("visit_directory must be an absolute path")
        if "{beamline}" not in visit_directory or "{visit}" not in visit_directory:
            raise ValueError("visit_directory must contain {beamline} and {visit}")
        self._token_audience = token_audience
        self._visit_directory = visit_directory
        # (access token, beamline) -> (monotonic expiry, OPA's user_sessions tags)
        self._tags_cache: dict[
            tuple[str, str | None], tuple[float, frozenset[str]]
        ] = {}

        super().__init__(
            authorization_provider=authorization_provider,
            create_node_endpoint=create_node_endpoint,
            allowed_tags_endpoint=allowed_tags_endpoint,
            scopes_endpoint=scopes_endpoint,
            provider=provider,
            modify_node_endpoint=modify_node_endpoint,
        )

    async def init_node(
        self,
        principal: Principal,
        authn_access_tags: AccessTags | None,
        authn_scopes: Scopes,
        access_tags: AccessTags | None = None,
    ) -> tuple[bool, AccessTags]:
        # tiled calls init_child_node for nodes; this is for anything else.
        raise ValueError("Access is decided by path, and this has none")

    async def init_child_node(
        self,
        parent: BaseAdapter,
        key: str,
        data_sources: list[DataSource],
        principal: Principal,
        authn_access_tags: AccessTags | None,
        authn_scopes: Scopes,
        access_tags: AccessTags | None = None,
    ) -> tuple[bool, AccessTags]:
        """The new node's tags follow from its path, whatever the client asked
        for, so that nobody can widen access to a visit's data."""
        _check_principal(principal)
        path = [*(await _path(parent) or []), key]
        decision = await self._get_external_decision(
            self._create_node,
            self.build_input(principal, authn_access_tags, authn_scopes, path=path),
            ResultHolder[list[str]],
        )
        if decision and decision.result is not None:
            for data_source in data_sources:
                await self._check_files(path, data_source)
            return (True, normalize_access_tags(decision.result))
        raise ValueError(f"Permission denied, not able to add {'/'.join(path)}")

    async def modify_node(
        self,
        node: BaseAdapter,
        principal: Principal,
        authn_access_tags: AccessTags | None,
        authn_scopes: Scopes,
        access_tags: AccessTags | None,
    ) -> tuple[bool, AccessTags]:
        """Like creating a node, OPA answers with the tags the node must have.

        tiled calls this for every change to a node's metadata, so OPA is asked
        even if the tags stay the same: users on a visit have write:metadata on
        its folder, to add processed to it, but may not change the folder."""
        _check_principal(principal)
        decision = await self._get_external_decision(
            self._modify_node,
            self.build_input(
                principal, authn_access_tags, authn_scopes, path=await _path(node)
            ),
            ResultHolder[list[str]],
        )
        if decision and decision.result is not None:
            return (True, normalize_access_tags(decision.result))
        raise ValueError("Permission denied, not able to modify the node")

    async def modify_data_source(
        self,
        node: BaseAdapter,
        data_source: DataSource,
        principal: Principal,
        authn_access_tags: AccessTags | None,
        authn_scopes: Scopes,
    ) -> None:
        await self._check_files(await _path(node) or [], data_source)

    async def _check_files(self, path: Sequence[str], data_source: DataSource) -> None:
        """Raise ValueError if a data source at `path` names data its writers may
        not register.

        tiled reads registered files as itself, not as the user, so without this
        anyone on a visit could register, and then read, another visit's files.
        Raw nodes are only written by the beamline's service account, which
        registers whatever the detectors wrote.

        Plain containers have no data source, so refusing any on the folders of
        the layout keeps those from being made as an array, a table or a file.
        """
        if len(path) <= 2 or (len(path) == 3 and path[1] != "public"):
            raise ValueError(f"{'/'.join(path)} must be a plain container")
        area = path[1:2] if path[1:2] == ["public"] else path[2:3]
        if area == ["raw"]:
            return
        # tiled passes parameters on to the adapter, where these would replace
        # the locations of the assets checked below.
        if {"data_uri", "data_uris"} & set(data_source.parameters or {}):
            raise ValueError("Give the location of files as assets, not parameters")
        uris = [asset.data_uri for asset in data_source.assets]
        for uri in uris:
            parsed = urlparse(uri)
            if parsed.scheme != "file" or parsed.netloc not in ("", "localhost"):
                raise ValueError(f"{uri} is not a local file")
            file = path_from_uri(uri)
            if not file.is_absolute() or ".." in file.parts:
                raise ValueError(f"{uri} is not a full path")
        if area != ["processed"]:
            return
        beamline, visit = path[:2]
        pattern = PurePosixPath(
            self._visit_directory.format(beamline=beamline, visit=visit)
        )
        depth = len(pattern.parts)
        directories: dict[Path, list[str]] = {}
        for uri in uris:
            directory = Path(*path_from_uri(uri).parts[:depth])
            if not directory.match(str(pattern)):
                raise ValueError(f"{uri} is not in {pattern}")
            directories.setdefault(directory, []).append(uri)
        for directory, inside in directories.items():
            # The same again with symbolic links followed; reads the filesystem.
            if outside := await anyio.to_thread.run_sync(
                file_uris_outside_directories, inside, [directory]
            ):
                raise ValueError(f"{outside[0]} leads out of {directory}")

    def build_input(
        self,
        principal: Principal,
        authn_access_tags: AccessTags | None,
        authn_scopes: Scopes,
        access_tags: AccessTags | None = None,
        path: Sequence[str] | None = None,
    ) -> str:
        _input: dict[str, str | list[str]] = {"audience": self._token_audience}

        if (
            isinstance(principal, Principal)
            and principal.type is PrincipalType.user
            and principal.access_token is not None
        ):
            _input["token"] = principal.access_token.get_secret_value()
        if path is not None:
            _input["path"] = list(path)

        return json.dumps({"input": _input})

    async def allowed_scopes(
        self,
        node: BaseAdapter,
        principal: Principal,
        authn_access_tags: AccessTags | None,
        authn_scopes: Scopes,
    ) -> Scopes:
        scopes = await self._get_external_decision(
            self._node_scopes,
            self.build_input(
                principal, authn_access_tags, authn_scopes, path=await _path(node)
            ),
            ResultHolder[set[str]],
        )
        return scopes.result if scopes else NO_SCOPES  # type: ignore

    async def filters(
        self,
        node: BaseAdapter,
        principal: Principal,
        authn_access_tags: AccessTags | None,
        authn_scopes: Scopes,
        scopes: Scopes,
    ) -> Filters:
        _check_principal(principal)
        if _holds_file_contents(node):
            # Whoever can see the file can see what is in it, and the adapters
            # for files can't filter by tag.
            return ALL_ACCESS
        # Only the beamline, which is all user_sessions looks at, so that one
        # answer can be reused for the whole beamline.
        path = (await _path(node) or [])[:1]
        key = (
            principal.access_token.get_secret_value() if principal.access_token else "",
            path[0] if path else None,
        )
        now = time.monotonic()
        if (cached := self._tags_cache.get(key)) and cached[0] > now:
            tags = cached[1]
        else:
            decision = await self._get_external_decision(
                self._user_tags,
                self.build_input(principal, authn_access_tags, authn_scopes, path=path),
                ResultHolder[frozenset[str]],
            )
            if decision is None:
                # Not cached, so OPA recovering takes effect at once.
                return NO_ACCESS  # type: ignore
            tags = decision.result
            # ponytail: drops expired entries on every miss, O(cached tokens); fine
            # for hundreds of callers, use a TTL cache (e.g. cachetools) if that grows.
            self._tags_cache = {k: v for k, v in self._tags_cache.items() if v[0] > now}
            self._tags_cache[key] = (now + _tags_ttl(key[0]), tags)
        if "*" in tags:
            return ALL_ACCESS
        # A new filter per request: tiled writes the request's tag ids onto it.
        return [AccessTagsFilter(tags=sorted(tags))]
