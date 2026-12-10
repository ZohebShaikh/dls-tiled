"""Sidecar that answers "can this POSIX user read this path?" for tiled.

tiled runs unprivileged and cannot switch to another user to ask the kernel
directly. This sidecar runs next to it in the same pod, with only the
``SETUID`` and ``SETGID`` capabilities, and listens on a Unix socket in a
volume that only the two containers mount.

Each connection is handled in a forked child, which drops to the user being
asked about (supplementary groups, then gid, then uid) and calls ``access(2)``.
The kernel therefore makes the decision, including search permission on every
parent directory and any POSIX or NFSv4/GPFS ACLs, exactly as it would for a
real process of that user. Once the uid is changed the child has no
capabilities left, and it exits after one answer.

Run with::

    python -m dls_tiled.access_check --socket /run/access-check/access.sock \\
        --allowed-root /dls

and ask it with :func:`check_access`, or with any HTTP client over the socket::

    POST /access
    {"uid": 37144, "gids": [37144, 500], "path": "/dls/p51/data/x.h5", "mode": "r"}

    200 {"allowed": true}

The answer is only true at the moment of asking: permissions can change before
the file is read.
"""

from __future__ import annotations

import json
import logging
import os
import socketserver
import stat
from argparse import ArgumentParser
from collections.abc import Sequence
from dataclasses import dataclass
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler
from typing import cast

__all__ = ["AccessRequest", "check_access", "main", "parse_request"]

logger = logging.getLogger(__name__)

# Largest valid id; (uid_t)-1 means "unchanged" to the set*id calls.
MAX_ID = 2**32 - 2
MAX_GROUPS = 1024
MAX_BODY = 64 * 1024
MODES = {"r": os.R_OK, "w": os.W_OK, "x": os.X_OK}
# A client gets this long to send its request before the child gives up.
REQUEST_TIMEOUT = 5  # seconds


@dataclass(frozen=True)
class AccessRequest:
    """One question: may ``uid`` with groups ``gids`` access ``path``?"""

    uid: int
    gids: tuple[int, ...]
    path: str
    mode: int


def _check_id(value: object, name: str) -> int:
    # bool is an int subclass; reject it so true/false can't become 1/0.
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(f"{name} must be an integer")
    if value == 0:
        raise ValueError(f"{name} 0 (root) is not allowed")
    if not 0 < value <= MAX_ID:
        raise ValueError(f"{name} {value} is out of range")
    return value


def parse_request(body: bytes) -> AccessRequest:
    """Validate a JSON request body, raising ValueError if it is not acceptable.

    The first gid is used as the primary group. uid 0 and gid 0 are refused, so
    the sidecar can never be used to ask as root.
    """
    try:
        data = json.loads(body)
    except (UnicodeDecodeError, json.JSONDecodeError) as e:
        raise ValueError(f"body is not valid JSON: {e}") from e
    if not isinstance(data, dict):
        raise ValueError("body must be a JSON object")
    unknown = set(data) - {"uid", "gids", "path", "mode"}
    if unknown:
        raise ValueError(f"unknown fields: {sorted(unknown)}")

    uid = _check_id(data.get("uid"), "uid")

    gids = data.get("gids")
    if not isinstance(gids, list) or not gids:
        raise ValueError("gids must be a non-empty list, primary group first")
    if len(gids) > MAX_GROUPS:
        raise ValueError(f"at most {MAX_GROUPS} gids are allowed")
    checked_gids = tuple(_check_id(g, "gid") for g in gids)

    path = data.get("path")
    if not isinstance(path, str) or not os.path.isabs(path) or "\0" in path:
        raise ValueError("path must be an absolute path")

    mode_name = data.get("mode", "r")
    if (
        not isinstance(mode_name, str)
        or not mode_name
        or set(mode_name) - set(MODES)
    ):
        raise ValueError("mode must be made of the letters r, w and x")
    mode = 0
    for letter in mode_name:
        mode |= MODES[letter]

    return AccessRequest(uid=uid, gids=checked_gids, path=path, mode=mode)


def _under(path: str, roots: Sequence[str]) -> bool:
    return any(
        path == root or path.startswith(root.rstrip("/") + "/") for root in roots
    )


def become_user_and_check(request: AccessRequest, allowed_roots: Sequence[str]) -> bool:
    """Drop to the requested user, then ask the kernel. Irreversible.

    Only call this in a process that exits straight afterwards.
    """
    # Order matters: groups and gid need CAP_SETGID, which setting a non-zero
    # uid takes away.
    os.setgroups(list(request.gids))
    os.setresgid(request.gids[0], request.gids[0], request.gids[0])
    os.setresuid(request.uid, request.uid, request.uid)
    if os.getuid() != request.uid or os.geteuid() != request.uid:
        raise RuntimeError("failed to switch user")

    # Resolve symlinks as the user, so a link can't lead outside the allowed
    # roots and the sidecar never follows one with its own privileges.
    resolved = os.path.realpath(request.path)
    if allowed_roots and not _under(resolved, allowed_roots):
        return False
    return os.access(resolved, request.mode)


class _Handler(BaseHTTPRequestHandler):
    def setup(self) -> None:
        super().setup()
        self.request.settimeout(REQUEST_TIMEOUT)

    def address_string(self) -> str:
        return "unix-socket"  # client_address is empty for a Unix socket

    def log_message(self, format: str, *args: object) -> None:
        logger.debug(format, *args)

    def _reply(self, status: HTTPStatus, payload: dict[str, object]) -> None:
        body = json.dumps(payload).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self) -> None:
        if self.path == "/healthz":
            self._reply(HTTPStatus.OK, {"status": "ok"})
        else:
            self._reply(HTTPStatus.NOT_FOUND, {"error": "not found"})

    def do_POST(self) -> None:
        if self.path != "/access":
            self._reply(HTTPStatus.NOT_FOUND, {"error": "not found"})
            return
        server = cast(_Server, self.server)
        if os.getpid() == server.parent_pid:
            # Never switch user in the long-lived parent.
            self._reply(HTTPStatus.INTERNAL_SERVER_ERROR, {"error": "not forked"})
            return
        try:
            length = int(self.headers.get("Content-Length", ""))
        except ValueError:
            self._reply(HTTPStatus.LENGTH_REQUIRED, {"error": "Content-Length needed"})
            return
        if not 0 <= length <= MAX_BODY:
            self._reply(
                HTTPStatus.REQUEST_ENTITY_TOO_LARGE, {"error": "body too large"}
            )
            return
        try:
            request = parse_request(self.rfile.read(length))
        except ValueError as e:
            self._reply(HTTPStatus.BAD_REQUEST, {"error": str(e)})
            return
        try:
            allowed = become_user_and_check(request, server.allowed_roots)
        except PermissionError:
            logger.exception("Could not switch user")
            self._reply(
                HTTPStatus.INTERNAL_SERVER_ERROR,
                {"error": "sidecar needs the SETUID and SETGID capabilities"},
            )
            return
        logger.info(
            "uid=%d gids=%s mode=%o path=%s allowed=%s",
            request.uid,
            list(request.gids),
            request.mode,
            request.path,
            allowed,
        )
        self._reply(HTTPStatus.OK, {"allowed": allowed})


class _Server(socketserver.ForkingMixIn, socketserver.UnixStreamServer):
    # Each connection is handled in its own child, which switches user and exits.
    # Responses are HTTP/1.0, so the connection closes after one answer.
    def __init__(self, socket_path: str, allowed_roots: Sequence[str]) -> None:
        self.parent_pid = os.getpid()
        self.allowed_roots = tuple(allowed_roots)
        super().__init__(socket_path, _Handler)


def serve(
    socket_path: str, allowed_roots: Sequence[str], socket_mode: int = 0o666
) -> None:
    """Listen on ``socket_path`` until interrupted."""
    try:
        if stat.S_ISSOCK(os.lstat(socket_path).st_mode):
            os.unlink(socket_path)  # left over from a previous run
    except FileNotFoundError:
        pass
    with _Server(socket_path, allowed_roots) as server:
        os.chmod(socket_path, socket_mode)
        logger.info("Listening on %s, allowed roots %s", socket_path, allowed_roots)
        try:
            server.serve_forever()
        finally:
            os.unlink(socket_path)


def check_access(
    socket_path: str, uid: int, gids: Sequence[int], path: str, mode: str = "r"
) -> bool:
    """Ask the sidecar listening on ``socket_path``. For use from tiled.

    ``gids`` lists the user's groups with the primary group first. Raises
    ``httpx.HTTPStatusError`` if the sidecar rejects the request.
    """
    import httpx  # a tiled dependency; imported here so the sidecar doesn't need it

    transport = httpx.HTTPTransport(uds=socket_path)
    with httpx.Client(transport=transport, base_url="http://access-check") as client:
        response = client.post(
            "/access",
            json={"uid": uid, "gids": list(gids), "path": path, "mode": mode},
        )
        response.raise_for_status()
        return bool(response.json()["allowed"])


def main(args: Sequence[str] | None = None) -> None:
    parser = ArgumentParser(
        description="Tell tiled whether a POSIX user can access a path"
    )
    parser.add_argument("--socket", required=True, help="Unix socket to listen on")
    parser.add_argument(
        "--allowed-root",
        action="append",
        default=[],
        help="only answer for paths under this directory (repeatable); "
        "anything else is reported as not allowed",
    )
    parser.add_argument(
        "--socket-mode",
        type=lambda s: int(s, 8),
        default=0o666,
        help="octal permissions of the socket (default 666: the socket's "
        "directory, a volume shared only with tiled, is what restricts access)",
    )
    parser.add_argument("--log-level", default="INFO")
    parsed = parser.parse_args(args)
    logging.basicConfig(
        level=parsed.log_level, format="%(asctime)s %(levelname)s %(name)s %(message)s"
    )
    roots = [os.path.normpath(r) for r in parsed.allowed_root]
    for root in roots:
        if not os.path.isabs(root):
            parser.error(f"--allowed-root {root} must be absolute")
    serve(parsed.socket, roots, parsed.socket_mode)


if __name__ == "__main__":
    main()
