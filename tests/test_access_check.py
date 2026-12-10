import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import httpx
import pytest

from dls_tiled.access_check import AccessRequest, check_access, parse_request


def body(**fields) -> bytes:
    request = {"uid": 1000, "gids": [1000], "path": "/dls/x.h5", "mode": "r"}
    request.update(fields)
    return json.dumps({k: v for k, v in request.items() if v is not ...}).encode()


def test_parse_request():
    assert parse_request(body(gids=[1000, 2000], mode="rw")) == AccessRequest(
        uid=1000, gids=(1000, 2000), path="/dls/x.h5", mode=os.R_OK | os.W_OK
    )


def test_parse_request_defaults_to_read():
    assert parse_request(body(mode=...)).mode == os.R_OK


@pytest.mark.parametrize(
    "fields, message",
    [
        ({"uid": 0}, "uid 0"),
        ({"gids": [1000, 0]}, "gid 0"),
        ({"uid": -1}, "out of range"),
        ({"uid": 2**32 - 1}, "out of range"),
        ({"uid": True}, "integer"),
        ({"uid": "1000"}, "integer"),
        ({"gids": []}, "non-empty"),
        ({"gids": 1000}, "non-empty"),
        ({"gids": list(range(1, 1026))}, "at most"),
        ({"path": "dls/x.h5"}, "absolute"),
        ({"path": "/dls/x\0.h5"}, "absolute"),
        ({"mode": "rwz"}, "letters"),
        ({"mode": ""}, "letters"),
        ({"extra": 1}, "unknown"),
    ],
)
def test_parse_request_rejects(fields, message):
    with pytest.raises(ValueError, match=message):
        parse_request(body(**fields))


@pytest.mark.parametrize("raw", [b"not json", b"[1]", b"\xff"])
def test_parse_request_rejects_bad_body(raw):
    with pytest.raises(ValueError):
        parse_request(raw)


# The rest start the sidecar for real, which needs root to switch users.
needs_root = pytest.mark.skipif(os.geteuid() != 0, reason="needs root")

OWNER, GROUP_MEMBER, OTHER = 51001, 51002, 51003
DATA_GROUP = 52000


@pytest.fixture
def base_dir():
    # Not tmp_path: pytest's base directory is 0700, so the test users couldn't
    # reach anything under it.
    path = Path(tempfile.mkdtemp())
    path.chmod(0o755)
    yield path
    shutil.rmtree(path)


@pytest.fixture
def sidecar(base_dir: Path):
    root = base_dir / "dls"
    root.mkdir(mode=0o755)
    socket_path = str(base_dir / "access.sock")
    proc = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "dls_tiled.access_check",
            "--socket",
            socket_path,
            "--allowed-root",
            str(root),
        ]
    )
    try:
        for _ in range(100):
            if os.path.exists(socket_path):
                break
            time.sleep(0.05)
        else:
            raise TimeoutError("sidecar did not start")
        yield socket_path, root
    finally:
        proc.terminate()
        proc.wait(timeout=5)


@needs_root
def test_owner_group_and_other(sidecar):
    socket_path, root = sidecar
    f = root / "data.h5"
    f.touch()
    os.chown(f, OWNER, DATA_GROUP)
    f.chmod(0o640)

    assert check_access(socket_path, OWNER, [OWNER], str(f), "rw")
    assert check_access(socket_path, GROUP_MEMBER, [GROUP_MEMBER, DATA_GROUP], str(f))
    assert not check_access(
        socket_path, GROUP_MEMBER, [GROUP_MEMBER, DATA_GROUP], str(f), "w"
    )
    assert not check_access(socket_path, OTHER, [OTHER], str(f))


@needs_root
def test_parent_directory_must_be_searchable(sidecar):
    socket_path, root = sidecar
    visit = root / "visit"
    visit.mkdir(mode=0o750)
    os.chown(visit, OWNER, DATA_GROUP)
    f = visit / "data.h5"
    f.touch()
    f.chmod(0o644)  # readable by anyone who can reach it

    assert check_access(socket_path, GROUP_MEMBER, [GROUP_MEMBER, DATA_GROUP], str(f))
    assert not check_access(socket_path, OTHER, [OTHER], str(f))


@needs_root
def test_missing_file_and_outside_root(sidecar, base_dir: Path):
    socket_path, root = sidecar
    assert not check_access(socket_path, OWNER, [OWNER], str(root / "missing.h5"))

    outside = base_dir / "outside.h5"
    outside.touch()
    outside.chmod(0o644)
    assert not check_access(socket_path, OWNER, [OWNER], str(outside))

    # A symlink inside the root can't lead outside it
    link = root / "link.h5"
    link.symlink_to(outside)
    assert not check_access(socket_path, OWNER, [OWNER], str(link))


@needs_root
def test_bad_requests_get_400(sidecar):
    socket_path, _ = sidecar
    with pytest.raises(httpx.HTTPStatusError) as e:
        check_access(socket_path, 0, [0], "/etc/shadow")
    assert e.value.response.status_code == 400


@needs_root
def test_sidecar_keeps_answering(sidecar):
    # Each answer comes from a child that dropped privileges; the parent must not
    socket_path, root = sidecar
    f = root / "data.h5"
    f.touch()
    os.chown(f, OWNER, OWNER)
    f.chmod(0o600)
    for _ in range(3):
        assert check_access(socket_path, OWNER, [OWNER], str(f))
        assert not check_access(socket_path, OTHER, [OTHER], str(f))
    transport = httpx.HTTPTransport(uds=socket_path)
    with httpx.Client(transport=transport) as client:
        assert client.get("http://x/healthz").json() == {"status": "ok"}
