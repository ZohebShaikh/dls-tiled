import asyncio
import inspect
import json
from types import SimpleNamespace

import numpy
import pytest
from fastapi import HTTPException
from scanspec.specs import Ellipse, Line, Spiral
from tiled.access_control.access_policies import NO_ACCESS, DummyAccessPolicy
from tiled.adapters.utils import DataNotReadyError
from tiled.catalog import in_memory
from tiled.client import Context, from_context
from tiled.server.app import build_app

from dls_tiled import visr
from dls_tiled.visr import (
    compute_binned_image,
    get_data,
    get_setpoints,
    visr_router,
)


@pytest.fixture
def client(tmp_path):
    catalog = in_memory(writable_storage=str(tmp_path))
    app = build_app(catalog, include_routers=[visr_router])
    with Context.from_app(app) as context:
        yield from_context(context)


def write_step_scan(client, uid="scan"):
    """A 2x2 grid of step-scan points, two points per grid cell."""
    primary = client.create_container(uid).create_container("primary")
    x = numpy.array([0.0, 0.1, 1.0, 1.1, 0.0, 0.1, 1.0, 1.1])
    y = numpy.array([0.0, 0.1, 0.0, 0.1, 1.0, 1.1, 1.0, 1.1])
    primary.write_array(x, key="X")
    primary.write_array(y, key="Y")
    for channel, scale in (("RedTotal", 1), ("GreenTotal", 10), ("BlueTotal", 100)):
        primary.write_array(numpy.arange(8.0) * scale, key=channel)


def test_binned_step_scan(client):
    write_step_scan(client)

    response = client.context.http_client.get(
        "/api/v1/binned/scan", params={"width": 2, "height": 2}
    )

    assert response.status_code == 200, response.text
    body = response.json()
    # mean of the two points in each cell; one row per y bin, one column per x bin
    assert body["RedTotal"] == [[0.5, 2.5], [4.5, 6.5]]
    assert body["GreenTotal"] == [[5.0, 25.0], [45.0, 65.0]]
    assert body["x_limits"] == [0.0, 0.55, 1.1]
    assert body["y_limits"] == [0.0, 0.55, 1.1]
    assert body["n_points"] == 8


def test_binned_rows_are_y_and_columns_are_x(client):
    # x only takes two values and y four, so the image must be 4 rows by 2 columns
    primary = client.create_container("raster").create_container("primary")
    x = numpy.array([0.0, 1.0] * 4)
    y = numpy.repeat([0.0, 1.0, 2.0, 3.0], 2)
    primary.write_array(x, key="X")
    primary.write_array(y, key="Y")
    for channel in ("RedTotal", "GreenTotal", "BlueTotal"):
        primary.write_array(numpy.arange(8.0), key=channel)

    response = client.context.http_client.get(
        "/api/v1/binned/raster", params={"width": 2, "height": 4}
    )

    body = response.json()
    assert body["RedTotal"] == [[0.0, 1.0], [2.0, 3.0], [4.0, 5.0], [6.0, 7.0]]
    assert len(body["x_limits"]) == 3 and len(body["y_limits"]) == 5


def test_binned_reports_empty_bins_as_null_and_keeps_a_measured_zero(client):
    primary = client.create_container("sparse").create_container("primary")
    primary.write_array(numpy.array([0.0, 1.0]), key="X")
    primary.write_array(numpy.array([0.0, 1.0]), key="Y")
    for channel, values in (
        ("RedTotal", [0.0, 5.0]),
        ("GreenTotal", [1.0, 2.0]),
        ("BlueTotal", [3.0, 4.0]),
    ):
        primary.write_array(numpy.array(values), key=channel)

    response = client.context.http_client.get(
        "/api/v1/binned/sparse", params={"width": 2, "height": 2}
    )

    # a measured 0.0 stays 0.0; the two cells no point landed in are null
    assert response.json()["RedTotal"] == [[0.0, None], [None, 5.0]]


def test_binned_missing_run_is_404(client):
    response = client.context.http_client.get("/api/v1/binned/nonexistent")

    assert response.status_code == 404


def test_binned_finds_run_in_a_visit(client):
    raw = client
    for key in ("i22", "cm12345-1", "raw"):
        raw = raw.create_container(key)
    write_step_scan(raw)

    response = client.context.http_client.get(
        "/api/v1/binned/i22/cm12345-1/raw/scan", params={"width": 2, "height": 2}
    )

    assert response.status_code == 200, response.text
    assert response.json()["n_points"] == 8


class HiddenPolicy(DummyAccessPolicy):
    """Hides every node from everyone."""

    async def filters(self, *args, **kwargs):  # type: ignore
        return NO_ACCESS


@pytest.mark.parametrize("endpoint", ["binned", "render"])
def test_run_hidden_by_the_access_policy_is_404(client, endpoint):
    write_step_scan(client)
    http = client.context.http_client
    # Someone who may see the run has had the result computed and shared.
    assert http.get(f"/api/v1/{endpoint}/scan").status_code == 200

    http.app.state.access_policy = HiddenPolicy()

    assert http.get(f"/api/v1/{endpoint}/scan").status_code == 404


def test_compute_binned_image_empty_bins_are_zero():
    result = compute_binned_image(
        numpy.array([2.0]),
        numpy.array([0.0]),
        numpy.array([0.0]),
        bins=2,
        range=((0, 1), (0, 1)),
    )

    assert result["img"].tolist() == [[2.0, 0.0], [0.0, 0.0]]
    assert result["counts"].tolist() == [[1.0, 0.0], [0.0, 0.0]]


def test_image_rows_are_y_transposes_and_marks_empty_bins():
    img = numpy.array([[1.0, 2.0, 0.0], [3.0, 0.0, 0.0]])  # [x_bin, y_bin]
    counts = numpy.array([[1, 1, 0], [1, 0, 0]])

    assert visr.image_rows_are_y(img, counts) == [
        [1.0, 3.0],
        [2.0, None],
        [None, None],
    ]


def strict_json(response):
    """The response body parsed as JSON proper: NaN and Infinity are refused."""

    def refuse(constant):
        raise ValueError(f"{constant} is not valid JSON")

    return json.loads(response.content, parse_constant=refuse)


def test_binned_reports_a_bin_whose_mean_is_not_a_number_as_null(client):
    spec = Line("Y", 0, 2, 3) * Line("X", 0, 2, 3)
    primary = client.create_container(
        "nan", metadata={"start": {"spec": spec.serialize()}}
    ).create_container("primary")
    primary.write_array(numpy.array([0.0, 1.0, 2.0] * 3), key="X")
    primary.write_array(numpy.repeat([0.0, 1.0, 2.0], 3), key="Y")
    values = numpy.arange(9.0)
    values[4] = numpy.nan  # e.g. a detector frame that failed
    values[5] = numpy.inf
    for channel in ("RedTotal", "GreenTotal", "BlueTotal"):
        primary.write_array(values, key=channel)

    body = strict_json(client.context.http_client.get("/api/v1/binned/nan"))

    assert body["RedTotal"] == [[0.0, 1.0, 2.0], [3.0, None, None], [6.0, 7.0, 8.0]]


def _setpoints(spec, **start):
    """Run get_setpoints against a fake root whose run has this start document."""
    metadata = {"start": {"spec": spec.serialize(), **start}}
    adapter = SimpleNamespace(metadata=lambda: metadata)

    async def lookup_adapter(path):
        return adapter

    return asyncio.run(
        get_setpoints(SimpleNamespace(lookup_adapter=lookup_adapter), "uid")
    )


def test_setpoints_follow_axis_names_not_dimension_order():
    # Raster scan: y is the outer dimension, x the inner one.
    spec = Line("sample_stage-y", 0, 1, 2) * Line("sample_stage-x", 0, 10, 3)

    x, y, z = _setpoints(spec)

    assert x.tolist() == [0, 5, 10, 0, 5, 10]
    assert y.tolist() == [0, 0, 0, 1, 1, 1]
    assert numpy.isnan(z).all()


def test_setpoints_of_runs_with_repr_axes_use_the_motors_list():
    spec = Line("<Motor object at 0x1>", 0, 1, 2) * Line(
        "<Motor object at 0x2>", 0, 10, 3
    )

    x, y, _ = _setpoints(spec, motors=["sample_stage-y", "sample_stage-x"])

    assert x.tolist() == [0, 5, 10, 0, 5, 10]
    assert y.tolist() == [0, 0, 0, 1, 1, 1]


def test_setpoints_keep_dimension_order_when_axes_are_not_x_y_z():
    spec = Line("theta", 0, 1, 2) * Line("energy", 0, 10, 3)

    x, y, _ = _setpoints(spec)

    assert x.tolist() == [0, 0, 0, 1, 1, 1]
    assert y.tolist() == [0, 5, 10, 0, 5, 10]


class _LaggingAdapter:
    """A leaf whose file is behind the catalog for the first `lag` reads."""

    def __init__(self, lag):
        self.lag = lag
        self.reads = 0

    def read(self):
        self.reads += 1
        if self.reads <= self.lag:
            raise DataNotReadyError("advertises (25,), only (24,) available")
        return numpy.arange(25.0)


def _root_with(adapter):
    async def lookup_adapter(segments):
        return adapter

    return SimpleNamespace(lookup_adapter=lookup_adapter)


@pytest.fixture
def fast_retries(monkeypatch):
    monkeypatch.setattr(visr, "NOT_READY_RETRY_DELAY", 0.0)


def test_get_data_retries_a_file_that_is_behind_the_catalog(fast_retries):
    adapter = _LaggingAdapter(lag=2)

    data = asyncio.run(get_data(_root_with(adapter), ["uid", "primary", "RedTotal"]))

    assert isinstance(data, numpy.ndarray)
    assert data.shape == (25,)
    assert adapter.reads == 3


@pytest.mark.parametrize(("value", "count"), [("2", 2), ("0", 0), ("-1", 0)])
def test_retry_counts_from_the_environment_are_never_negative(
    monkeypatch, value, count
):
    monkeypatch.setenv("DLS_TILED_VISR_TEST_COUNT", value)

    assert visr._env_count("DLS_TILED_VISR_TEST_COUNT", 3) == count


def test_retry_counts_default_when_not_set():
    assert visr._env_count("DLS_TILED_VISR_NOT_SET_ANYWHERE", 3) == 3


def test_get_data_answers_503_with_retry_after_when_the_file_stays_behind(fast_retries):
    adapter = _LaggingAdapter(lag=100)

    with pytest.raises(HTTPException) as excinfo:
        asyncio.run(get_data(_root_with(adapter), ["uid", "primary", "RedTotal"]))

    assert excinfo.value.status_code == 503
    assert excinfo.value.headers == {"Retry-After": "1"}
    assert adapter.reads == visr.NOT_READY_RETRIES + 1


def test_binned_keeps_a_503_instead_of_turning_it_into_422(client, monkeypatch):
    write_step_scan(client)

    async def not_ready(root, segments):
        raise HTTPException(
            status_code=503, detail="not ready", headers={"Retry-After": "1"}
        )

    monkeypatch.setattr(visr, "get_data", not_ready)

    response = client.context.http_client.get("/api/v1/binned/scan")

    assert response.status_code == 503
    assert response.headers["retry-after"] == "1"


# --- the scan's own grid ------------------------------------------------------------


def _grid_or_none(spec, motors=None):
    return visr._grid_from_spec(json.dumps(spec.serialize()), json.dumps(motors))


def _grid(spec, motors=None):
    grid = _grid_or_none(spec, motors)
    assert grid is not None
    return grid


def test_grid_edges_sit_halfway_between_setpoints():
    spec = Line("sample_stage-y", 0, 2, 3) * ~Line("sample_stage-x", 0, 10, 3)

    x_edges, y_edges, n_total, *_ = _grid(spec)

    assert x_edges.tolist() == [-2.5, 2.5, 7.5, 12.5]
    assert y_edges.tolist() == [-0.5, 0.5, 1.5, 2.5]
    assert n_total == 9


def test_grid_of_runs_with_repr_axes_uses_the_motors_list():
    spec = Line("<Motor object at 0x1>", 0, 2, 3) * Line(
        "<Motor object at 0x2>", 0, 10, 3
    )

    x_edges, y_edges, *_ = _grid(spec, ["sample_stage-y", "sample_stage-x"])

    assert len(x_edges) == 4 and len(y_edges) == 4


def test_grid_is_none_when_the_axes_are_not_x_and_y():
    assert _grid_or_none(Line("theta", 0, 1, 2) * Line("energy", 0, 10, 3)) is None


def test_grid_is_none_when_the_points_do_not_lie_on_a_grid():
    assert (
        _grid_or_none(
            Spiral(
                x_axis="x", x_centre=0, x_diameter=5, x_step=1, y_axis="y", y_centre=0
            )
        )
        is None
    )


def test_grid_is_none_when_it_has_more_cells_than_the_cap(monkeypatch):
    spec = Line("y", 0, 2, 4) * Line("x", 0, 2, 4)
    visr._grid_from_spec.cache_clear()
    assert _grid_or_none(spec) is not None

    monkeypatch.setattr(visr, "MAX_GRID_CELLS", 10)
    visr._grid_from_spec.cache_clear()

    assert _grid_or_none(spec) is None
    visr._grid_from_spec.cache_clear()


def test_grid_of_a_two_by_two_scan():
    x_edges, y_edges, n_total, *_ = _grid(Line("y", 0, 2, 2) * ~Line("x", 0, 2, 2))

    assert x_edges.tolist() == [-1.0, 1.0, 3.0]
    assert y_edges.tolist() == [-1.0, 1.0, 3.0]
    assert n_total == 4


def test_grid_of_a_line_takes_its_cell_height_from_the_scan_step():
    # one setpoint in y: no step of its own, so its cell is as tall as x's step
    x_edges, y_edges, *_ = _grid(Line("y", 5, 5, 1) * Line("x", 0, 2, 3))

    assert x_edges.tolist() == [-0.5, 0.5, 1.5, 2.5]
    assert y_edges.tolist() == [4.5, 5.5]


def test_grid_of_a_single_point():
    x_edges, y_edges, n_total, *_ = _grid(Line("y", 1, 1, 1) * Line("x", 2, 2, 1))

    assert x_edges.tolist() == [1.5, 2.5]
    assert y_edges.tolist() == [0.5, 1.5]
    assert n_total == 1


def test_grid_is_none_for_a_spec_with_no_points():
    # an ellipse narrower than its step holds no setpoints at all
    spec = Ellipse(
        x_axis="x",
        x_centre=0.3,
        x_diameter=0.01,
        x_step=1,
        y_axis="y",
        y_centre=0.3,
        y_diameter=0.01,
        y_step=1,
    )

    assert _grid_or_none(spec) is None


def write_grid_scan(client, uid, n_points):
    """The first `n_points` of a 3 (x) by 3 (y) raster; its spec is in the start doc."""
    spec = Line("Y", 0, 2, 3) * Line("X", 0, 2, 3)
    metadata = {"start": {"spec": spec.serialize(), "motors": ["Y", "X"]}}
    primary = client.create_container(uid, metadata=metadata).create_container(
        "primary"
    )
    x = numpy.array([0.0, 1.0, 2.0] * 3)[:n_points]
    y = numpy.repeat([0.0, 1.0, 2.0], 3)[:n_points]
    primary.write_array(x, key="X")
    primary.write_array(y, key="Y")
    for channel in ("RedTotal", "GreenTotal", "BlueTotal"):
        primary.write_array(numpy.arange(9.0)[:n_points], key=channel)


def test_binned_uses_the_scans_grid_without_being_asked(client):
    write_grid_scan(client, "grid", 9)

    body = client.context.http_client.get("/api/v1/binned/grid").json()

    assert body["RedTotal"] == [[0.0, 1.0, 2.0], [3.0, 4.0, 5.0], [6.0, 7.0, 8.0]]
    assert body["x_limits"] == [-0.5, 0.5, 1.5, 2.5]
    assert body["y_limits"] == [-0.5, 0.5, 1.5, 2.5]
    assert (body["n_points"], body["n_total"]) == (9, 9)


def test_binned_grid_is_the_same_shape_from_the_first_points_of_a_scan(client):
    write_grid_scan(client, "partial", 7)  # the last row is only partly measured

    body = client.context.http_client.get("/api/v1/binned/partial").json()

    assert body["RedTotal"] == [[0.0, 1.0, 2.0], [3.0, 4.0, 5.0], [6.0, None, None]]
    assert body["y_limits"] == [-0.5, 0.5, 1.5, 2.5]
    assert (body["n_points"], body["n_total"]) == (7, 9)


def test_binned_explicit_width_and_height_override_the_grid(client):
    write_grid_scan(client, "chosen", 9)

    body = client.context.http_client.get(
        "/api/v1/binned/chosen", params={"width": 1, "height": 1}
    ).json()

    assert body["RedTotal"] == [[4.0]]


def test_binned_without_a_spec_still_reports_no_total(client):
    write_step_scan(client)

    body = client.context.http_client.get("/api/v1/binned/scan").json()

    assert body["n_total"] is None


def write_small_scan(client, uid, spec, x, y, x_shift=0.0, y_shift=0.0):
    """A run with this spec and these recorded positions, values 0, 1, 2..."""
    write_points(
        client,
        uid,
        numpy.asarray(x, dtype=float) + x_shift,
        numpy.asarray(y, dtype=float) + y_shift,
        metadata={"start": {"spec": spec.serialize()}},
    )


def test_binned_shows_a_two_by_two_scan_on_its_grid(client):
    write_small_scan(
        client,
        "two",
        Line("y", 0, 2, 2) * ~Line("x", 0, 2, 2),
        [0, 2, 2, 0],
        [0, 0, 2, 2],
    )

    body = client.context.http_client.get("/api/v1/binned/two").json()

    # snaked: the second row runs back, so its first point is on the right
    assert body["RedTotal"] == [[0.0, 1.0], [3.0, 2.0]]
    assert body["x_limits"] == [-1.0, 1.0, 3.0]


def test_binned_shows_a_single_point_as_one_cell(client):
    write_small_scan(client, "one", Line("y", 1, 1, 1) * Line("x", 2, 2, 1), [2], [1])

    body = client.context.http_client.get("/api/v1/binned/one").json()

    assert body["RedTotal"] == [[0.0]]
    assert (body["x_limits"], body["y_limits"]) == ([1.5, 2.5], [0.5, 1.5])


def test_binned_shows_a_line_scan_as_one_row(client):
    write_small_scan(
        client, "line", Line("y", 5, 5, 1) * Line("x", 0, 2, 3), [0, 1, 2], [5, 5, 5]
    )

    body = client.context.http_client.get("/api/v1/binned/line").json()

    assert body["RedTotal"] == [[0.0, 1.0, 2.0]]
    assert body["y_limits"] == [4.5, 5.5]


def test_binned_keeps_the_default_binning_for_an_offset_line_scan(client):
    # a single row never wraps, so an offset can't be told from a frame gained
    # or lost at the start: no offset is taken, and the default binning stays
    write_small_scan(
        client,
        "flyline",
        Line("y", 5, 5, 1) * Line("x", 0, 2, 3),
        [0, 1, 2],
        [5, 5, 5],
        x_shift=1.0,
        y_shift=10.4,
    )

    body = client.context.http_client.get("/api/v1/binned/flyline").json()

    assert body["position_offset"] is None
    assert len(body["RedTotal"]) == 10


def test_binned_leaves_out_points_without_a_position(client):
    # no spec, so the default binning, whose range a NaN used to break
    write_points(client, "gap", [0.0, 1.0, numpy.nan, 1.0], [0.0, 0.0, 1.0, 1.0])

    body = client.context.http_client.get(
        "/api/v1/binned/gap", params={"width": 2, "height": 2}
    ).json()

    assert body["RedTotal"] == [[0.0, 1.0], [None, 3.0]]
    assert body["n_points"] == 3


def test_binned_answers_422_for_a_run_with_no_y_positions(client):
    # an x-only run: y is filled with NaN, which used to fail with a 500
    write_points(client, "xonly", [0.0, 1.1, 2.2], [numpy.nan] * 3)

    response = client.context.http_client.get("/api/v1/binned/xonly")

    assert response.status_code == 422
    assert "no recorded y positions" in response.json()["detail"]


# --- sharing work between polls ------------------------------------------------------


@pytest.fixture(autouse=True)
def isolated_binned_cache(monkeypatch):
    """Start every test with an empty cache, switched off unless the test opts in."""
    visr._recent.clear()
    visr._inflight.clear()
    monkeypatch.setattr(visr, "BINNED_CACHE_SECONDS", 0.0)


class _Counting:
    """An async compute() that records how often it ran."""

    def __init__(self, result=(b"{}", '"e"'), delay=0.05, error=None):
        self.calls = 0
        self.result, self.delay, self.error = result, delay, error

    async def __call__(self):
        self.calls += 1
        await asyncio.sleep(self.delay)
        if self.error:
            raise self.error
        return self.result


def test_concurrent_identical_requests_share_one_computation(monkeypatch):
    monkeypatch.setattr(visr, "BINNED_CACHE_SECONDS", 0.5)
    compute = _Counting()

    async def scenario():
        return await asyncio.gather(
            *(visr._shared(("uid", ()), compute) for _ in range(8))
        )

    results = asyncio.run(scenario())

    assert compute.calls == 1
    assert results == [compute.result] * 8


def test_a_result_is_reused_for_a_moment_and_then_recomputed(monkeypatch):
    monkeypatch.setattr(visr, "BINNED_CACHE_SECONDS", 0.1)
    compute = _Counting(delay=0)

    async def scenario():
        await visr._shared(("uid", ()), compute)
        await visr._shared(("uid", ()), compute)
        assert compute.calls == 1
        await asyncio.sleep(0.12)
        await visr._shared(("uid", ()), compute)

    asyncio.run(scenario())

    assert compute.calls == 2


def test_different_requests_do_not_share(monkeypatch):
    monkeypatch.setattr(visr, "BINNED_CACHE_SECONDS", 0.5)
    compute = _Counting(delay=0)

    async def scenario():
        await visr._shared(("a", ()), compute)
        await visr._shared(("b", ()), compute)
        await visr._shared(("a", (("width", "3"),)), compute)

    asyncio.run(scenario())

    assert compute.calls == 3


def test_errors_reach_everyone_waiting_but_are_not_kept(monkeypatch):
    monkeypatch.setattr(visr, "BINNED_CACHE_SECONDS", 0.5)
    failing = _Counting(error=HTTPException(status_code=503, detail="not ready"))
    working = _Counting(delay=0)

    async def scenario():
        outcomes = await asyncio.gather(
            *(visr._shared(("uid", ()), failing) for _ in range(3)),
            return_exceptions=True,
        )
        assert all(
            isinstance(o, HTTPException) and o.status_code == 503 for o in outcomes
        )
        return await visr._shared(("uid", ()), working)  # the error wasn't cached

    assert asyncio.run(scenario()) == working.result
    assert failing.calls == 1 and working.calls == 1


def test_a_caller_going_away_does_not_cancel_the_call_for_the_others(monkeypatch):
    monkeypatch.setattr(visr, "BINNED_CACHE_SECONDS", 0.5)
    compute = _Counting(delay=0.05)

    async def scenario():
        first = asyncio.ensure_future(visr._shared(("uid", ()), compute))
        await asyncio.sleep(0)  # the first caller has started the call
        others = [
            asyncio.ensure_future(visr._shared(("uid", ()), compute)) for _ in range(3)
        ]
        await asyncio.sleep(0.01)
        first.cancel()  # e.g. its client disconnected
        results = await asyncio.gather(*others)
        assert first.cancelled()
        return results

    assert asyncio.run(scenario()) == [compute.result] * 3
    assert compute.calls == 1


def test_a_cache_time_of_zero_turns_sharing_off():
    compute = _Counting(delay=0)

    async def scenario():
        await visr._shared(("uid", ()), compute)
        await visr._shared(("uid", ()), compute)

    asyncio.run(scenario())

    assert compute.calls == 2


def grow_grid_scan(client, uid, n_from, n_to):
    """Append points n_from..n_to of write_grid_scan's raster to a run, as a
    scan in progress does"""
    primary = client[uid]["primary"]
    x = numpy.array([0.0, 1.0, 2.0] * 3)[n_from:n_to]
    y = numpy.repeat([0.0, 1.0, 2.0], 3)[n_from:n_to]
    primary["X"].patch(x, offset=n_from, extend=True)
    primary["Y"].patch(y, offset=n_from, extend=True)
    for channel in ("RedTotal", "GreenTotal", "BlueTotal"):
        primary[channel].patch(
            numpy.arange(9.0)[n_from:n_to], offset=n_from, extend=True
        )


@pytest.mark.parametrize("route", ["binned", "render"])
def test_a_shared_result_is_not_reused_once_the_run_has_grown(
    client, monkeypatch, route
):
    monkeypatch.setattr(visr, "BINNED_CACHE_SECONDS", 60.0)
    write_grid_scan(client, "growing", 7)
    http = client.context.http_client

    before = http.get(f"/api/v1/{route}/growing").json()
    grow_grid_scan(client, "growing", 7, 9)
    after = http.get(f"/api/v1/{route}/growing").json()

    assert (before["n_points"], after["n_points"]) == (7, 9)


def test_a_shared_result_is_not_reused_once_the_run_has_stopped(client, monkeypatch):
    monkeypatch.setattr(visr, "BINNED_CACHE_SECONDS", 60.0)
    write_grid_scan(client, "ending", 9)
    http = client.context.http_client
    compute = []
    real = visr._binned_output

    async def counting(*args):
        compute.append(1)
        return await real(*args)

    monkeypatch.setattr(visr, "_binned_output", counting)

    http.get("/api/v1/binned/ending")
    http.get("/api/v1/binned/ending")  # reused
    run = client["ending"]
    run.update_metadata(metadata={**run.metadata, "stop": {"exit_status": "success"}})
    http.get("/api/v1/binned/ending")

    assert len(compute) == 2


def test_run_progress_is_unknown_for_a_run_that_is_not_there(client):
    root = client.context.http_client.app.state.root_tree

    assert asyncio.run(visr._run_progress(root, "nowhere")) == (None, None)


def test_binned_has_an_etag_and_answers_304_when_nothing_changed(client, monkeypatch):
    monkeypatch.setattr(visr, "BINNED_CACHE_SECONDS", 0.5)
    write_grid_scan(client, "grid", 9)
    http = client.context.http_client

    first = http.get("/api/v1/binned/grid")
    second = http.get(
        "/api/v1/binned/grid", headers={"If-None-Match": first.headers["etag"]}
    )

    assert first.status_code == 200 and first.headers["cache-control"] == "no-cache"
    assert first.headers["etag"].startswith('W/"')  # the body may be gzipped
    assert second.status_code == 304 and second.content == b""
    assert second.headers["etag"] == first.headers["etag"]
    strong = http.get(
        "/api/v1/binned/grid",
        headers={"If-None-Match": first.headers["etag"].removeprefix("W/")},
    )
    assert strong.status_code == 304


def test_binned_etag_changes_when_the_image_does(client):
    write_grid_scan(client, "short", 7)
    write_grid_scan(client, "full", 9)
    http = client.context.http_client

    short = http.get("/api/v1/binned/short").headers["etag"]
    full = http.get("/api/v1/binned/full").headers["etag"]

    assert short != full
    stale = http.get("/api/v1/binned/full", headers={"If-None-Match": short})
    assert stale.status_code == 200


# --- the axis forms real runs store ---


@pytest.mark.parametrize(
    ("stored", "name"),
    [
        ("sample_stage-x", "sample_stage-x"),
        ('Motor(name="sample_stage-x")', "sample_stage-x"),
        ("Motor(name='sample_stage-y')", "sample_stage-y"),
        ('Motor(device_name="stage", name="sample_stage-x")', "sample_stage-x"),
        ('Motor(prefix="BL01:", name="sample_stage-x")', "sample_stage-x"),
        ("<ophyd_async.epics.motor.Motor object at 0x7f797c058590>", None),
    ],
)
def test_axis_name_reads_the_name_out_of_the_forms_runs_store(stored, name):
    assert visr._axis_name(stored) == name


def test_setpoints_of_runs_with_named_reprs_need_no_motors_list():
    # recent runs store Motor(name=...) and fly scans have no motors list
    spec = Line('Motor(name="sample_stage-y")', 0, 1, 2) * Line(
        'Motor(name="sample_stage-x")', 0, 10, 3
    )

    x, y, _ = _setpoints(spec)

    assert x.tolist() == [0, 5, 10, 0, 5, 10]
    assert y.tolist() == [0, 0, 0, 1, 1, 1]


def test_grid_of_runs_with_named_reprs_needs_no_motors_list():
    spec = Line('Motor(name="sample_stage-y")', 0, 2, 3) * ~Line(
        'Motor(name="sample_stage-x")', 0, 10, 3
    )

    x_edges, y_edges, n_total, *_ = _grid(spec)

    assert x_edges.tolist() == [-2.5, 2.5, 7.5, 12.5]
    assert y_edges.tolist() == [-0.5, 0.5, 1.5, 2.5]
    assert n_total == 9


def write_offset_scan(client, uid, x_shift, y_shift, x_scale=1.0, n_points=9):
    """A 3x3 raster whose recorded positions are offset (and scaled) from the spec."""
    spec = Line("Y", 0, 2, 3) * Line("X", 0, 2, 3)
    metadata = {"start": {"spec": spec.serialize()}}
    primary = client.create_container(uid, metadata=metadata).create_container(
        "primary"
    )
    x = numpy.array([0.0, 1.0, 2.0] * 3) * x_scale + x_shift
    y = numpy.repeat([0.0, 1.0, 2.0], 3) + y_shift
    primary.write_array(x[:n_points], key="X")
    primary.write_array(y[:n_points], key="Y")
    for channel in ("RedTotal", "GreenTotal", "BlueTotal"):
        primary.write_array(numpy.arange(9.0)[:n_points], key=channel)


def test_binned_shifts_offset_positions_onto_the_scan_grid(client):
    # fly scans currently record positions offset from their setpoints
    write_offset_scan(client, "offset", x_shift=1.0, y_shift=10.4)

    body = client.context.http_client.get("/api/v1/binned/offset").json()

    assert body["RedTotal"] == [[0.0, 1.0, 2.0], [3.0, 4.0, 5.0], [6.0, 7.0, 8.0]]
    assert body["x_limits"] == [-0.5, 0.5, 1.5, 2.5]  # the spec's frame
    assert body["position_offset"] == pytest.approx({"x": 1.0, "y": 10.4})


def test_binned_keeps_the_default_binning_when_no_offset_explains_the_positions(
    client,
):
    write_offset_scan(client, "scaled", x_shift=1.0, y_shift=10.4, x_scale=3.0)

    body = client.context.http_client.get("/api/v1/binned/scaled").json()

    assert len(body["RedTotal"]) == 10 and len(body["RedTotal"][0]) == 10
    assert body["position_offset"] is None
    assert body["n_total"] == 9  # still known from the spec


def test_positions_that_already_fit_are_not_shifted(client):
    write_grid_scan(client, "fits", 9)

    body = client.context.http_client.get("/api/v1/binned/fits").json()

    assert body["position_offset"] is None


def test_binned_takes_an_offset_once_the_scan_is_past_its_first_row(client):
    # until a row wraps, an offset can't be told from a frame gained or dropped
    write_offset_scan(client, "row", x_shift=1.0, y_shift=10.4, n_points=3)
    write_offset_scan(client, "wrapped", x_shift=1.0, y_shift=10.4, n_points=4)
    http = client.context.http_client

    first_row = http.get("/api/v1/binned/row").json()
    wrapped = http.get("/api/v1/binned/wrapped").json()

    assert first_row["position_offset"] is None
    assert len(first_row["RedTotal"]) == 10  # the default binning, for now
    assert wrapped["position_offset"] == pytest.approx({"x": 1.0, "y": 10.4})
    assert wrapped["RedTotal"] == [
        [0.0, 1.0, 2.0],
        [3.0, None, None],
        [None, None, None],
    ]


def raster(n=20):
    """A raster of n x n cells of width 1, x the fast axis."""
    return _grid(Line("y", 0, n - 1, n) * Line("x", 0, n - 1, n))


def cells_hit(x, y, grid):
    counts, _, _ = numpy.histogram2d(x, y, bins=[grid.x_edges, grid.y_edges])
    return counts


@pytest.mark.parametrize("shift", [0.5, 0.9])
def test_place_on_grid_takes_out_an_offset_smaller_than_a_cell(shift):
    # small enough that every position still lies inside the grid's edges
    grid = raster()

    placed = visr.place_on_grid(grid.x_setpoints + shift, grid.y_setpoints, grid)

    assert placed is not None
    assert placed[2] == pytest.approx((shift, 0.0))
    assert numpy.all(cells_hit(placed[0], placed[1], grid) == 1)


def test_place_on_grid_leaves_jitter_alone():
    grid = raster()
    jitter = numpy.random.default_rng(0).uniform(-0.05, 0.05, grid.n_total)

    placed = visr.place_on_grid(grid.x_setpoints + jitter, grid.y_setpoints, grid)

    assert placed is not None and placed[2] is None


@pytest.mark.parametrize(
    "frames",
    ["dropped first", "extra run-up"],
)
def test_place_on_grid_finds_the_offset_when_a_frame_is_gained_or_lost(frames):
    grid = raster()
    x, y = grid.x_setpoints + 1.0, grid.y_setpoints + 10.4
    if frames == "dropped first":
        x, y = x[1:], y[1:]
    else:
        x, y = numpy.r_[x[0] - 1, x], numpy.r_[y[0], y]

    placed = visr.place_on_grid(x, y, grid)

    assert placed is not None
    assert placed[2] == pytest.approx((1.0, 10.4))
    assert cells_hit(placed[0], placed[1], grid).max() == 1


def test_place_on_grid_finds_the_offset_despite_a_point_lost_late_in_the_scan():
    grid = raster(5)
    x, y = grid.x_setpoints + 1.0, grid.y_setpoints + 10.4
    # one point lost near the end shifts the last few points by one place
    x, y = numpy.delete(x, 21), numpy.delete(y, 21)

    placed = visr.place_on_grid(x, y, grid)

    assert placed is not None
    assert placed[2] == pytest.approx((1.0, 10.4))


def test_place_on_grid_without_points_is_the_bare_grid():
    grid = raster(5)

    placed = visr.place_on_grid(numpy.array([]), numpy.array([]), grid)

    assert placed is not None and placed[2] is None


@pytest.mark.parametrize(
    "motors",
    [["sample_stage-y", "sample_stage-x"], ["sample_stage-x", "sample_stage-y"]],
)
def test_binned_lets_the_points_decide_x_and_y_when_only_the_motors_list_names_them(
    client, motors
):
    # older runs store the axes as object reprs, and some list their motors in
    # another order than the spec's axes: here y is the outer axis either way
    spec = Line("<Motor object at 0x1>", 0, 4, 3) * Line(
        "<Motor object at 0x2>", 0, 2, 3
    )
    write_points(
        client,
        "unnamed",
        [0.0, 1.0, 2.0] * 3,
        numpy.repeat([0.0, 2.0, 4.0], 3),
        metadata={"start": {"spec": spec.serialize(), "motors": motors}},
    )

    body = client.context.http_client.get("/api/v1/binned/unnamed").json()

    assert body["x_limits"] == [-0.5, 0.5, 1.5, 2.5]
    assert body["y_limits"] == [-1.0, 1.0, 3.0, 5.0]
    assert body["RedTotal"] == [[0.0, 1.0, 2.0], [3.0, 4.0, 5.0], [6.0, 7.0, 8.0]]


def test_place_on_grid_keeps_the_specs_own_names_over_a_better_fit():
    grid = raster(5)

    # positions that would fit the grid only with x and y swapped
    placed = visr.place_on_grid(grid.y_setpoints, grid.x_setpoints, grid)

    assert placed is None


def test_binned_slice_dim_keeps_the_grid_of_an_offset_scan(client):
    # z innermost: a slice in z leaves every other point, which must still be
    # paired with its own setpoint to find the offset
    spec = Line("y", 0, 2, 3) * Line("x", 0, 2, 3) * Line("z", 0, 1, 2)
    grid = _grid(spec)
    z_setpoints = numpy.tile([0.0, 1.0], 9)
    write_points(
        client,
        "layers",
        grid.x_setpoints + 1.0,
        grid.y_setpoints + 10.4,
        z_setpoints,
        metadata={"start": {"spec": spec.serialize()}},
    )

    body = client.context.http_client.get(
        "/api/v1/binned/layers", params={"slice_dim": "2:1:0.25"}
    ).json()

    assert body["position_offset"] == pytest.approx({"x": 1.0, "y": 10.4})
    assert body["RedTotal"] == [[1.0, 3.0, 5.0], [7.0, 9.0, 11.0], [13.0, 15.0, 17.0]]
    assert body["n_points"] == 9  # the points in the slice


# --- the rest of the endpoint ---


@pytest.fixture
def app_and_client(tmp_path):
    """Like `client`, with the app too, for tests that reach into its tree."""
    catalog = in_memory(writable_storage=str(tmp_path))
    app = build_app(catalog, include_routers=[visr_router])
    with Context.from_app(app) as context:
        yield app, from_context(context)


@pytest.fixture
def fast_reconciliation(monkeypatch):
    monkeypatch.setattr(visr, "CROSS_CHANNEL_RETRY_DELAY", 0.0)


def write_points(
    client, uid, x, y, z=None, channels=None, where="primary", metadata=None
):
    """Write positions and the three channels of a run, positions under `where`."""
    run = client.create_container(uid, metadata=metadata or {})
    primary = run.create_container("primary")
    target = primary if where == "primary" else primary.create_container(where)
    names = {"X": "X", "Y": "Y", "Z": "Z"}
    if where != "primary" or channels == "named":
        names = {"X": "sample_stage-x", "Y": "sample_stage-y", "Z": "sample_stage-z"}
    target.write_array(numpy.asarray(x, dtype=float), key=names["X"])
    target.write_array(numpy.asarray(y, dtype=float), key=names["Y"])
    if z is not None:
        target.write_array(numpy.asarray(z, dtype=float), key=names["Z"])
    values = numpy.arange(float(len(x)))
    for channel in ("RedTotal", "GreenTotal", "BlueTotal"):
        primary.write_array(values, key=channel)


# setpoints=true over HTTP


def test_binned_setpoints_mode_bins_the_specs_positions(client):
    # readbacks far off the spec: setpoints mode must not use them
    spec = Line("Y", 0, 2, 3) * Line("X", 0, 2, 3)
    write_points(
        client,
        "sp",
        numpy.full(9, 50.0),
        numpy.full(9, 50.0),
        metadata={"start": {"spec": spec.serialize()}},
    )

    body = client.context.http_client.get(
        "/api/v1/binned/sp", params={"setpoints": True}
    ).json()

    assert body["RedTotal"] == [[0.0, 1.0, 2.0], [3.0, 4.0, 5.0], [6.0, 7.0, 8.0]]
    assert body["x_limits"] == [-0.5, 0.5, 1.5, 2.5]
    assert body["position_offset"] is None


def test_binned_setpoints_mode_on_a_scan_still_running(client, monkeypatch):
    spec = Line("Y", 0, 2, 3) * Line("X", 0, 2, 3)
    write_points(
        client,
        "running",
        numpy.zeros(7),
        numpy.zeros(7),
        metadata={"start": {"spec": spec.serialize()}},
    )
    calls = []
    real = visr.get_setpoints

    async def counting(root, uid):
        calls.append(uid)
        return await real(root, uid)

    monkeypatch.setattr(visr, "get_setpoints", counting)

    body = client.context.http_client.get(
        "/api/v1/binned/running", params={"setpoints": True}
    ).json()

    assert body["RedTotal"] == [[0.0, 1.0, 2.0], [3.0, 4.0, 5.0], [6.0, None, None]]
    assert body["n_points"] == 7
    # the setpoints are complete from the start: nothing to wait for
    assert len(calls) == 1


def test_binned_setpoints_mode_without_a_spec_is_422(client):
    write_step_scan(client)

    response = client.context.http_client.get(
        "/api/v1/binned/scan", params={"setpoints": True}
    )

    assert response.status_code == 422
    assert "start.spec" in response.json()["detail"]


# slice_dim


def test_binned_slice_dim_keeps_only_points_in_the_slice(client):
    # two layers in z; only the z = 0 layer is kept
    x = [0.0, 1.0, 0.0, 1.0, 0.0, 1.0, 0.0, 1.0]
    y = [0.0, 0.0, 1.0, 1.0, 0.0, 0.0, 1.0, 1.0]
    z = [0.0, 0.0, 0.0, 0.0, 5.0, 5.0, 5.0, 5.0]
    write_points(client, "layers", x, y, z)

    body = client.context.http_client.get(
        "/api/v1/binned/layers",
        params={"width": 2, "height": 2, "slice_dim": "2:0:0.5"},
    ).json()

    assert body["RedTotal"] == [[0.0, 1.0], [2.0, 3.0]]


@pytest.mark.parametrize(
    ("slice_dim", "message"),
    [
        ("not-a-slice", "Invalid slice_dim format"),
        ("7:0:1", "out of range"),
        ("0:0:1", "cannot contain x or y"),
    ],
)
def test_binned_rejects_a_bad_slice_dim(client, slice_dim, message):
    write_step_scan(client)

    response = client.context.http_client.get(
        "/api/v1/binned/scan", params={"slice_dim": slice_dim}
    )

    assert response.status_code == 400
    assert message in response.json()["detail"]


# x_dim_index / y_dim_index


def test_binned_swapping_the_dimension_indices_transposes_the_image(client):
    write_points(client, "swap", [0.0, 1.0, 0.0, 1.0], [0.0, 0.0, 1.0, 1.0])
    http = client.context.http_client
    size = {"width": 2, "height": 2}

    normal = http.get("/api/v1/binned/swap", params=size).json()
    swapped = http.get(
        "/api/v1/binned/swap", params={**size, "x_dim_index": 1, "y_dim_index": 0}
    ).json()

    assert normal["RedTotal"] == [[0.0, 1.0], [2.0, 3.0]]
    assert swapped["RedTotal"] == [[0.0, 2.0], [1.0, 3.0]]


# where the positions live


@pytest.mark.parametrize("where", ["internal", "named"])
def test_binned_finds_positions_wherever_the_run_stores_them(client, where):
    # older fly scans: primary/internal/sample_stage-x; others: primary/sample_stage-x
    x, y = [0.0, 1.0, 0.0, 1.0], [0.0, 0.0, 1.0, 1.0]
    if where == "internal":
        write_points(client, where, x, y, where="internal")
    else:
        write_points(client, where, x, y, channels="named")

    body = client.context.http_client.get(
        f"/api/v1/binned/{where}", params={"width": 2, "height": 2}
    ).json()

    assert body["RedTotal"] == [[0.0, 1.0], [2.0, 3.0]]
    assert body["n_points"] == 4


# length reconciliation during a live write


def test_binned_truncates_to_the_shortest_channel_if_they_never_agree(
    client, fast_reconciliation
):
    primary = client.create_container("ragged").create_container("primary")
    primary.write_array(numpy.array([0.0, 1.0, 0.0, 1.0]), key="X")
    primary.write_array(numpy.array([0.0, 0.0, 1.0, 1.0]), key="Y")
    primary.write_array(numpy.arange(3.0), key="RedTotal")  # one frame behind
    primary.write_array(numpy.arange(4.0), key="GreenTotal")
    primary.write_array(numpy.arange(4.0), key="BlueTotal")

    body = client.context.http_client.get(
        "/api/v1/binned/ragged", params={"width": 2, "height": 2}
    ).json()

    assert body["n_points"] == 3
    assert body["GreenTotal"] == [[0.0, 1.0], [2.0, None]]


def test_binned_waits_for_a_channel_that_catches_up(
    client, fast_reconciliation, monkeypatch
):
    write_points(client, "catching", [0.0, 1.0, 0.0, 1.0], [0.0, 0.0, 1.0, 1.0])
    real = visr.get_data
    seen = {"RedTotal": 0}

    async def lagging(root, segments):
        data = await real(root, segments)
        if segments[-1] == "RedTotal":
            seen["RedTotal"] += 1
            if seen["RedTotal"] == 1:
                return data[:3]  # the first read lands a frame behind
        return data

    monkeypatch.setattr(visr, "get_data", lagging)

    body = client.context.http_client.get(
        "/api/v1/binned/catching", params={"width": 2, "height": 2}
    ).json()

    assert body["n_points"] == 4
    assert body["RedTotal"] == [[0.0, 1.0], [2.0, 3.0]]
    assert seen["RedTotal"] >= 2


def test_binned_truncates_positions_that_arrive_at_different_lengths(
    client, fast_reconciliation
):
    primary = client.create_container("axes").create_container("primary")
    primary.write_array(numpy.array([0.0, 1.0, 0.0, 1.0]), key="X")
    primary.write_array(numpy.array([0.0, 0.0, 1.0]), key="Y")  # one point behind
    for channel in ("RedTotal", "GreenTotal", "BlueTotal"):
        primary.write_array(numpy.arange(4.0), key=channel)

    body = client.context.http_client.get(
        "/api/v1/binned/axes", params={"width": 2, "height": 2}
    ).json()

    assert body["n_points"] == 3


# a file still behind the catalog, through the whole app


@pytest.mark.parametrize(("lag", "status"), [(2, 200), (100, 503)])
def test_binned_retries_a_lagging_file_then_answers_503(
    app_and_client, monkeypatch, fast_retries, lag, status
):
    app, client = app_and_client
    write_points(client, "lagging", [0.0, 1.0, 0.0, 1.0], [0.0, 0.0, 1.0, 1.0])
    tree = app.state.root_tree
    real_lookup = tree.lookup_adapter
    reads = {"n": 0}

    class Lagging:
        def __init__(self, adapter):
            self.adapter = adapter

        async def read(self, *args, **kwargs):
            reads["n"] += 1
            if reads["n"] <= lag:
                raise DataNotReadyError("advertises (4,), only (3,) available")
            result = self.adapter.read(*args, **kwargs)
            return await result if inspect.isawaitable(result) else result

    async def lookup(segments):
        adapter = await real_lookup(segments)
        # the catalog calls lookup_adapter recursively with shorter paths too
        return Lagging(adapter) if segments and segments[-1] == "RedTotal" else adapter

    monkeypatch.setattr(tree, "lookup_adapter", lookup)

    response = client.context.http_client.get(
        "/api/v1/binned/lagging", params={"width": 2, "height": 2}
    )

    assert response.status_code == status, response.text
    if status == 503:
        assert response.headers["retry-after"] == "1"


# the RGB diodes


SQUARE_X, SQUARE_Y = [0.0, 1.0, 0.0, 1.0], [0.0, 0.0, 1.0, 1.0]
DIODES = {"red": [10.0, 11.0, 12.0, 13.0], "green": [20.0] * 4, "blue": [30.0] * 4}


def test_binned_has_null_diodes_for_a_run_without_them(client):
    write_points(client, "camera-only", SQUARE_X, SQUARE_Y)

    body = client.context.http_client.get(
        "/api/v1/binned/camera-only", params={"width": 2, "height": 2}
    ).json()

    assert body["RedTotal"] == [[0.0, 1.0], [2.0, 3.0]]
    assert body["DiodesRed"] is None
    assert body["DiodesGreen"] is None
    assert body["DiodesBlue"] is None


@pytest.mark.parametrize("names", ["spectroscopy_diodes-{}", "{}"])
def test_binned_bins_a_fly_scans_diodes_beside_the_camera(client, names):
    write_points(client, "fly", SQUARE_X, SQUARE_Y)
    primary = client["fly"]["primary"]
    for colour, values in DIODES.items():
        primary.write_array(numpy.array(values), key=names.format(colour))

    body = client.context.http_client.get(
        "/api/v1/binned/fly", params={"width": 2, "height": 2}
    ).json()

    assert body["DiodesRed"] == [[10.0, 11.0], [12.0, 13.0]]
    assert body["DiodesGreen"] == [[20.0, 20.0], [20.0, 20.0]]
    assert body["DiodesBlue"] == [[30.0, 30.0], [30.0, 30.0]]
    assert body["RedTotal"] == [[0.0, 1.0], [2.0, 3.0]]


def test_binned_bins_a_step_scans_diodes_from_its_event_table(client):
    # a step scan reads positions and diodes into one table, primary/internal
    import pandas

    primary = client.create_container("step").create_container("primary")
    primary.write_dataframe(
        pandas.DataFrame(
            {
                "sample_stage-x": SQUARE_X,
                "sample_stage-y": SQUARE_Y,
                **{f"spectroscopy_diodes-{c}": v for c, v in DIODES.items()},
            }
        ),
        key="internal",
    )
    for channel in ("RedTotal", "GreenTotal", "BlueTotal"):
        primary.write_array(numpy.arange(4.0), key=channel)

    response = client.context.http_client.get(
        "/api/v1/binned/step", params={"width": 2, "height": 2}
    )

    assert response.status_code == 200, response.text
    body = response.json()
    assert body["DiodesRed"] == [[10.0, 11.0], [12.0, 13.0]]
    assert body["RedTotal"] == [[0.0, 1.0], [2.0, 3.0]]


def test_binned_diodes_behind_the_camera_hold_nothing_back(client):
    write_points(client, "lagging", SQUARE_X, SQUARE_Y)
    primary = client["lagging"]["primary"]
    for colour, values in DIODES.items():
        primary.write_array(
            numpy.array(values[:3]), key=f"spectroscopy_diodes-{colour}"
        )

    body = client.context.http_client.get(
        "/api/v1/binned/lagging", params={"width": 2, "height": 2}
    ).json()

    assert body["n_points"] == 4
    assert body["RedTotal"] == [[0.0, 1.0], [2.0, 3.0]]
    # on the camera's bins, the cell the diodes haven't reached empty
    assert body["DiodesRed"] == [[10.0, 11.0], [12.0, None]]


def test_binned_diodes_follow_the_scans_grid(client):
    write_grid_scan(client, "grid", 9)
    primary = client["grid"]["primary"]
    for colour in DIODES:
        primary.write_array(numpy.arange(9.0), key=f"spectroscopy_diodes-{colour}")

    body = client.context.http_client.get("/api/v1/binned/grid").json()

    assert numpy.shape(body["DiodesRed"]) == numpy.shape(body["RedTotal"])
    assert body["DiodesRed"] == body["RedTotal"]


def test_binned_leaves_out_points_without_a_position_when_diodes_are_behind(client):
    # positions for 4 points, the third without one; diodes for only 3
    write_points(client, "gap", [0.0, 1.0, numpy.nan, 1.0], [0.0, 0.0, 1.0, 1.0])
    primary = client["gap"]["primary"]
    for colour, values in DIODES.items():
        primary.write_array(
            numpy.array(values[:3]), key=f"spectroscopy_diodes-{colour}"
        )

    response = client.context.http_client.get(
        "/api/v1/binned/gap", params={"width": 2, "height": 2}
    )

    assert response.status_code == 200, response.text
    body = response.json()
    assert body["n_points"] == 3
    assert body["RedTotal"] == [[0.0, 1.0], [None, 3.0]]
    assert body["DiodesRed"] == [[10.0, 11.0], [None, None]]
