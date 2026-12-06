import pytest
from migrate_node_structure import (
    plan_old_visits,
    plan_root_runs,
    translate_tag,
    visit_tag,
)


def test_plan_root_runs():
    moves, skipped = plan_root_runs(
        [
            (1, "run-a", "i22", "cm12345-1"),
            (2, "run-b", "i22", "garbage"),
            (3, "run-c", None, "cm12345-1"),
            (4, "i22", None, None),
        ]
    )
    assert moves == [(1, "i22", "cm12345-1")]
    assert [key for key, *_ in skipped] == ["run-b", "run-c", "i22"]


def test_plan_old_visits():
    nodes = [
        (1, "i22", "cm12345", "cm12345-1"),
        (2, "i22", "cm12345", "cm99999-1"),  # not this proposal's
        (3, "i22", "cm12345-1", "raw"),  # already in the new layout
    ]
    assert plan_old_visits(nodes) == [(1, "i22", "cm12345-1")]


def test_visit_tag_has_no_proposal_code():
    assert visit_tag("cm12345-1") == "12345-1"


SESSIONS = {"11": {"beamline": "b18", "proposal_number": 2024, "visit_number": 1}}


@pytest.mark.parametrize(
    "tag, new",
    [
        ("11", "2024-1"),
        ("12", None),
        ("beamline:i22,proposal:12345,session:12345-1", "12345-1"),
        # These covered more than one visit, so they have no equivalent
        ("beamline:i22,proposal:12345", None),
        ("beamline:i22", None),
        ("12345-1", None),
    ],
)
def test_translate_tag(tag, new):
    assert translate_tag(tag, SESSIONS) == new
