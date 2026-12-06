import pytest
from migrate_to_visit_layout import plan_old_visits, translate_tag, visit_tag


def test_plan_old_visits():
    nodes = [
        (1, "i22", "cm12345", "cm12345-1"),
        (2, "i22", "cm12345", "cm99999-1"),  # not this proposal's
        (3, "i22", "cm12345-1", "raw"),  # already in the new layout
    ]
    assert plan_old_visits(nodes) == [(1, "i22", "cm12345-1")]


def test_visit_tag_has_no_proposal_code():
    assert visit_tag("cm12345-1") == "12345-1"


@pytest.mark.parametrize(
    "tag, new",
    [
        ("beamline:i22,proposal:12345,session:12345-1", "12345-1"),
        # These covered more than one visit, so they have no equivalent
        ("beamline:i22,proposal:12345", None),
        ("beamline:i22", None),
        ("12345-1", None),
    ],
)
def test_translate_tag(tag, new):
    assert translate_tag(tag) == new
