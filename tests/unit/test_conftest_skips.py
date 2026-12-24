from types import SimpleNamespace

import pytest

from tests.conftest import mark_skipped_by_config


class FakeItem:
    def __init__(self, nodeid, markers):
        self.nodeid = nodeid
        self._markers = markers
        self.added_markers = []

    def iter_markers(self, name):
        return (m for m in self._markers if m.name == name)

    def add_marker(self, marker):
        self.added_markers.append(marker)


def _marker(name, *args, **kwargs):
    return SimpleNamespace(name=name, args=args, kwargs=kwargs)


@pytest.mark.parametrize(
    ("marker_name", "arg", "selected"),
    [
        ("skip_profile", "md", "memory"),
        ("skip_profile", "md", "md"),
        ("skip_database_type", "ducklake", "duckdb"),
        ("skip_database_type", "ducklake", "ducklake"),
    ],
)
def test_missing_reason_raises_usage_error(marker_name, arg, selected):
    item = FakeItem("tests/test_example.py::test_fn", [_marker(marker_name, arg)])
    with pytest.raises(pytest.UsageError, match="requires a non-empty reason="):
        mark_skipped_by_config([item], marker_name, selected)


@pytest.mark.parametrize("bad_reason", ["", "   ", None, 123])
def test_blank_or_non_string_reason_raises_usage_error(bad_reason):
    item = FakeItem(
        "tests/test_example.py::test_fn",
        [_marker("skip_profile", "md", reason=bad_reason)],
    )
    with pytest.raises(pytest.UsageError, match="requires a non-empty reason="):
        mark_skipped_by_config([item], "skip_profile", "memory")


def test_unknown_value_raises_usage_error():
    item = FakeItem(
        "tests/test_example.py::test_fn",
        [_marker("skip_profile", "bogus", reason="not valid")],
    )
    with pytest.raises(pytest.UsageError, match="unknown profile value"):
        mark_skipped_by_config([item], "skip_profile", "memory")


def test_matching_profile_adds_skip_marker_with_reason():
    item = FakeItem(
        "tests/test_example.py::test_fn",
        [_marker("skip_profile", "md", reason="MotherDuck does not support this")],
    )
    mark_skipped_by_config([item], "skip_profile", "md")
    assert len(item.added_markers) == 1
    assert item.added_markers[0].name == "skip"
    assert item.added_markers[0].kwargs["reason"] == "MotherDuck does not support this"


def test_non_matching_profile_does_not_skip():
    item = FakeItem(
        "tests/test_example.py::test_fn",
        [_marker("skip_profile", "md", reason="MotherDuck does not support this")],
    )
    mark_skipped_by_config([item], "skip_profile", "memory")
    assert item.added_markers == []
