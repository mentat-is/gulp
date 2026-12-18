"""Check the Graylog scope, UTC boundaries and cursor invariants in isolation."""

import pytest

from gulp.plugins import query_graylog as plugin


def test_global_and_duplicate_stream_ids() -> None:
    """An omitted filter is global and repeated selections resolve to one stream."""
    assert plugin._stream_filter({}) is None
    assert plugin._stream_filter({"stream_ids": []}) is None
    assert plugin._stream_filter({"stream_ids": ["a" * 24, "A" * 24]}) == {
        "type": "stream",
        "id": "a" * 24,
    }


def test_absolute_timezone_conversion() -> None:
    """Preserve both instants across an offset change and reject inverted ranges."""
    bounds = {"from": "2026-10-25T02:15:00+02:00", "to": "2026-10-25T02:15:00+01:00"}
    assert plugin.TimeRange.model_validate(bounds).as_graylog() == {
        "type": "absolute",
        "from": "2026-10-25T00:15:00.000Z",
        "to": "2026-10-25T01:15:00.000Z",
    }
    with pytest.raises(ValueError):
        plugin.TimeRange.model_validate(
            {"from": bounds["to"], "to": bounds["from"]}
        ).as_graylog()


@pytest.mark.parametrize("numbers", [[2, 1], [1], [3, 5], []])
def test_invalid_page_cannot_advance(numbers: list[int]) -> None:
    """Reject descending, repeated, out-of-bounds or empty pages."""
    hits = [{"message": {"gl2_message_id": str(n).zfill(26)}} for n in numbers]
    with pytest.raises(plugin.GraylogError):
        plugin._distinct_page(hits, "1".zfill(26), "4".zfill(26))
