"""Regression coverage for final ingestion refreshes on empty buffers."""

from unittest.mock import AsyncMock, MagicMock

import pytest

from gulp.api.collab.stats import GulpRequestStats
from gulp.api.collab.structs import GulpRequestStatus
from gulp.api.opensearch_api import GulpOpenSearch
from gulp.api.ws_api import (
    WSDATA_DOCUMENTS_CHUNK,
    WSDATA_INGEST_RAW_PROGRESS,
    GulpRedisBroker,
)
from gulp.plugin import GulpPluginBase, GulpPluginType


class _IngestionPlugin(GulpPluginBase):
    """Minimal ingestion plugin used to exercise the shared flush helper."""

    def display_name(self) -> str:
        return "test_ingestion_final_refresh"

    def type(self) -> GulpPluginType:
        return GulpPluginType.INGESTION


@pytest.mark.unit
@pytest.mark.asyncio
@pytest.mark.parametrize(
    "raw_ingestion,last_raw_chunk,wait_for_refresh,should_refresh",
    [
        (False, False, True, True),
        (False, False, False, False),
        (True, False, True, False),
        (True, True, True, True),
    ],
)
async def test_empty_buffer_honors_effective_refresh_policy(
    monkeypatch,
    raw_ingestion: bool,
    last_raw_chunk: bool,
    wait_for_refresh: bool,
    should_refresh: bool,
) -> None:
    """Refresh empty final buffers without refreshing intermediate raw chunks."""
    from gulp import plugin as plugin_module

    plugin = _IngestionPlugin(
        "/tmp/test_ingestion_final_refresh.py", "test_ingestion_final_refresh"
    )
    plugin._index = "test-index"
    plugin._raw_ingestion = raw_ingestion
    plugin._last_raw_chunk = last_raw_chunk
    opensearch = MagicMock(index_refresh=AsyncMock())
    monkeypatch.setattr(
        plugin_module.GulpOpenSearch,
        "get_instance",
        staticmethod(lambda: opensearch),
    )

    assert await plugin._flush_buffer_and_send_to_ws(
        wait_for_refresh=wait_for_refresh
    ) == (0, 0, 0)
    if should_refresh:
        opensearch.index_refresh.assert_awaited_once_with("test-index")
    else:
        opensearch.index_refresh.assert_not_awaited()


@pytest.mark.unit
@pytest.mark.asyncio
async def test_periodic_raw_progress_is_not_completion(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The fiftieth bulk in a final input packet is still intermediate."""
    plugin = _IngestionPlugin(__file__, "raw_progress")
    plugin._raw_ingestion = True
    plugin._last_raw_chunk = True
    plugin._chunks_ingested = 49
    plugin._docs_buffer = [{"event.sequence": 49}]
    plugin._sess = MagicMock()
    search = MagicMock(bulk_ingest=AsyncMock(return_value=(0, plugin._docs_buffer, 0)))
    broker = MagicMock(put=AsyncMock())
    monkeypatch.setattr(GulpOpenSearch, "get_instance", lambda: search)
    monkeypatch.setattr(GulpRedisBroker, "get_instance", lambda: broker)
    monkeypatch.setattr(GulpRequestStats, "is_canceled", AsyncMock(return_value=False))

    assert await plugin._flush_buffer_and_send_to_ws() == (0, 1, 0)
    assert search.bulk_ingest.await_args.kwargs["wait_for_refresh"] is False
    docs, progress = broker.put.await_args_list
    assert docs.kwargs["t"] == WSDATA_DOCUMENTS_CHUNK
    assert docs.kwargs["d"]["last"] is False
    assert progress.kwargs["t"] == WSDATA_INGEST_RAW_PROGRESS
    assert progress.kwargs["d"] == {"last": False, "status": "ongoing"}


@pytest.mark.unit
@pytest.mark.asyncio
@pytest.mark.parametrize(
    "status",
    [GulpRequestStatus.DONE, GulpRequestStatus.FAILED, GulpRequestStatus.CANCELED],
)
async def test_raw_terminal_progress_preserves_outcome(
    monkeypatch: pytest.MonkeyPatch, status: GulpRequestStatus
) -> None:
    """Raw completion reports the actual outcome, including unsuccessful requests."""
    plugin = _IngestionPlugin(__file__, "raw_progress")
    broker = MagicMock(put=AsyncMock())
    monkeypatch.setattr(GulpRedisBroker, "get_instance", lambda: broker)
    await plugin._send_raw_progress(status)
    broker.put.assert_awaited_once()
    assert broker.put.await_args.kwargs["d"] == {"last": True, "status": status.value}
