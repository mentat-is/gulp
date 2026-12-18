"""Cancellation at batch boundaries, including a write already in flight."""

from unittest.mock import AsyncMock, MagicMock

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from gulp.api.collab.stats import GulpRequestStats, RequestCanceledError
from gulp.api.collab.structs import GulpRequestStatus
from gulp.api.opensearch_api import GulpOpenSearch
from gulp.api.ws_api import GulpRedisBroker
from gulp.plugin import GulpPluginBase, GulpPluginType

pytestmark = pytest.mark.unit


class _Plugin(GulpPluginBase):
    """Exercise the common ingestion path without any parser or external service."""

    def display_name(self) -> str:
        """Return the test plugin's display name."""
        return "cancel"

    def type(self) -> GulpPluginType:
        """Use the standard ingestion path."""
        return GulpPluginType.INGESTION


@pytest.fixture
def plugin(monkeypatch: pytest.MonkeyPatch) -> _Plugin:
    """Prepare a pending batch with an ongoing request and mock service endpoints."""
    instance = _Plugin(__file__, "cancel")
    instance._sess = MagicMock(spec=AsyncSession)
    instance._sess.in_transaction.return_value = False
    instance._stats = MagicMock(spec=GulpRequestStats)
    instance._req_id = "cancel-test"
    instance._index = "cancel-test"
    instance._docs_buffer = [{"event.sequence": i} for i in range(3)]
    instance._records_processed_per_chunk = 3
    search = MagicMock(index_refresh=AsyncMock(), bulk_ingest=AsyncMock())
    broker = MagicMock(put=AsyncMock())
    monkeypatch.setattr(GulpOpenSearch, "get_instance", lambda: search)
    monkeypatch.setattr(GulpRedisBroker, "get_instance", lambda: broker)
    return instance


@pytest.mark.parametrize("existing_transaction", [True, False])
async def test_canceled_batch_is_never_sent(
    plugin: _Plugin, existing_transaction: bool
) -> None:
    """Read only the current status and discard unsent data without committing caller work."""
    plugin._sess.in_transaction.return_value = existing_transaction
    plugin._sess.scalar.return_value = GulpRequestStatus.CANCELED
    with pytest.raises(RequestCanceledError):
        await plugin._flush_and_check_thresholds()

    assert plugin._req_canceled
    assert not plugin._docs_buffer
    await plugin._flush_buffer_and_send_to_ws(wait_for_refresh=True)
    plugin._sess.scalar.assert_awaited_once()
    statement = plugin._sess.scalar.await_args.args[0]
    assert list(statement.selected_columns.keys()) == ["status"]
    assert plugin._sess.commit.await_count == int(not existing_transaction)
    GulpOpenSearch.get_instance().bulk_ingest.assert_not_awaited()
    GulpOpenSearch.get_instance().index_refresh.assert_awaited_once_with(plugin._index)
    GulpRedisBroker.get_instance().put.assert_not_awaited()


async def test_cancel_during_bulk_accounts_for_written_batch_once(
    plugin: _Plugin,
) -> None:
    """A cancellation during the write is visible in the existing stats update."""
    plugin._sess.scalar.return_value = GulpRequestStatus.ONGOING
    search = GulpOpenSearch.get_instance()
    search.bulk_ingest.return_value = (0, list(plugin._docs_buffer), 0)
    plugin._stats.update_ingestion_stats.return_value = {"status": "canceled"}

    with pytest.raises(RequestCanceledError):
        await plugin._flush_and_check_thresholds()

    assert plugin._req_canceled
    assert not plugin._docs_buffer
    assert plugin._records_processed_per_chunk == 0
    assert plugin._records_ingested_total == 3
    update = plugin._stats.update_ingestion_stats
    update.assert_awaited_once()
    assert update.await_args.kwargs["records_ingested"] == 3
    assert update.await_args.kwargs["records_processed"] == 3
    await plugin._flush_buffer_and_send_to_ws(wait_for_refresh=True)
    search.bulk_ingest.assert_awaited_once()
    plugin._sess.scalar.assert_awaited_once()
