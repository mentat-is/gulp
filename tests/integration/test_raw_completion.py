"""Verify raw completion at the SDK, websocket and OpenSearch boundaries."""

import asyncio
import json
from uuid import uuid4

import pytest
import websockets
from gulp_sdk import GulpClient, WSMessageType
from gulp_sdk.websocket import WSMessage

from tests.integration.test_raw_plugin import _delete_operation_with_conflict_wait
from tests.integration.test_ws_ingest_raw_disconnect import (
    _wait_request_status,
    _ws_url,
)

pytestmark = pytest.mark.integration


def _records(marker: str, start: int, count: int) -> list[dict]:
    """Create distinct events on one raw source."""
    return [
        {
            "@timestamp": "2026-01-01T00:00:00.000Z",
            "gulp.context_id": f"ctx_{marker}",
            "gulp.source_id": f"src_{marker}",
            "event.original": f"{marker}-{index}",
            "event.sequence": index,
        }
        for index in range(start, start + count)
    ]


@pytest.mark.parametrize("count", [4, 5], ids=["exact-batches", "partial-final-batch"])
async def test_raw_wait_returns_after_all_batches(
    gulp_base_url: str, gulp_test_user: str, gulp_test_password: str, count: int
) -> None:
    """The last input packet may span several bulks, or end on a full bulk."""
    marker = uuid4().hex[:12]
    req_id = f"raw_completion_{marker}"
    messages: list[WSMessage] = []
    completed = asyncio.Event()

    def capture(message: WSMessage) -> None:
        """Record packets for this request, including progress after final stats."""
        if message.req_id == req_id:
            messages.append(message)
            if (
                message.type == WSMessageType.INGEST_RAW_PROGRESS
                and message.data["last"]
            ):
                completed.set()

    async with GulpClient(gulp_base_url) as client:
        await client.auth.login(gulp_test_user, gulp_test_password)
        ws = await client.ensure_websocket()
        op = await client.operations.create(f"raw_completion_{marker}")
        try:
            for kind in (
                WSMessageType.DOCUMENTS_CHUNK,
                WSMessageType.STATS_UPDATE,
                WSMessageType.INGEST_RAW_PROGRESS,
            ):
                ws.on_message(kind, capture)
            result = await client.ingest.raw(
                operation_id=op.id,
                plugin_name="raw",
                data=_records(marker, 0, count),
                params={
                    "req_id": req_id,
                    "last": True,
                    "plugin_params": {"override_chunk_size": 2},
                },
                wait=True,
                timeout=60,
            )
            # Deliberately do not poll. The SDK wait must be sufficient.
            assert result.status == "done"
            stats = await client.plugins.request_get(req_id)
            assert stats["status"] == "done"
            assert stats["data"]["records_ingested"] == count
            assert stats["data"]["source_processed"] == 1
            page = await client.queries.query_raw_paginate(
                op.id, {"query": {"match_all": {}}}, {"limit": 10, "offset": 0}
            )
            assert page["total_hits"] == count
            await asyncio.wait_for(completed.wait(), timeout=10)
            chunks = [
                m.data for m in messages if m.type == WSMessageType.DOCUMENTS_CHUNK
            ]
            assert [chunk["chunk_size"] for chunk in chunks] == [2, 2, count - 4]
            assert [chunk["last"] for chunk in chunks] == [False, False, True]
            progress = [
                m.data for m in messages if m.type == WSMessageType.INGEST_RAW_PROGRESS
            ]
            assert progress == [{"last": True, "status": "done"}]
            terminal = [
                m.type
                for m in messages
                if m.type == WSMessageType.INGEST_RAW_PROGRESS
                or (
                    m.type == WSMessageType.STATS_UPDATE
                    and m.data["obj"]["status"] == "done"
                )
            ]
            assert terminal == [
                WSMessageType.STATS_UPDATE,
                WSMessageType.INGEST_RAW_PROGRESS,
            ]
        finally:
            await _delete_operation_with_conflict_wait(client, op.id)


@pytest.mark.parametrize("valid_last", [True, False], ids=["success", "parser-error"])
async def test_raw_websocket_finishes_once_across_packets(
    gulp_base_url: str, gulp_test_user: str, gulp_test_password: str, valid_last: bool
) -> None:
    """A reused raw worker must consume each packet once and finalize one source."""
    marker = uuid4().hex[:12]
    req_id = f"raw_stream_{marker}"
    ws_id = f"stream_{marker}"
    async with GulpClient(gulp_base_url) as client:
        await client.auth.login(gulp_test_user, gulp_test_password)
        op = await client.operations.create(f"raw_stream_{marker}")
        try:
            async with websockets.connect(
                _ws_url(gulp_base_url, "/ws_ingest_raw"), close_timeout=5
            ) as ws:
                await ws.send(json.dumps({"token": client.token, "ws_id": ws_id}))
                ack = json.loads(await asyncio.wait_for(ws.recv(), timeout=10))
                assert ack["type"] == "ws_connected"
                for index in range(2):
                    await ws.send(
                        json.dumps(
                            {
                                "operation_id": op.id,
                                "index": op.index,
                                "ws_id": ws_id,
                                "req_id": req_id,
                                "plugin": "raw",
                                "last": index == 1,
                            }
                        )
                    )
                    data = json.dumps(_records(marker, index, 1)).encode()
                    await ws.send(data if valid_last or index == 0 else b"invalid json")
                await asyncio.wait_for(ws.wait_closed(), timeout=30)
            stats = await _wait_request_status(client, req_id)
            assert stats["status"] == ("done" if valid_last else "failed")
            assert stats["data"]["source_processed"] == 1
            expected = 2 if valid_last else 1
            assert stats["data"]["records_processed"] == expected
            assert stats["data"]["records_ingested"] == expected
            assert stats["data"]["records_skipped"] == 0
        finally:
            await _delete_operation_with_conflict_wait(client, op.id)


async def test_raw_http_worker_ack_is_not_request_completion(
    gulp_base_url: str, gulp_test_user: str, gulp_test_password: str
) -> None:
    """Single-use HTTP workers preserve counts before handing off to the next packet."""
    marker = uuid4().hex[:12]
    req_id = f"raw_http_{marker}"
    async with GulpClient(gulp_base_url) as client:
        await client.auth.login(gulp_test_user, gulp_test_password)
        op = await client.operations.create(f"raw_http_{marker}")
        try:
            for index in range(2):
                result = await client.ingest.raw(
                    operation_id=op.id,
                    plugin_name="raw",
                    data=_records(marker, index, 1),
                    params={"req_id": req_id, "last": index == 1},
                    wait_for_worker=True,
                    timeout=30,
                )
                assert result.status == "success"
                stats = await client.plugins.request_get(req_id)
                assert stats["status"] == ("ongoing" if index == 0 else "done")
                assert stats["data"]["source_processed"] == index
                assert stats["data"]["records_ingested"] == index + 1
                assert stats["data"]["records_skipped"] == 0
        finally:
            await _delete_operation_with_conflict_wait(client, op.id)


async def test_invalid_raw_packet_cannot_report_success(
    gulp_base_url: str, gulp_test_user: str, gulp_test_password: str
) -> None:
    """A raw parser exception must survive HTTP worker finalization."""
    async with GulpClient(gulp_base_url) as client:
        await client.auth.login(gulp_test_user, gulp_test_password)
        op = await client.operations.create(f"invalid_raw_{uuid4().hex[:12]}")
        try:
            result = await client.ingest.raw(
                operation_id=op.id,
                plugin_name="raw",
                data=b"invalid json",
                params={"last": True},
                wait=True,
                timeout=30,
            )
            assert result.status == "failed"
            stats = await client.plugins.request_get(result.req_id)
            assert stats["status"] == "failed"
            assert stats["errors"]
            assert stats["data"]["records_ingested"] == 0
        finally:
            await _delete_operation_with_conflict_wait(client, op.id)
