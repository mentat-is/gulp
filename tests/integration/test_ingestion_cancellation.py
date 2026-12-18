"""Check canceled requests after the worker finishes, including indexed data."""

import asyncio
import json
from pathlib import Path
from uuid import uuid4

import pytest
from gulp_sdk import GulpClient, WSMessageType

from tests.integration.test_query_graylog import _id, _params, graylog as graylog_origin

pytestmark = pytest.mark.integration


def _sample(plugin: str, tmp_path: Path) -> tuple[Path, dict]:
    """Build distinct events with one document per bulk so progress is observable."""
    params = {"override_chunk_size": 1}
    if plugin == "win_evtx":
        return Path("samples/win_evtx/security.evtx").resolve(), params

    timestamp = "2026-01-01T00:00:00Z"
    path = tmp_path / f"cancel.{plugin}"
    params["mapping_parameters"] = {
        "mapping_id": "cancel",
        "mappings": {
            "cancel": {
                "event_code": "cancel",
                "fields": {
                    "timestamp": {"ecs": "@timestamp"},
                    "message": {"ecs": "message"},
                },
            }
        },
    }
    if plugin == "json":
        lines = [
            json.dumps({"timestamp": timestamp, "message": f"row-{i}"})
            for i in range(500)
        ]
    else:
        params["custom_parameters"] = {"regex": r"(?P<timestamp>\S+) (?P<message>.+)"}
        lines = [f"{timestamp} row-{i}" for i in range(500)]
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return path, params


async def _wait_for_progress(client: GulpClient, req_id: str) -> None:
    """Wait for a completed batch on the request's own websocket."""
    ws = await client.ensure_websocket()
    async with asyncio.timeout(30):
        async for message in ws:
            if message.type != WSMessageType.STATS_UPDATE or message.req_id != req_id:
                continue
            stats = message.data["obj"]
            assert stats["status"] == "ongoing", stats
            if stats["data"]["records_ingested"] > 0:
                return
    raise AssertionError("websocket closed before the first batch")


async def _final_counts(client: GulpClient, req_id: str) -> dict:
    """The cancel API sets time_finished before worker-side source finalization."""
    async with asyncio.timeout(30):
        while True:
            stats = await client.plugins.request_get(req_id)
            counts = stats["data"]
            if counts["source_processed"] == 1:
                assert stats["status"] == "canceled", stats
                assert counts["records_skipped"] == 0
                return counts
            await asyncio.sleep(0.05)


@pytest.mark.parametrize("plugin", ["json", "regex", "win_evtx"])
async def test_cancel_file_after_first_batch(
    plugin: str,
    tmp_path: Path,
    gulp_base_url: str,
    gulp_test_user: str,
    gulp_test_password: str,
) -> None:
    """Only a bulk already in flight may finish after cancellation is acknowledged."""
    path, params = _sample(plugin, tmp_path)
    async with GulpClient(gulp_base_url) as client:
        await client.auth.login(gulp_test_user, gulp_test_password)
        await client.ensure_websocket()
        operation = await client.operations.create(
            f"cancel_{plugin}_{uuid4().hex[:10]}"
        )
        try:
            result = await client.ingest.file(
                operation_id=operation.id,
                plugin_name=plugin,
                file_path=str(path),
                params={"plugin_params": params},
            )
            await _wait_for_progress(client, result.req_id)
            await client.plugins.request_cancel(result.req_id)
            ack = await client.plugins.request_get(result.req_id)
            counts = await _final_counts(client, result.req_id)
            ingested = counts["records_ingested"]
            assert 0 < ingested < 500
            assert ingested <= ack["data"]["records_ingested"] + 1
            assert counts["records_failed"] == 0
            preview = await client.queries.query_raw(
                operation.id,
                {"query": {"match_all": {}}},
                q_options={"preview_mode": True, "preview_mode_max_records": 1},
            )
            assert preview["data"]["total_hits"] == ingested
        finally:
            await client.operations.delete(operation.id)


@pytest.mark.parametrize("chunk_size", [1, None], ids=["flushed", "buffered"])
async def test_graylog_cancel_preserves_only_acknowledged_writes(
    graylog_origin: tuple, chunk_size: int | None
) -> None:
    """Cancel during the second search and check native IDs after finalization."""
    client, _, _, _, _, entered_pause, pause = graylog_origin
    params = _params()
    if chunk_size is None:
        params.pop("override_chunk_size")
    else:
        params["override_chunk_size"] = chunk_size
    operation = await client.operations.create(f"cancel_graylog_{uuid4().hex[:10]}")
    try:
        result = await client.queries.query_external(
            operation.id, "canceled", "query_graylog", params, q_options={"limit": 3}
        )
        await asyncio.wait_for(entered_pause.wait(), timeout=20)
        await client.plugins.request_cancel(result["req_id"])
        pause.set()
        counts = await _final_counts(client, result["req_id"])
        # The first simulated message has no application_name and fails mapping.
        expected = [_id(100_002), _id(100_003)] if chunk_size else []
        assert counts["records_ingested"] == len(expected)
        page = await client.queries.query_raw_paginate(
            operation.id, {"query": {"match_all": {}}}, {"limit": 10, "offset": 0}
        )
        assert sorted(doc["event.id"] for doc in page["docs"]) == expected
    finally:
        pause.set()
        await client.operations.delete(operation.id)
