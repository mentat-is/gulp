"""Verify the Graylog plugin through GULP with a simulated HTTP origin."""

import asyncio
import base64
import json
import os
import re
from collections import Counter
from copy import deepcopy
from pathlib import Path
from uuid import uuid4

import httpx
import pytest
from aiohttp import web
from gulp_sdk import GulpClient

from gulp.config import GulpConfig
from gulp.plugin import GulpPluginBase

_STREAM = "6a0000000000000000000042"
_SECOND = "6a0000000000000000000043"
_TIMESTAMP = "2026-01-02T03:04:05.001Z"
_COUNT = 10_083
_TOKEN = "simulated-graylog-token"
_RANGE = {"from": "2026-01-01T00:00:00Z", "to": "2026-01-03T00:00:00Z"}
_SEARCH_ID = re.compile(r"gl2_message_id:(\[\*|\{\w+) TO (\w+|\*)\]$")
_DIGITS = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"


@pytest.mark.integration
def test_graylog_core_distribution(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Resolve the query, extension and mapping without any installed add-ons."""
    monkeypatch.setenv("GULP_WORKING_DIR", str(tmp_path))
    monkeypatch.setattr(GulpConfig, "_instance", None)
    config = GulpConfig.get_instance()
    plugins = Path(config.path_plugins_default())
    query = GulpPluginBase.path_from_plugin("query_graylog")
    extension = GulpPluginBase.path_from_plugin("graylog_connection", is_extension=True)
    assert Path(query) == plugins / "query_graylog.py"
    assert Path(extension) == plugins / "extension/graylog_connection.py"
    mapping = Path(config.build_mapping_file_path("query_graylog.json"))
    assert mapping == Path(config.path_mapping_files_default()) / mapping.name
    content = json.loads(mapping.read_text(encoding="utf-8"))
    assert Path(query).name in content["metadata"]["plugin"]
    assert content["mappings"]["default"]["fields"]["gl2_message_id"]["ecs"] == "event.id"


def _id(number: int) -> str:
    """Encode the integer in Graylog ULID's sortable Crockford alphabet."""
    return (
        "01KE6STVG9"
        + "0" * 12
        + "".join(_DIGITS[(number >> shift) & 31] for shift in range(15, -1, -5))
    )


def _hit(number: int, start: int = 0) -> dict:
    """Return one message as a Views Search result."""
    message = {
        "application_name": "auth" if number % 2 else "mail",
        "source": "other-host" if number % 3 else "test-host",
        "gl2_message_id": _id(start + number),
        "timestamp": _TIMESTAMP,
        "message": "Réseau\nmessage",
        "network_flags": [False, True],
        "packets": 74,
        "value": None,
        "client": {"enabled": False, "port": 53},
        "machine": "custom-host",
        "subsystem": "custom-service",
    }
    if number == 1:
        del message["application_name"]
        del message["subsystem"]
    return {"index": "example_0", "message": message}


def _response(hits: list[dict], count: int) -> web.Response:
    """Serialize a representative common Graylog Views response."""
    return web.json_response(
        {
            "execution": {
                "done": True,
                "cancelled": False,
                "completed_exceptionally": False,
            },
            "results": {
                "logs": {
                    "search_types": {
                        "messages": {"messages": hits, "total_results": count}
                    }
                }
            },
        }
    )


@pytest.fixture
async def graylog(gulp_base_url, gulp_test_user, gulp_test_password):
    """Run a local mock Graylog, with settings saved through the real GULP API."""
    operation_id = os.getenv("GULP_GRAYLOG_TEST_OPERATION")
    if not operation_id:
        pytest.skip("set GULP_GRAYLOG_TEST_OPERATION to a dedicated test operation")
    calls = Counter()
    seen = []
    errors = []
    pause = asyncio.Event()
    entered_pause = asyncio.Event()

    def authorize(request: web.Request) -> bool:
        encoded = base64.b64encode(f"{_TOKEN}:token".encode()).decode()
        assert request.headers["Accept"] == "application/json"
        assert request.headers["X-Requested-By"] == "gULP"
        return request.headers.get("Authorization") == f"Basic {encoded}"

    async def streams(request: web.Request) -> web.Response:
        calls["streams"] += 1
        if not authorize(request):
            return web.Response(status=401)
        assert request.query["query"] in {"", "Test", "delay"}
        if request.query["query"] == "delay":
            await pause.wait()
        assert request.query["page"] in {"1", "2"}
        rows = [{"id": _STREAM, "title": "Test stream", "disabled": True}]
        return web.json_response(
            {"elements": rows, "pagination": {"total": 1}, "total": 80}
        )

    async def messages(request: web.Request) -> web.Response:
        calls["messages"] += 1
        if not authorize(request):
            return web.Response(status=403)
        wire = (await request.json())["queries"][0]
        query = wire["query"]["query_string"]
        if "global" in query:
            assert "filter" not in wire
        elif "multi" in query:
            assert wire["filter"] == {
                "type": "or",
                "filters": [{"type": "stream", "id": s} for s in (_STREAM, _SECOND)],
            }
        else:
            assert wire["filter"] == {"type": "stream", "id": _STREAM}
        assert wire["query"]["type"] == "elasticsearch"
        assert wire["timerange"] == {
            "type": "absolute",
            "from": "2026-01-01T00:00:00.000Z",
            "to": "2026-01-03T00:00:00.000Z",
        }
        options = wire["search_types"][0]
        assert "fields" not in options
        assert options["offset"] == 0
        assert options["sort"][0]["field"] == "gl2_message_id"
        start = next(
            (
                20_000 * (i + 1)
                for i, name in enumerate(
                    (
                        "partial",
                        "repeat",
                        "missingId",
                        "bounded",
                        "canceled",
                        "global",
                        "multi",
                    )
                )
                if name in query
            ),
            0,
        )
        if query.startswith("bad"):
            return web.json_response(
                {"errors": [{"description": "sensitive upstream body"}]}
            )
        if query == "empty":
            return _response([], 0)
        if "NOT _exists_:" in query:
            return (
                _response([{"index": "example_0", "message": {"message": "no ID"}}], 1)
                if "missingId" in query
                else _response([], 0)
            )
        if "global" in query or "multi" in query:
            # One duplicate inside the page, another across its boundary (limit=3).
            rows = [
                {**_hit(n, start), "index": f"example_{index}"}
                for n in range(2, 8)
                for index in range(2)
            ]
            if options["sort"][0]["order"] == "DESC":
                return _response(rows[-1:], len(rows))
            match = _SEARCH_ID.search(query)
            if match:
                lower, upper = match.groups()
                assert upper in {"*", _id(start + 7)}
                if lower != "[*":
                    rows = [
                        r for r in rows if r["message"]["gl2_message_id"] > lower[1:]
                    ]
            page = rows[: options["limit"]]
            seen.extend(r["message"]["gl2_message_id"] for r in page)
            return _response(page, len(rows))
        count = _COUNT if "bulk" in query else 8
        if options["sort"][0]["order"] == "DESC":
            return _response([_hit(count, start)], count)
        match = _SEARCH_ID.search(query)
        limit = options["limit"]
        if not match:
            return _response([_hit(n) for n in range(1, min(count, limit) + 1)], count)
        lower, upper = match.groups()
        assert upper == _id(start + count)
        assert limit <= 1000
        first = (
            1
            if lower == "[*"
            else next(n + 1 for n in range(1, count + 1) if _id(start + n) == lower[1:])
        )
        if "partial" in query and first > 1:
            return web.Response(status=503, text="sensitive upstream content")
        if "repeat" in query and first > 1:
            return _response([_hit(first - 1, start)], count - first + 1)
        if "canceled" in query and first > 1:
            entered_pause.set()
            await asyncio.wait_for(pause.wait(), timeout=20)
        numbers = range(first, min(first + limit, count + 1))
        if "bulk" in query:
            seen.extend(numbers)
        return _response([_hit(n, start) for n in numbers], count - first + 1)

    @web.middleware
    async def validate(request: web.Request, handler):
        try:
            return await handler(request)
        except Exception as exc:
            errors.append(exc)
            raise

    app = web.Application(middlewares=[validate])
    app.router.add_get("/graylog/api/streams/paginated", streams)
    app.router.add_post("/graylog/api/views/search/sync", messages)
    runner = web.AppRunner(app)
    await runner.setup()
    try:
        site = web.TCPSite(runner, "127.0.0.1", 0)
        await site.start()
        origin = f"http://127.0.0.1:{runner.addresses[0][1]}/graylog/api"
        async with GulpClient(gulp_base_url, timeout=12) as client:
            await client.auth.login(gulp_test_user, gulp_test_password)
            await client.ensure_websocket()
            config = (
                await client._request(
                    "GET",
                    "/shared_object_get_by_id",
                    params={"obj_id": "graylog_configuration"},
                )
            )["data"]
            assert config["obj_type"] == "plugin_configuration"
            assert config["granted_user_ids"] == ["admin"]
            saved = config["obj"]

            async def configure(token: str, timeout: int = 90) -> None:
                obj = deepcopy(saved)
                for entry in obj["configuration"]:
                    if entry["name"] == "api_base_url":
                        entry["default_value"] = origin
                    if entry["name"] == "api_token":
                        entry["default_value"] = token
                    if entry["name"] == "timeout_seconds":
                        entry["default_value"] = timeout
                await client._request(
                    "PATCH",
                    "/shared_object_update",
                    params={"obj_id": "graylog_configuration"},
                    json={"obj": obj},
                )

            await configure(_TOKEN)
            try:
                yield client, operation_id, calls, seen, configure, entered_pause, pause
            finally:
                pause.set()
                await client._request(
                    "PATCH",
                    "/shared_object_update",
                    params={"obj_id": "graylog_configuration"},
                    json={"obj": saved},
                )
    finally:
        await runner.cleanup()
    assert not errors


def _params() -> dict:
    """Build the same request parameters as the dedicated form."""
    return {
        "custom_parameters": {"stream_ids": [_STREAM], "timerange": _RANGE},
        "mapping_parameters": {
            "mapping_file": "query_graylog.json",
            "mapping_id": "default",
        },
        "override_chunk_size": 500,
    }


@pytest.mark.integration
async def test_graylog_discovery_and_preview(graylog, gulp_base_url):
    client, operation, calls, _, configure, _, _ = graylog
    plugins = await client.plugins.list()
    plugin = next(
        entry
        for entry in plugins
        if entry["filename"].rsplit(".", 1)[0] == "query_graylog"
    )
    assert plugin["data"]["query_options_mode"] == "total_limit"

    async with httpx.AsyncClient(base_url=gulp_base_url) as http:
        assert (
            await http.get("/graylog/streams", params={"operation_id": operation})
        ).status_code >= 400
        assert calls["streams"] == 0
        response = await http.get(
            "/graylog/streams",
            headers={"token": client.token},
            params={"operation_id": operation, "query": "Test"},
        )
        assert response.status_code == 200, response.text
        assert response.json()["data"] == {
            "page": 1,
            "per_page": 50,
            "total": 1,
            "streams": [
                {
                    "id": _STREAM,
                    "title": "Test stream",
                    "description": "",
                    "disabled": True,
                }
            ],
        }
        await configure("expired")
        denied = await http.get(
            "/graylog/streams",
            headers={"token": client.token},
            params={"operation_id": operation},
        )
        assert denied.status_code == 403
        assert "expired" not in denied.text
        await configure(_TOKEN, timeout=1)
        timed_out = await http.get(
            "/graylog/streams",
            headers={"token": client.token},
            params={"operation_id": operation, "query": "delay"},
        )
        assert timed_out.status_code == 504
        await configure(_TOKEN)

        async def preview(query: str, params: dict) -> httpx.Response:
            return await http.post(
                "/query_external",
                headers={"token": client.token},
                params={
                    "operation_id": operation,
                    "plugin": "query_graylog",
                    "ws_id": client.ws_id,
                },
                json={
                    "q": query,
                    "plugin_params": params,
                    "q_options": {"preview_mode": True, "preview_mode_max_records": 3},
                },
            )

        missing = _params()
        missing.pop("mapping_parameters")
        before = calls["messages"]
        assert (await preview("*", missing)).status_code == 400
        invalid = _params()
        invalid["mapping_parameters"]["mapping_id"] = "missing"
        assert (await preview("*", invalid)).status_code >= 400
        for value in (None, _STREAM, [""], [123], [_STREAM, "invalid"]):
            invalid = _params()
            invalid["custom_parameters"]["stream_ids"] = value
            assert (await preview("*", invalid)).status_code >= 400
        legacy = _params()
        legacy["custom_parameters"].pop("stream_ids")
        legacy["custom_parameters"]["stream_id"] = _STREAM
        assert (await preview("*", legacy)).status_code >= 400
        assert calls["messages"] == before
        error = await preview("bad", _params())
        assert error.status_code == 422
        assert "sensitive upstream body" not in error.text
        assert (await preview("empty", _params())).json()["data"]["docs"] == []

        contexts_before = await client.operations.context_list(operation)
        result = await preview("*", _params())
        assert result.status_code == 200, result.text
        docs = result.json()["data"]["docs"]
        assert [doc["event.id"] for doc in docs] == [_id(2), _id(3)]
        assert docs[0]["gulp.context_id"] == docs[0]["gulp.source_id"] == "preview"
        assert docs[0]["service.name"] == "mail"
        assert docs[0]["@timestamp"].startswith(_TIMESTAMP.removesuffix("Z"))
        assert json.loads(docs[0]["event.original"]) == _hit(2)
        assert await client.operations.context_list(operation) == contexts_before


@pytest.mark.integration
async def test_graylog_import_beyond_search_window(graylog):
    client, operation, _, seen, _, _, _ = graylog
    result = await client.queries.query_external(
        operation, "bulk", "query_graylog", _params(), wait=True, timeout=120
    )
    assert result["status"] == "done", result
    assert result["data"]["records_ingested"] == _COUNT - 1
    assert result["data"]["records_failed"] == 1
    assert seen == list(range(1, _COUNT + 1))
    last = await client.queries.query_raw_paginate(
        operation,
        {"query": {"term": {"event.id": _id(_COUNT)}}},
        {"limit": 1, "offset": 0},
    )
    assert last["docs"][0]["event.id"] == _id(_COUNT)
    contexts = await client.operations.context_list(operation)
    assert {"test-host", "other-host"} <= {context["name"] for context in contexts}


@pytest.mark.integration
@pytest.mark.parametrize(
    "query,limit,expected,ingested",
    [
        ("partial", 0, "failed", 2),
        ("repeat", 0, "failed", 2),
        ("missingId", 0, "failed", 0),
        ("bounded", 3, "done", 2),
    ],
)
async def test_graylog_partial_and_limited(graylog, query, limit, expected, ingested):
    client, operation, _, _, _, _, _ = graylog
    params = _params()
    # Use customer-supplied fields rather than the standard Graylog routing.
    params["mapping_parameters"] = {
        "mapping_id": "custom",
        "mappings": {
            "custom": {
                "fields": {
                    "machine": {"is_gulp_type": "context_name"},
                    "subsystem": {"is_gulp_type": "source_name"},
                    "timestamp": {"ecs": "@timestamp", "is_timestamp": "generic"},
                    "message": {"ecs": "message"},
                    "gl2_message_id": {"ecs": "event.id"},
                }
            }
        },
    }
    params["override_chunk_size"] = 1
    result = await client.queries.query_external(
        operation,
        query,
        "query_graylog",
        params,
        q_options={"limit": 3, "total_limit": limit},
        req_id=str(uuid4()),
        wait=True,
        timeout=25,
    )
    assert result["status"] == expected, result
    assert result["data"]["records_ingested"] == ingested
    if ingested:
        contexts = await client.operations.context_list(operation)
        assert "custom-host" in {context["name"] for context in contexts}


@pytest.mark.integration
async def test_graylog_cancellation_between_pages(graylog):
    client, operation, _, _, _, entered_pause, pause = graylog
    params = _params()
    # Persist the completed page so the cancellation assertion can distinguish it
    # from records returned by Graylog after the request was canceled.
    params["override_chunk_size"] = 1
    result = await client.queries.query_external(
        operation, "canceled", "query_graylog", params, q_options={"limit": 3}
    )
    assert result["status"] == "pending"
    await asyncio.wait_for(entered_pause.wait(), timeout=20)
    request_id = result["req_id"]
    await client.plugins.request_cancel(request_id)
    pause.set()
    for _ in range(20):
        stats = await client.plugins.request_get(request_id)
        if stats["status"] == "canceled" and stats.get("time_finished", 0) > 0:
            break
        await asyncio.sleep(0.25)
    assert stats["status"] == "canceled"
    assert stats["data"]["records_ingested"] == 2


@pytest.mark.integration
@pytest.mark.parametrize(
    "scope,ids,start,limit",
    [
        ("global", [], 120_000, 0),
        ("multi", [_STREAM, _SECOND, _STREAM], 140_000, 4),
    ],
)
async def test_graylog_scope_and_copies(graylog, scope, ids, start, limit):
    """Preview and import across indexes, counting distinct native IDs."""
    client, operation, _, seen, *_ = graylog
    params = _params()
    params["custom_parameters"]["stream_ids"] = ids
    query = f'source:"{scope}" AND (level:4 OR level:5)'
    preview = await client.queries.query_external(
        operation,
        query,
        "query_graylog",
        params,
        q_options={"preview_mode": True, "preview_mode_max_records": 3},
    )
    docs = preview["data"]["docs"]
    assert [doc["event.id"] for doc in docs] == [_id(start + n) for n in range(2, 5)]
    assert all(
        json.loads(doc["event.original"])["index"] == "example_0" for doc in docs
    )
    assert len(seen) > len(docs)
    seen.clear()
    result = await client.queries.query_external(
        operation,
        query,
        "query_graylog",
        params,
        q_options={"limit": 3, "total_limit": limit},
        wait=True,
        timeout=25,
    )
    assert result["status"] == "done", result
    assert result["data"]["records_ingested"] == (limit or 6)
    assert result["data"]["records_failed"] == 0
    assert list(dict.fromkeys(seen)) == [
        _id(start + n) for n in range(2, 2 + (limit or 6))
    ]
