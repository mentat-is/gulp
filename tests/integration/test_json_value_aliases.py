"""Ingest JSON with both an aliased field and extra data."""

import json
from pathlib import Path
from uuid import uuid4

import pytest
from gulp_sdk import GulpClient


@pytest.mark.integration
async def test_json_alias_with_unmapped_field(
    tmp_path: Path,
    gulp_base_url: str,
    gulp_test_user: str,
    gulp_test_password: str,
) -> None:
    """The audit event from the mapping guide must survive an extra port field."""
    record = {
        "time": "2026-01-01T00:00:00Z",
        "direction": "IN",
        "port": "443",
    }
    path = tmp_path / "audit.jsonl"
    path.write_text(json.dumps(record) + "\n", encoding="utf-8")
    mapping = {
        "fields": {
            "time": {"ecs": "@timestamp"},
            "direction": {"ecs": "network.direction"},
        },
        "value_aliases": {"network.direction": {"default": {"IN": "inbound"}}},
    }
    async with GulpClient(gulp_base_url) as client:
        await client.auth.login(gulp_test_user, gulp_test_password)
        op = await client.operations.create("alias_" + uuid4().hex[:12])
        try:
            result = await client.ingest.file(
                operation_id=op.id,
                plugin_name="json",
                file_path=str(path),
                params={
                    "plugin_params": {
                        "mapping_parameters": {
                            "mapping_id": "audit",
                            "mappings": {"audit": mapping},
                        }
                    }
                },
                wait=True,
            )
            assert result.status == "done"
            page = await client.queries.query_raw_paginate(
                op.id,
                {"query": {"match_all": {}}},
                {"fields": "*", "limit": 10, "offset": 0},
            )
            assert page["total_hits"] == 1
            doc = page["docs"][0]
            assert doc["network.direction"] == "inbound"
            assert doc["gulp.unmapped"]["port"] == "443"
        finally:
            await client.operations.delete(op.id)
