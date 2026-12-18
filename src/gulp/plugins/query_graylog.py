"""Import complete Graylog message records through its JSON Views Search API."""

import re
from copy import deepcopy
from datetime import UTC
from typing import Annotated, Any, override

import httpx
import orjson
from muty.jsend import JSendException
from pydantic import (
    AwareDatetime,
    BaseModel,
    Field,
    HttpUrl,
    SecretStr,
    ValidationError,
)
from sqlalchemy.ext.asyncio import AsyncSession

from gulp.api.collab.stats import (
    GulpRequestStats,
    RequestCanceledError,
    SourceCanceledError,
)
from gulp.api.collab_api import GulpCollab
from gulp.api.opensearch.structs import GulpDocument, GulpQueryParameters
from gulp.config import GulpConfig
from gulp.plugin import GulpPluginBase, GulpPluginType
from gulp.plugins.extension.__shared_object import Plugin as SharedObjectPlugin
from gulp.structs import GulpPluginCustomParameter, GulpPluginParameters

_CONFIGURATION_ID = "graylog_configuration"
_CONFIGURATION_TYPE = "plugin_configuration"
_MESSAGE_ID = "gl2_message_id"
_ULID = re.compile(r"[0-7][0-9A-HJKMNP-TV-Z]{25}")
_STREAM_ID = re.compile(r"[a-fA-F0-9]{24}")
_DEFAULTS = {
    "api_base_url": ("str", None, True, False),
    "api_token": ("str", None, True, True),
    "verify_tls": ("bool", True, False, False),
    "timeout_seconds": ("int", 90, False, False),
}


class GraylogError(JSendException):
    """Describe an upstream failure without including response bodies or credentials."""

    def __init__(self, message: str, status_code: int = 502) -> None:
        super().__init__(message, status_code=status_code)


class GraylogConfig(BaseModel):
    """Validate server-managed settings for one Graylog connection."""

    api_base_url: HttpUrl
    api_token: SecretStr
    verify_tls: bool = True
    timeout_seconds: Annotated[int, Field(gt=0)] = 90

    def client(self) -> httpx.AsyncClient:
        """Create a client limited to the configured API base URL."""
        return httpx.AsyncClient(
            base_url=str(self.api_base_url).rstrip("/") + "/",
            auth=(self.api_token.get_secret_value(), "token"),
            verify=self.verify_tls,
            timeout=self.timeout_seconds,
            follow_redirects=False,
            headers={"Accept": "application/json", "X-Requested-By": "gULP"},
        )


class TimeRange(BaseModel):
    """Represent the required absolute interval for a Graylog query."""

    start: AwareDatetime = Field(alias="from")
    end: AwareDatetime = Field(alias="to")

    def as_graylog(self) -> dict[str, str]:
        """Return Graylog's absolute time range with UTC millisecond precision."""
        if self.start >= self.end:
            raise ValueError("Graylog timerange.from must be earlier than timerange.to")
        dates = {
            key: value.astimezone(UTC)
            .isoformat(timespec="milliseconds")
            .replace("+00:00", "Z")
            for key, value in (("from", self.start), ("to", self.end))
        }
        if dates["from"] == dates["to"]:
            raise ValueError("Graylog timerange must span at least one millisecond")
        return {"type": "absolute", **dates}


async def _json_request(
    client: httpx.AsyncClient, method: str, path: str, **kwargs: Any
) -> dict:
    """Read one JSON response and map transport errors to safe messages."""
    try:
        response = await client.request(method, path, **kwargs)
    except httpx.TimeoutException:
        raise GraylogError("Graylog request timed out", 504) from None
    except httpx.RequestError:
        raise GraylogError("Could not reach Graylog") from None
    if response.status_code in (401, 403):
        raise GraylogError(
            "Graylog rejected the configured token or denied access", 403
        )
    if response.status_code in (400, 422):
        raise GraylogError("Graylog rejected the search parameters or query", 422)
    if not response.is_success:
        raise GraylogError(f"Graylog API returned HTTP {response.status_code}")
    try:
        body = response.json()
    except ValueError:
        raise GraylogError("Invalid JSON response from Graylog") from None
    if not isinstance(body, dict):
        raise GraylogError("Unexpected JSON response from Graylog")
    return body


def _message_id(hit: dict) -> str:
    """Require the sortable native Graylog message identifier."""
    message_id = hit["message"].get(_MESSAGE_ID)
    if not isinstance(message_id, str) or not _ULID.fullmatch(message_id):
        raise GraylogError("Graylog message does not have a valid gl2_message_id")
    return message_id


def _stream_filter(parameters: dict) -> dict | None:
    """Validate the scope before plugin defaults can replace an explicit null."""
    if "stream_id" in parameters:
        raise ValueError("Replace stream_id with a list of stream_ids")
    ids = parameters.get("stream_ids", [])
    if not isinstance(ids, list) or any(
        not isinstance(value, str) or not _STREAM_ID.fullmatch(value) for value in ids
    ):
        raise ValueError("Graylog stream_ids must be a list of valid stream IDs")
    filters = [
        {"type": "stream", "id": value}
        for value in dict.fromkeys(value.lower() for value in ids)
    ]
    if not filters:
        return None
    if len(filters) == 1:
        return filters[0]
    return {"type": "or", "filters": filters}


def _distinct_page(
    hits: list[dict], cursor: str | None, upper: str | None
) -> tuple[list[dict], str]:
    """Validate a nonempty sorted page and keep one copy per native ID."""
    distinct = []
    previous = None
    for hit in hits:
        current = _message_id(hit)
        if (
            (upper is not None and current > upper)
            or (cursor is not None and current <= cursor)
            or (previous is not None and current < previous)
        ):
            raise GraylogError("Graylog returned an invalid or repeated cursor")
        if current != previous:
            distinct.append(hit)
        previous = current
    if previous is None:
        raise GraylogError("Cannot advance a Graylog cursor on an empty page")
    return distinct, previous


async def _search(
    client: httpx.AsyncClient,
    query: str,
    stream_filter: dict | None,
    timerange: dict[str, str],
    limit: int,
    order: str = "ASC",
) -> tuple[list[dict], int]:
    """Run one bounded Views Search request and return raw messages and hits."""
    body = {
        "queries": [
            {
                "id": "logs",
                "timerange": timerange,
                **({"filter": stream_filter} if stream_filter else {}),
                "query": {"type": "elasticsearch", "query_string": query},
                "search_types": [
                    {
                        "id": "messages",
                        "type": "messages",
                        "limit": limit,
                        "offset": 0,
                        "sort": [{"field": _MESSAGE_ID, "order": order}],
                    }
                ],
            }
        ],
    }
    result = await _json_request(client, "POST", "views/search/sync", json=body)
    try:
        execution = result["execution"]
        if result.get("errors") or execution["cancelled"] or not execution["done"]:
            raise GraylogError("Graylog failed to complete the search", 422)
        query_result = result["results"]["logs"]
        if execution["completed_exceptionally"] or query_result.get("errors"):
            raise GraylogError("Graylog failed to complete the search", 422)
        messages = query_result["search_types"]["messages"]
        hits, total = messages["messages"], messages["total_results"]
        if (
            not isinstance(hits, list)
            or len(hits) > limit
            or type(total) is not int
            or total < len(hits)
            or any(
                not isinstance(hit, dict)
                or not isinstance(hit.get("message"), dict)
                or not isinstance(hit.get("index"), str)
                for hit in hits
            )
        ):
            raise ValueError
        return hits, total
    except (KeyError, TypeError, ValueError):
        if result.get("errors"):
            raise GraylogError(
                "Graylog rejected the search or could not access the stream", 422
            ) from None
        raise GraylogError("Incomplete or unexpected Graylog search response") from None


class Plugin(GulpPluginBase):
    """Query accessible Graylog streams and ingest results using a GULP mapping."""

    @override
    def type(self) -> GulpPluginType:
        """Classify this plugin as an external query."""
        return GulpPluginType.EXTERNAL

    @override
    def display_name(self) -> str:
        """Return the user-facing name."""
        return "Graylog"

    @override
    def desc(self) -> str:
        """Describe the data this plugin imports."""
        return "Import Graylog messages from all accessible streams or a selection."

    @override
    def version(self) -> str:
        """Return the plugin version."""
        return "2.0.0"

    @override
    def depends_on(self) -> list[str]:
        """Require the shared object extension."""
        return ["__shared_object"]

    @override
    def data(self) -> dict[str, str]:
        """Request the total limit editor in Query External."""
        return {"query_options_mode": "total_limit"}

    @override
    def custom_parameters(self) -> list[GulpPluginCustomParameter]:
        """Expose plain fields for API users and the generic form."""
        return [
            GulpPluginCustomParameter(
                name="stream_ids",
                type="list",
                default_value=[],
                desc="Graylog stream IDs. Leave empty for all accessible streams.",
            ),
            GulpPluginCustomParameter(
                name="timerange",
                type="dict",
                required=True,
                desc="Absolute ISO 8601 interval with timezone (from, to).",
                example={"from": "2026-01-01T00:00:00Z", "to": "2026-01-02T00:00:00Z"},
            ),
        ]

    async def seed_configuration(self) -> None:
        """Create the private default configuration once at extension startup."""
        shared_object = SharedObjectPlugin.GulpSharedObject
        async with GulpCollab.get_instance().session() as sess:
            if await shared_object.get_by_id(
                sess, _CONFIGURATION_ID, throw_if_not_found=False
            ):
                return
            await shared_object.create_internal(
                sess,
                user_id="admin",
                obj_id=_CONFIGURATION_ID,
                name="Graylog configuration",
                obj_type=_CONFIGURATION_TYPE,
                private=True,
                on_conflict="do_nothing",
                obj={
                    "plugin": "query_graylog",
                    "default": True,
                    "configuration": [
                        {
                            "name": name,
                            "type": kind,
                            "default_value": value,
                            "required": required,
                            "is_secret": secret,
                            "location": "query",
                        }
                        for name, (kind, value, required, secret) in _DEFAULTS.items()
                    ],
                },
            )

    async def _configuration(self) -> GraylogConfig:
        """Load a fresh settings snapshot without keeping a DB session open over HTTP."""
        async with GulpCollab.get_instance().session() as sess:
            stored = await SharedObjectPlugin.GulpSharedObject.get_by_id(
                sess,
                _CONFIGURATION_ID,
                throw_if_not_found=False,
            )
            if (
                stored is None
                or stored.obj_type != _CONFIGURATION_TYPE
                or stored.user_id != "admin"
                or not stored.is_private()
                or not isinstance(stored.obj, dict)
                or stored.obj.get("plugin") != "query_graylog"
            ):
                raise GraylogError(
                    "Graylog configuration is missing or is not private to admin", 503
                )
            obj = deepcopy(stored.obj)

        try:
            values = {
                entry["name"]: entry["default_value"]
                for entry in obj["configuration"]
                if entry["name"] in _DEFAULTS
            }
            settings = GraylogConfig.model_validate(values)
        except (KeyError, TypeError, ValidationError):
            raise GraylogError(
                "Set the Graylog API URL and access token in Plugin Configurations", 503
            ) from None
        url = settings.api_base_url
        if url.username or url.password or url.query or url.fragment:
            raise GraylogError(
                "Graylog API URL cannot include credentials, a query or a fragment", 503
            )
        if not settings.api_token.get_secret_value().strip():
            raise GraylogError(
                "Set the Graylog access token in Plugin Configurations", 503
            )
        return settings

    async def list_streams(self, page: int, per_page: int, query: str) -> dict:
        """Return one page of streams readable using the configured Graylog token."""
        settings = await self._configuration()
        async with settings.client() as client:
            response = await _json_request(
                client,
                "GET",
                "streams/paginated",
                params={
                    "page": page,
                    "per_page": per_page,
                    "query": query,
                    "sort": "title",
                    "order": "asc",
                },
            )
        try:
            total = response["pagination"]["total"]
            if (
                type(total) is not int
                or total < 0
                or not isinstance(response["elements"], list)
            ):
                raise ValueError
            streams = [
                {
                    "id": row["id"],
                    "title": row["title"],
                    "description": row.get("description") or "",
                    "disabled": row.get("disabled", False),
                }
                for row in response["elements"]
            ]
            if any(
                not isinstance(stream["id"], str)
                or not isinstance(stream["title"], str)
                for stream in streams
            ):
                raise ValueError
        except (KeyError, TypeError, AttributeError, ValueError):
            raise GraylogError("Unexpected Graylog stream list response") from None
        return {"streams": streams, "page": page, "per_page": per_page, "total": total}

    def _routing_fields(self) -> tuple[str, str]:
        """Resolve the context and source fields declared by the selected mapping."""
        mapping = self.selected_mapping()
        fields = {}
        for role in ("context", "source"):
            matching = [
                key
                for key, field in mapping.fields.items()
                if field.is_gulp_type in (f"{role}_name", f"{role}_id")
                and key not in mapping.exclude
                and (not mapping.include or key in mapping.include)
            ]
            if len(matching) != 1:
                raise ValueError(
                    f"Graylog mapping must select exactly one {role} field"
                )
            fields[role] = matching[0]
        return fields["context"], fields["source"]

    @override
    async def _record_to_gulp_document(
        self, record: dict, record_idx: int, **kwargs: Any
    ) -> GulpDocument:
        """Convert a JSON message and resolve context before nested source."""
        message = record["message"]
        context_key, source_key = kwargs["routing_fields"]
        for key in (context_key, source_key):
            if not isinstance(message.get(key), str) or not message[key].strip():
                raise ValueError(
                    f"Graylog record lacks a non-empty routing field {key!r}"
                )

        mapped: dict = {}
        for key, value in message.items():
            if key not in (context_key, source_key):
                mapped.update(await self._process_key(key, value, mapped))
        mapped.update(
            await self._process_key(context_key, message[context_key], mapped)
        )
        mapped.update(await self._process_key(source_key, message[source_key], mapped))
        if not mapped.get("gulp.context_id") or not mapped.get("gulp.source_id"):
            raise ValueError("Graylog mapping could not resolve context and source")
        if not self._preview_mode and not self._context_id:
            self._context_id = mapped["gulp.context_id"]
            self._source_id = mapped["gulp.source_id"]
        # The original JSON preserves all the native values even if ECS mapping transforms them.
        mapped.pop("event_original", None)
        mapped.pop("event.original", None)
        mapped.pop("operation_id", None)
        mapped.pop("gulp.operation_id", None)
        mapped.pop("event_sequence", None)
        mapped.pop("event.sequence", None)
        return GulpDocument(
            self,
            operation_id=self._operation_id,
            event_original=orjson.dumps(record, option=orjson.OPT_SORT_KEYS).decode(),
            event_sequence=record_idx,
            **mapped,
        )

    async def _check_canceled(self) -> None:
        """Release the stats transaction before making any upstream request."""
        if not self._preview_mode:
            self._req_canceled = await GulpRequestStats.is_canceled(
                self._sess, self._req_id
            )
            await self._sess.commit()
            if self._req_canceled:
                raise RequestCanceledError(f"request {self._req_id} canceled")

    @override
    async def query_external(
        self,
        sess: AsyncSession,
        stats: GulpRequestStats,
        user_id: str,
        req_id: str,
        ws_id: str,
        operation_id: str,
        q: Any,
        index: str,
        plugin_params: GulpPluginParameters,
        q_options: GulpQueryParameters | None = None,
        **kwargs: Any,
    ) -> tuple[int, int] | tuple[int, list[dict]]:
        """Fetch, map and ingest Graylog messages in bounded JSON batches."""
        q_options = q_options or GulpQueryParameters()
        plugin_params = (plugin_params or GulpPluginParameters()).model_copy(deep=True)
        plugin_params.preview_mode = q_options.preview_mode
        if q_options.preview_mode:
            if q_options.preview_mode_max_records < 1:
                raise ValueError("Graylog preview requires a positive record limit")
            plugin_params.preview_mode_max_records = q_options.preview_mode_max_records
        # Keep the request attached so the normal finalizer reports validation failures.
        self._stats, self._sess = stats, sess
        self._user_id, self._req_id, self._ws_id = user_id, req_id, ws_id
        self._operation_id, self._index = operation_id, index

        mapping = plugin_params.mapping_parameters
        if (
            not mapping
            or not mapping.mapping_id
            or not (mapping.mapping_file or mapping.mappings)
        ):
            raise ValueError(
                "Graylog requires an explicit mapping_id and mapping_file or mappings"
            )
        files = [mapping.mapping_file] if mapping.mapping_file else []
        files.extend(filename for filename, _ in mapping.additional_mapping_files)
        if any(
            "/" in filename or "\\" in filename or not filename.endswith(".json")
            for filename in files
        ):
            raise ValueError(
                "Graylog mapping files must be named JSON files in the GULP mapping directory"
            )
        if not isinstance(q, str) or not q.strip():
            raise ValueError("Graylog requires a non-empty query string")
        if q_options.total_limit < 0:
            raise ValueError("Graylog total_limit cannot be negative")

        stream_filter = _stream_filter(plugin_params.custom_parameters)
        await super().query_external(
            sess,
            stats,
            user_id,
            req_id,
            ws_id,
            operation_id,
            q,
            index,
            plugin_params,
            q_options,
            **kwargs,
        )
        if mapping.mapping_id not in self._mappings:
            raise ValueError("Graylog mapping_id was not found")
        routing_fields = self._routing_fields()
        timerange = TimeRange.model_validate(
            self._plugin_params.custom_parameters.get("timerange")
        ).as_graylog()
        query = q.strip()
        settings = await self._configuration()
        limit = q_options.total_limit
        if self._preview_mode:
            limit = min(
                limit or q_options.preview_mode_max_records,
                q_options.preview_mode_max_records,
            )
        processed = 0
        failure_threshold = GulpConfig.get_instance().ingestion_evt_failure_threshold()

        async with settings.client() as client:
            await self._check_canceled()
            cursor = upper = None
            total = 0
            if not self._preview_mode:
                # Bound the import before writing, even if new messages keep arriving.
                tail, total = await _search(
                    client, query, stream_filter, timerange, 1, "DESC"
                )
                if not tail:
                    return 0, 0
                upper = _message_id(tail[0])
                await self._check_canceled()
                missing, _ = await _search(
                    client,
                    f"({query}) AND NOT _exists_:{_MESSAGE_ID}",
                    stream_filter,
                    timerange,
                    1,
                )
                if missing:
                    raise GraylogError(
                        "Matching Graylog records are missing gl2_message_id"
                    )

            while not limit or processed < limit:
                await self._check_canceled()
                size = (
                    min(q_options.limit, limit - processed)
                    if limit
                    else q_options.limit
                )
                page_query = query
                if cursor or upper:
                    # An exclusive lower bound skips any remaining copies of the last ID.
                    lower = f"{{{cursor}" if cursor else "[*"
                    page_query = (
                        f"({query}) AND {_MESSAGE_ID}:{lower} TO {upper or '*'}]"
                    )
                hits, page_total = await _search(
                    client, page_query, stream_filter, timerange, size
                )
                if self._preview_mode and cursor is None:
                    total = page_total
                if not hits:
                    break
                await self._check_canceled()
                distinct, cursor = _distinct_page(hits, cursor, upper)
                for hit in distinct:
                    keep_going = await self.process_record(
                        hit, processed, routing_fields=routing_fields
                    )
                    processed += 1
                    if self._preview_mode:
                        if not keep_going:
                            return total, self.preview_chunk()
                    elif 0 < failure_threshold <= self._records_failed_total:
                        raise SourceCanceledError(
                            "Graylog record failure threshold reached"
                        )
                if cursor == upper or (self._preview_mode and len(hits) == page_total):
                    break

        if self._preview_mode:
            return total, self.preview_chunk()
        if cursor != upper and (not limit or processed < limit):
            raise GraylogError(
                "Graylog search ended before reaching its initial cursor bound"
            )
        return self._records_processed_total, total
