"""
API Routes for Ingestion Operations in the Gulp Framework

This module defines FastAPI routes that handle various ingestion operations:
- Single file ingestion (`ingest_file_handler`)
- Raw document ingestion (`ingest_raw_handler`)

Each handler implements a different ingestion strategy:
- File ingestion processes individual files through specified plugins
- Raw ingestion processes pre-structured document chunks

All handlers support resumable uploads, progress tracking via websocket,
and preview mode for testing without persistence.

"""

import asyncio
import bz2
import gzip
import lzma
import os
import shutil
import tempfile
import zipfile
from copy import deepcopy
from typing import Annotated, Any, Optional

import muty.file
import muty.pydantic
import muty.string
import orjson
from fastapi import APIRouter, Body, Depends, Query, Request
from fastapi.responses import JSONResponse
from muty.jsend import JSendException, JSendResponse
from muty.log import MutyLogger
from muty.pydantic import autogenerate_model_example_by_class
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy.ext.asyncio import AsyncSession

from gulp.api.collab.context import GulpContext
from gulp.api.collab.operation import GulpOperation
from gulp.api.collab.source import GulpSource
from gulp.api.collab.stats import GulpIngestionStats, GulpRequestStats, RequestStatsType
from gulp.api.collab.structs import GulpRequestStatus, GulpUserPermission
from gulp.api.collab.user_session import GulpUserSession
from gulp.api.collab_api import GulpCollab
from gulp.api.opensearch.filters import GulpIngestionFilter
from gulp.api.opensearch.structs import GulpDocument
from gulp.api.redis_api import GulpRedis, TaskQueueFullError
from gulp.api.server.server_utils import ServerUtils
from gulp.api.server.structs import (
    TASK_TYPE_INGEST,
    APIDependencies,
)
from gulp.api.server_api import GulpServer
from gulp.config import GulpConfig
from gulp.plugin import GulpPluginBase
from gulp.structs import GulpMappingParameters, GulpPluginParameters


class GulpBaseIngestPayload(BaseModel):
    """
    base payload for ingestion
    """

    model_config = ConfigDict(
        json_schema_extra={
            "examples": [
                {
                    "flt": autogenerate_model_example_by_class(GulpIngestionFilter),
                }
            ]
        }
    )
    flt: Optional[GulpIngestionFilter] = Field(
        default_factory=GulpIngestionFilter, description="The ingestion filter."
    )


class GulpIngestPayload(GulpBaseIngestPayload):
    """
    payload for ingest_file
    """

    model_config = ConfigDict(
        extra="allow",
        json_schema_extra={
            "examples": [
                {
                    "flt": autogenerate_model_example_by_class(GulpIngestionFilter),
                    "plugin_params": autogenerate_model_example_by_class(
                        GulpPluginParameters
                    ),
                    "file_sha1": "a1b2c3d4e5f6",
                    "original_file_path": "/home/valerino/repos/gulp/samples/win_evtx/Security_short_selected.evtx",
                }
            ]
        },
    )

    plugin_params: Annotated[
        Optional[GulpPluginParameters],
        Field(description="To customize plugin behaviour"),
    ] = Field(default_factory=GulpPluginParameters)
    original_file_path: Annotated[
        Optional[str], Field(description="The original file path.")
    ] = None
    file_sha1: Annotated[
        Optional[str], Field(description="The SHA1 of the file being ingested.")
    ] = None


router = APIRouter()

_EXAMPLE_INCOMPLETE_UPLOAD = {
    "content": {
        "application/json": {
            "example": {
                "status": "success",
                "data": {
                    "done": False,
                    "continue_offset": 12345678,
                },
                "req_id": "2fe81cdf-5f0a-482e-a5b2-74684c6e05fb",
                "timestamp_msec": 1618220400000,
            }
        }
    },
    "description": "The upload is incomplete, send another chunk from the `continue_offset`.",
}

_EXAMPLE_DONE_UPLOAD = {
    "content": {
        "application/json": {
            "examples": {
                "default": {
                    "value": {
                        "status": "pending",
                        "req_id": "2fe81cdf-5f0a-482e-a5b2-74684c6e05fb",
                        "timestamp_msec": 1618220400000,
                    }
                },
                "preview": {
                    "value": {
                        "status": "success",
                        "req_id": "2fe81cdf-5f0a-482e-a5b2-74684c6e05fb",
                        "timestamp_msec": 1618220400000,
                        "data": [
                            muty.pydantic.autogenerate_model_example_by_class(
                                GulpDocument
                            )
                        ],
                    }
                },
            }
        }
    }
}

_DESC_HEADER_SIZE = "the total size of the uploaded file in bytes."
_DESC_HEADER_CONTINUE_OFFSET = "the offset in the file to continue the upload from."

_DESC_CONTEXT_NAME = """
`name` of a `context` object

a `context` is a group of `sources` in the collab database, and is always referred to an `operation`.

- if not yet present, a `context` with `id=SHA1(operation_id+context_name)` and `name`=`context_id` will be created on the collab database.
- if `context_name` is an existing `context_id`, it will be used as is and no new context will be created.
"""

_EXAMPLE_CONTEXT_NAME = "test_context"

_DESC_SOURCE_NAME = """
`name` of a `source` object in the collab database, to identify the documents source (i.e. file name/path).

- it is always referred to an `operation` and a `context`.
- if not yet present, a `source` with id=SHA1(operation_id+context_id+source_name)` will be created on the collab database.
"""
_EXAMPLE_SOURCE_NAME = "test_source"


async def _check_existing_context(sess: AsyncSession, context_name: str) -> str:
    # check if context_name is an existing context id, if so return that
    # otherwise return the context_name as is
    ctx: GulpContext = await GulpContext.get_by_id(
        sess, context_name, throw_if_not_found=False
    )
    if ctx:
        MutyLogger.get_instance().warning(
            "context_name=%s is a context id, using it as context id instead of name",
            context_name,
        )
        context_name = ctx.name
    return context_name


def _decompress_file_for_ingestion_sync(file_path: str) -> str:
    """
    Decompress a single compressed file into a temporary file for ingestion.

    Supported formats are gzip, bzip2, xz/lzma, and single-file ZIP archives.
    The input is detected from magic bytes so clients do not need to rely on a
    specific filename extension.
    """
    base_name = os.path.basename(file_path)
    with open(file_path, "rb") as f:
        magic = f.read(6)

    opener = None
    if magic.startswith(b"\x1f\x8b"):
        opener = gzip.open
    elif magic.startswith(b"BZh"):
        opener = bz2.open
    elif magic.startswith(b"\xfd7zXZ\x00"):
        opener = lzma.open
    elif base_name.endswith(".lzma"):
        opener = lzma.open
    elif magic.startswith(b"PK"):
        return _decompress_zip_file_for_ingestion(file_path)

    if opener is None:
        raise ValueError(
            "unsupported compressed file format: expected gzip, bzip2, xz/lzma, or zip"
        )

    suffix = ""
    for ext in (".gzip", ".gz", ".bz2", ".bzip2", ".xz", ".lzma"):
        if base_name.endswith(ext):
            suffix = os.path.splitext(base_name[: -len(ext)])[1]
            break

    fd, decompressed_path = tempfile.mkstemp(
        prefix=f"{base_name}.decompressed.", suffix=suffix
    )
    os.close(fd)

    try:
        with opener(file_path, "rb") as src, open(decompressed_path, "wb") as dst:
            shutil.copyfileobj(src, dst)
    except Exception:
        try:
            os.unlink(decompressed_path)
        except FileNotFoundError:
            pass
        raise

    return decompressed_path


def _decompress_zip_file_for_ingestion(file_path: str) -> str:
    """
    Decompress a ZIP archive containing exactly one file into a temporary file.
    """
    with zipfile.ZipFile(file_path) as zf:
        entries = [info for info in zf.infolist() if not info.is_dir()]
        if len(entries) != 1:
            raise ValueError(
                "zip compression requires an archive containing exactly one file"
            )

        entry = entries[0]
        suffix = os.path.splitext(os.path.basename(entry.filename))[1]
        fd, decompressed_path = tempfile.mkstemp(
            prefix=f"{os.path.basename(file_path)}.decompressed.", suffix=suffix
        )
        os.close(fd)

        try:
            with zf.open(entry, "r") as src, open(decompressed_path, "wb") as dst:
                shutil.copyfileobj(src, dst)
        except Exception:
            try:
                os.unlink(decompressed_path)
            except FileNotFoundError:
                pass
            raise

    return decompressed_path


async def _decompress_file_for_ingestion(file_path: str) -> str:
    """
    Decompress a single compressed file into a temporary file for ingestion.
    """
    decompress_task = asyncio.create_task(
        asyncio.to_thread(_decompress_file_for_ingestion_sync, file_path)
    )
    try:
        return await asyncio.shield(decompress_task)
    except asyncio.CancelledError:
        try:
            decompressed_path = await decompress_task
        except Exception:
            pass
        else:
            await muty.file.delete_file_or_dir(decompressed_path)
        raise


async def _ingest_file_internal(
    user_id: str,
    req_id: str,
    ws_id: str,
    operation_id: str,
    context_name: str,
    source_name: str,
    index: str,
    plugin: str,
    file_path: str,
    payload: GulpIngestPayload,
    delete_after: bool = False,
    **kwargs: Any,
) -> tuple[GulpRequestStatus, list[dict]]:
    """
    runs in a worker process to ingest a single file

    Returns:
    tuple[GulpRequestStatus, list[dict]]: the ingestion return status and the preview chunk (empty if not preview_mode)

    Raises:
        any exception raised by the underlying plugin.ingest_file method.
    """
    # MutyLogger.get_instance().debug("---> _ingest_file_internal")
    mod: GulpPluginBase = None
    ctx_id: str = None
    src_id: str = None
    ingestion_file_path = file_path
    delete_ingestion_file = False

    if payload.plugin_params.preview_mode:
        MutyLogger.get_instance().warning(
            "***PREVIEW MODE*** ingestion for file=%s", file_path
        )
        # these are set to "preview"
        ctx_id = context_name
        src_id = source_name

    async with GulpCollab.get_instance().session() as sess:
        try:
            status = GulpRequestStatus.DONE
            stats: GulpRequestStats = None

            if not payload.plugin_params.preview_mode:
                # create stats
                stats, stats_created = await GulpRequestStats.create_or_get_existing(
                    sess,
                    req_id,
                    user_id,
                    operation_id,
                    req_type=RequestStatsType.REQUEST_TYPE_INGESTION,
                    ws_id=ws_id,
                    data=GulpIngestionStats(source_total=1).model_dump(
                        exclude_none=True
                    ),
                )
                if (
                    stats
                    and not stats_created
                    and GulpRequestStats.is_terminal_status(stats.status)
                ):
                    MutyLogger.get_instance().warning(
                        "ingest request %s already terminal with status=%s, skipping duplicate request",
                        req_id,
                        stats.status,
                    )
                    return GulpRequestStatus(stats.status), []

                # create (or get, if they already exist) context and source on the collab db
                op: GulpOperation = await GulpOperation.get_by_id(sess, operation_id)
                ctx, _ = await op.add_context(
                    sess,
                    user_id=user_id,
                    name=context_name,
                    ws_id=ws_id,
                    req_id=req_id,
                )
                # MutyLogger.get_instance().debug("context in operation %s: %s", operation_id, ctx)
                src, _ = await ctx.add_source(
                    sess,
                    user_id=user_id,
                    name=source_name,
                    ws_id=ws_id,
                    req_id=req_id,
                )
                ctx_id = ctx.id
                src_id = src.id

            # Release any setup transaction before plugin, OpenSearch, and S3 work.
            await sess.commit()

            # run plugin and perform the ingestion
            try:
                if payload.plugin_params.compressed:
                    ingestion_file_path = await _decompress_file_for_ingestion(
                        file_path
                    )
                    delete_ingestion_file = True
                    MutyLogger.get_instance().debug(
                        "decompressed file for ingestion: %s -> %s",
                        file_path,
                        ingestion_file_path,
                    )

                mod = await GulpPluginBase.load(plugin)
                status = await mod.ingest_file(
                    sess=sess,
                    stats=stats,
                    req_id=req_id,
                    ws_id=ws_id,
                    user_id=user_id,
                    index=index,
                    operation_id=operation_id,
                    context_id=ctx_id,
                    source_id=src_id,
                    file_path=ingestion_file_path,
                    original_file_path=payload.original_file_path,
                    plugin_params=payload.plugin_params,
                    flt=payload.flt,
                    **kwargs,
                )
            except Exception as ae:
                if isinstance(ae, AttributeError):
                    # MutyLogger.get_instance().exception(ae) # exception like 'NoneType' object has no attribute 'status' at return stats.status in plugins is nornmal in preview_mode (no stats generated)
                    # MutyLogger.get_instance().debug("type=%s, %s", type(payload.plugin_params),payload.plugin_params)
                    if payload.plugin_params.preview_mode:
                        # get the accumulated preview chunk and we're done
                        preview_chunk: list[dict] = deepcopy(mod.preview_chunk())
                        return (
                            GulpRequestStatus.DONE
                            if len(preview_chunk)
                            else GulpRequestStatus.FAILED
                        ), preview_chunk
                else:
                    # other exception
                    MutyLogger.get_instance().exception(ae)

                if mod:
                    # this source failed
                    await mod.update_final_stats_and_flush(flt=payload.flt, ex=ae)

                raise

            # this source is done
            await mod.update_final_stats_and_flush(flt=payload.flt)

            return status, []
        finally:
            upload_task = None
            if mod:
                upload_task = mod.upload_task

            try:
                # Ensure background upload is finished before unloading the plugin
                # or deleting files that may still be transferring.
                if upload_task:
                    try:
                        await upload_task
                    except Exception:
                        # ignore errors from upload, cleanup should happen regardless
                        pass
            finally:
                try:
                    if mod:
                        await mod.unload()
                finally:
                    try:
                        if delete_ingestion_file:
                            await muty.file.delete_file_or_dir(
                                ingestion_file_path
                            )
                    finally:
                        if delete_after:
                            # delete original file
                            await muty.file.delete_file_or_dir(file_path)


async def run_ingest_file_task(t: dict) -> bool:
    """
    runs in a task in a worker process and calls _ingest_file_internal

    :param t: a task dict enqueued on the Redis ingestion queue
    """
    ingest_args: dict = t["params"]
    ingest_args["user_id"] = t["user_id"]
    ingest_args["operation_id"] = t["operation_id"]
    pp = ingest_args.get("payload", {})  # save for later in case of errors
    ingest_args["payload"] = GulpIngestPayload.model_validate(ingest_args["payload"])
    # MutyLogger.get_instance().debug(
    #     "run_ingest_file_task, t=%s", t)
    # )
    try:
        await _ingest_file_internal(**ingest_args)
        return True
    except:
        ingest_args["payload"] = pp  # restore original payload for logging
        MutyLogger.get_instance().exception(
            "***ERROR*** in run_ingest_file_task, task=%s",
            orjson.dumps(t, option=orjson.OPT_INDENT_2).decode(),
        )
        return False


async def _preview_or_enqueue_ingest_task(
    sess: AsyncSession,
    user_id: str,
    req_id: str,
    ws_id: str,
    operation_id: str,
    context_name: str,
    source_name: str,
    index: str,
    plugin: str,
    file_path: str,
    payload: GulpIngestPayload,
    file_size: int | None = None,
    delete_after: bool = True,
    temporary_upload: bool = False,
) -> JSONResponse:
    """
    runs preview and returns directly or enqueue a file ingestion task which will run in a worker process then (returning data through websocket at ws_id)

    Returns:

    if plugin_params.preview_mode, a succesful response.
    if not plugin_params.preview_mode, returns a pending response

    Raises:
    any exception raised by the underlying _ingest_file_internal or enqueue methods.
    """
    kwds = dict(
        context_name=context_name,
        source_name=source_name,
        req_id=req_id,
        ws_id=ws_id,
        index=index,
        plugin=plugin,
        file_path=file_path,
        payload=payload,
        file_size=file_size,
        delete_after=delete_after,
    )

    existing_response = await ServerUtils.existing_request_response(sess, req_id)
    if existing_response:
        if temporary_upload:
            await muty.file.delete_file_or_dir(file_path)
        return existing_response

    # handle preview mode: run ingestion synchronously and return preview chunk
    if payload.plugin_params.preview_mode:
        MutyLogger.get_instance().warning(
            "PREVIEW MODE (context_name=%s, source_name=%s), no context and source are created on the collab database.",
            context_name,
            source_name,
        )

        # use "preview" as context and source
        context_name = "preview"
        source_name = "preview"
        status, preview_chunk = await _ingest_file_internal(
            **kwds, user_id=user_id, operation_id=operation_id
        )
        if status == GulpRequestStatus.DONE:
            return JSONResponse(
                JSendResponse.success(req_id=req_id, data=preview_chunk)
            )

        # error in preview
        return JSONResponse(JSendResponse.error(req_id=req_id))

    # enqueue ingestion task on Redis
    kwds["payload"] = payload.model_dump(exclude_none=True)
    # MutyLogger.get_instance().debug("ingest payload: %s", kwds["payload"])
    task_msg = {
        "task_type": TASK_TYPE_INGEST,
        "operation_id": operation_id,
        "user_id": user_id,
        "ws_id": ws_id,
        "req_id": req_id,
        "params": kwds,
    }
    try:
        await GulpRedis.get_instance().task_enqueue(task_msg)
    except TaskQueueFullError as ex:
        if temporary_upload:
            await muty.file.delete_file_or_dir(file_path)
        return ServerUtils.task_queue_full_response("ingest", req_id, ex)

    # return pending response
    return JSONResponse(JSendResponse.pending(req_id=req_id))


@router.post(
    "/ingest_file",
    tags=["ingest"],
    response_model=JSendResponse,
    response_model_exclude_none=True,
    responses={
        100: _EXAMPLE_INCOMPLETE_UPLOAD,
        200: _EXAMPLE_DONE_UPLOAD,
    },
    description="""
the request expects a multipart request with a JSON payload (content type `application/json`) and a bytes `chunk` (content type `application/octet-stream`) with a chunk of the file.

- **this function cannot be used from the `FastAPI /docs` page since it needs custom request handling to support resume**.

### internals

The following is an example CURL for the request:

```bash
curl -v -X POST http://localhost:8080/ingest_file?operation_id=test_operation&context_name=test_context&plugin=win_evtx&ws_id=test_ws&req_id=test_req&token=6ed2eee7-cfbe-4f06-904a-414ed6e5a926 -H content-type: multipart/form-data -H token: 6ed2eee7-cfbe-4f06-904a-414ed6e5a926 -H size: 69632 -H continue_offset: 0 -F payload={"flt": {}, "plugin_params": {}, "original_file_path": "/home/valerino/repos/gulp/samples/win_evtx/Security_short_selected.evtx"}; type=application/json -F f=@/home/valerino/repos/gulp/samples/win_evtx/Security_short_selected.evtx;type=application/octet-stream
```

the request have the following headers:

* `size`: The total size of the file being uploaded
* `continue_offset`: The offset of the chunk being uploaded (must be 0 if this is the first chunk)

### payload

the json payload is a `GulpIngestPayload`, which may contain the following fields:

* `flt` (GulpIngestionFilter): the ingestion filter, to restrict ingestion to a subset of the data specifying a `time_range`
* `plugin_params` (GulpPluginParameters): the plugin parameters, specific for the plugin being used
* `original_file_path` (str): the original file path, to indicate the original full path of the file being ingested on the machine where it was acquired from
* `file_sha1` (str): the SHA1 of the file being ingested (optional)
* `preview_mode` (bool): if `preview_mode` is set, this function runs synchronously and returns the preview chunk of documents generated by the plugin, **without streaming data on the websocket, without saving data to the index and without creating a `request_stats` object on the collab database**.

### response with resume handling

if the upload is interrupted before finishing, the **next** upload of the same file with the **same** `req_id/operation_id/context_id/filename` will return a `206` response
with `data` set to a `GulpUploadResponse`:

* `done` (bool): set to `False`
* `continue_offset` (int): the offset of the next chunk to be uploaded, if `done` is `False`

to resume file, the uploader must then forge a request (as in the example above) with the same `req_id`, the given `continue_offset`, and a file body containing bytes starting at that offset.

incomplete uploads expire after 24 hours. After expiry, restart the upload with `continue_offset=0`.

once the upload is complete, the API will return a `pending` response and processing will start in the background.

### response

this function returns the following:

- `status=success`, http status code `206` if the upload is incomplete (see above)
- `status=pending, http status code `200` if the upload is complete and the ingestion task has been enqueued
- `status=success`, http status code `200` if the upload is complete and `preview_mode` is set, with `data` set to the preview chunk of documents

### tracking progress

during ingesstion, the following is the flow on data on the websocket `ws_id`:

- `WSDATA_STATS_CREATE`.payload: `GulpRequestStats`, data=`GulpIngestionStats` (at start)
- `WSDATA_STATS_UPDATE`.payload: `GulpRequestStats`, data=updated `GulpIngestionStats` (once every `ingestion_buffer_size` documents)
- `WSDATA_COLLAB_CREATE`.payload: data=`GulpContext`/`GulpSource`, when they are created on the collab database (if they do not exist yet)
- `WSDATA_DOCUMENTS_CHUNK`.payload: `GulpDocumentsChunkPacket`, the actual chunk of ingested `GulpDocuments` (once every `ingestion_buffer_size` documents)
- `WSDATA_INGEST_SOURCE_DONE`.payload: `GulpIngestSourceDonePacket`, when the ingestion is done
""",
    summary="ingest file using the specified plugin.",
    openapi_extra={
        "parameters": [
            {
                "name": "size",
                "in": "header",
                "required": True,
                "schema": {"type": "integer"},
                "description": _DESC_HEADER_SIZE,
                "example": 69632,
            },
            {
                "name": "continue_offset",
                "in": "header",
                "required": False,
                "default": 0,
                "schema": {"type": "integer"},
                "description": _DESC_HEADER_CONTINUE_OFFSET,
                "example": 0,
            },
        ],
        "requestBody": {
            "content": {
                "multipart/form-data": {
                    "schema": {
                        "type": "object",
                        "properties": {
                            "f": {"type": "string", "format": "binary"},
                            "payload": {
                                "type": "object",
                                "properties": {
                                    "flt": {
                                        "$ref": "#/components/schemas/GulpIngestionFilter",
                                        "description": "Optional ingestion filter to restrict ingested data",
                                        "examples": [
                                            autogenerate_model_example_by_class(
                                                GulpIngestionFilter
                                            )
                                        ],
                                    },
                                    "plugin_params": {
                                        "$ref": "#/components/schemas/GulpPluginParameters",
                                        "description": "Optional plugin-specific parameters",
                                        "examples": [
                                            autogenerate_model_example_by_class(
                                                GulpPluginParameters
                                            )
                                        ],
                                    },
                                },
                            },
                        },
                    }
                }
            }
        },
    },
)
async def ingest_file_handler(
    r: Request,
    token: Annotated[
        str,
        Depends(APIDependencies.param_token),
    ],
    operation_id: Annotated[
        str,
        Depends(APIDependencies.param_operation_id),
    ],
    context_name: Annotated[
        str,
        Query(
            description=_DESC_CONTEXT_NAME,
            examples={"default": {"value": _EXAMPLE_CONTEXT_NAME}},
        ),
    ],
    plugin: Annotated[
        str,
        Depends(APIDependencies.param_plugin),
    ],
    ws_id: Annotated[
        str,
        Depends(APIDependencies.param_ws_id),
    ],
    req_id: Annotated[
        str,
        Depends(APIDependencies.ensure_req_id_optional),
    ] = None,
) -> JSONResponse:
    params = locals()
    params.pop("r")
    ServerUtils.dump_params(params)
    file_path: str = None

    try:
        async with GulpCollab.get_instance().session() as sess:
            # get operation and check acl
            operation: GulpOperation = await GulpOperation.get_by_id(sess, operation_id)
            s = await GulpUserSession.check_token(
                sess, token, obj=operation, permission=GulpUserPermission.INGEST
            )
            index = operation.index
            user_id = s.user.id

            # check if name is a context id
            context_name = await _check_existing_context(sess, context_name)

            # handle multipart request manually
            file_path, payload_dict, result = (
                await ServerUtils.handle_multipart_chunked_upload(
                    r=r,
                    operation_id=operation_id,
                    context_name=context_name,
                    prefix=req_id,
                )
            )
            if not result.done:
                # upload not done yet, must continue upload with a new chunk
                d = JSendResponse.success(
                    req_id=req_id, data=result.model_dump(exclude_none=True)
                )
                return JSONResponse(d, status_code=206)

            # ensure payload is valid
            # MutyLogger.get_instance().debug("ingest_file_handler ingest payload(before model_validate): %s", payload_dict)
            payload = GulpIngestPayload.model_validate(payload_dict)
            # MutyLogger.get_instance().debug("ingest_file_handler ingest payload(after model_validate): %s", payload)
            try:
                file_size = int(r.headers.get("size") or 0)
            except (TypeError, ValueError):
                file_size = None

            # proceed with the ingestion
            # we have all we need, proceed with ingestion outside the session
            return await _preview_or_enqueue_ingest_task(
                sess,
                user_id=user_id,
                req_id=req_id,
                ws_id=ws_id,
                operation_id=operation_id,
                context_name=context_name,
                source_name=payload.original_file_path or os.path.basename(file_path),
                index=index,
                plugin=plugin,
                file_path=file_path,
                payload=payload,
                file_size=file_size,
                temporary_upload=True,
            )
    except Exception as ex:
        # cleanup
        if file_path:
            await muty.file.delete_file_or_dir(file_path)
        raise JSendException(req_id=req_id) from ex


@router.post(
    "/ingest_file_to_source",
    tags=["ingest"],
    response_model=JSendResponse,
    response_model_exclude_none=True,
    responses={
        100: _EXAMPLE_INCOMPLETE_UPLOAD,
        200: _EXAMPLE_DONE_UPLOAD,
    },
    summary="ingest file to an existing source",
    description="""
- ingest `operation_id` is taken from the source and checked for access.
- if `plugin` is set, it overrides the plugin associated with the source and payload must contain `plugin_params` (empty is allowed).
- if payload contains `plugin_params` without `plugin`, they will override the existing plugin parameters associated with the source.

### tracking progress

refer to `ingest_file`
""",
)
async def ingest_file_to_source_handler(
    r: Request,
    token: Annotated[
        str,
        Depends(APIDependencies.param_token),
    ],
    source_id: Annotated[
        str,
        Depends(APIDependencies.param_source_id),
    ],
    ws_id: Annotated[
        str,
        Depends(APIDependencies.param_ws_id),
    ],
    plugin: Annotated[
        Optional[str],
        Query(
            description="if set, overrides the plugin associated with the source.",
            examples={"default": {"value": "win_evtx"}},
        ),
    ] = None,
    req_id: Annotated[
        str,
        Depends(APIDependencies.ensure_req_id_optional),
    ] = None,
) -> JSONResponse:
    params = locals()
    params.pop("r")
    ServerUtils.dump_params(params)
    file_path: str = None

    try:
        async with GulpCollab.get_instance().session() as sess:
            # get source by id and check acl
            s: GulpUserSession
            src: GulpSource
            op: GulpOperation
            s, src, op = await GulpSource.get_by_id_wrapper(
                sess, token, source_id, GulpUserPermission.INGEST
            )
            user_id: str = s.user.id

            # get context
            ctx: GulpContext = await GulpContext.get_by_id(sess, src.context_id)
            context_name: str = ctx.name

            # handle multipart request manually
            file_path, payload, result = (
                await ServerUtils.handle_multipart_chunked_upload(
                    r=r,
                    operation_id=src.operation_id,
                    context_name=context_name,
                    prefix=req_id,
                )
            )
            if not result.done:
                # upload not done yet, must continue upload with a new chunk
                d = JSendResponse.success(
                    req_id=req_id, data=result.model_dump(exclude_none=True)
                )
                return JSONResponse(d, status_code=206)

            plugin_params_was_supplied = (
                isinstance(payload, dict) and "plugin_params" in payload
            )

            # ensure payload is valid
            payload = GulpIngestPayload.model_validate(payload)

            # get plugin parameters either from payload or from the existing source
            plugin_params = payload.plugin_params
            if plugin and not plugin_params_was_supplied:
                raise ValueError(
                    "plugin_params must be supplied when overriding plugin"
                )
            if not plugin and plugin_params.is_empty():
                # use existing plugin parameters from source if not supplied in payload and not overriding plugin
                plugin_params = GulpPluginParameters(
                    mapping_parameters=GulpMappingParameters.model_validate(
                        src.mapping_parameters.mapping if src.mapping_parameters else {}
                    )
                )
            payload.plugin_params = plugin_params
            plugin = plugin or src.plugin
            MutyLogger.get_instance().debug(
                "ingesting to existing source %s: context_name=%s, operation_id=%s, index=%s, user_id=%s, plugin=%s, plugin_params=%s",
                src.id,
                context_name,
                src.operation_id,
                op.index,
                user_id,
                plugin,
                plugin_params,
            )

            return await _preview_or_enqueue_ingest_task(
                sess,
                user_id=user_id,
                req_id=req_id,
                ws_id=ws_id,
                operation_id=src.operation_id,
                context_name=ctx.name,
                source_name=src.name,
                index=op.index,
                plugin=plugin,
                file_path=file_path,
                payload=payload,
                temporary_upload=True,
            )
    except Exception as ex:
        # cleanup
        if file_path:
            await muty.file.delete_file_or_dir(file_path)
        raise JSendException(req_id=req_id) from ex


@router.post(
    "/ingest_file_local",
    tags=["ingest"],
    response_model=JSendResponse,
    response_model_exclude_none=True,
    responses={
        200: _EXAMPLE_DONE_UPLOAD,
    },
    summary="ingest a `local` file using the specified plugin.",
    description="""
this is basically a local version of the `ingest_file` function, which expects the file to be in the `$GULP_WORKING_DIR/ingest_local` directory on the server.

- this API does not require custom request handling by the server and can be used from the `FastAPI /docs` page.

### tracking progress

refer to `ingest_file`
""",
)
async def ingest_file_local_handler(
    token: Annotated[
        str,
        Depends(APIDependencies.param_token),
    ],
    path: Annotated[
        str,
        Query(
            description="the path (relative to `$GULP_WORKING_DIR`) to the zip file to be ingested.",
            examples={
                "default": {"value": "/samples/win_evtx/Security_short_selected.evtx"}
            },
        ),
    ],
    operation_id: Annotated[
        str,
        Depends(APIDependencies.param_operation_id),
    ],
    context_name: Annotated[
        str,
        Query(
            description=_DESC_CONTEXT_NAME,
            examples={"default": {"value": _EXAMPLE_CONTEXT_NAME}},
        ),
    ],
    plugin: Annotated[
        str,
        Depends(APIDependencies.param_plugin),
    ],
    ws_id: Annotated[
        str,
        Depends(APIDependencies.param_ws_id),
    ],
    plugin_params: Annotated[
        GulpPluginParameters,
        Depends(APIDependencies.param_plugin_params_optional),
    ] = None,
    flt: Annotated[
        GulpIngestionFilter,
        Depends(APIDependencies.param_ingestion_flt_optional),
    ] = None,
    delete_after: Annotated[
        Optional[bool],
        Query(
            description="if set, the file will be deleted after processing.",
        ),
    ] = False,
    req_id: Annotated[
        str,
        Depends(APIDependencies.ensure_req_id_optional),
    ] = None,
) -> JSONResponse:
    params = locals()
    params["flt"] = flt.model_dump(exclude_none=True)
    params["plugin_params"] = (
        plugin_params.model_dump(exclude_none=True) or GulpPluginParameters()
    )
    ServerUtils.dump_params(params)

    # compute local path
    path = muty.file.safe_path_join(GulpConfig.get_instance().path_ingest_local(), path)
    MutyLogger.get_instance().info("ingesting local file: %s", path)
    try:
        if not await muty.file.exists(path):
            raise FileNotFoundError(f"file not found: {path}")

        async with GulpCollab.get_instance().session() as sess:
            # get operation and check acl
            op: GulpOperation
            s: GulpUserSession
            s, op, _ = await GulpOperation.get_by_id_wrapper(
                sess, token, operation_id, permission=GulpUserPermission.INGEST
            )

            # check if name is a context id
            context_name = await _check_existing_context(sess, context_name)

            payload = GulpIngestPayload(
                flt=flt,
                plugin_params=plugin_params,
                original_file_path=path,
                file_sha1=None,  # not needed
            )
            return await _preview_or_enqueue_ingest_task(
                sess,
                user_id=s.user_id,
                req_id=req_id,
                ws_id=ws_id,
                operation_id=operation_id,
                context_name=context_name,
                source_name=path,
                index=op.index,
                plugin=plugin,
                file_path=path,
                payload=payload,
                delete_after=delete_after,
            )
    except Exception as ex:
        raise JSendException(req_id=req_id) from ex


@router.post(
    "/ingest_file_local_to_source",
    tags=["ingest"],
    response_model=JSendResponse,
    response_model_exclude_none=True,
    responses={
        200: _EXAMPLE_DONE_UPLOAD,
    },
    summary="local version of `ingest_file_to_source`.",
    description="""
same as `ingest_file_to_source` but expects the file to be in the `$GULP_WORKING_DIR/ingest_local` directory on the server.

- ingest `operation_id` is taken from the source and checked for access.
- if `plugin` is set, it overrides the plugin associated with the source and `plugin_params` must be supplied (empty is allowed).
- this API does not require custom request handling by the server and can be used from the `FastAPI /docs` page.

### tracking progress

refer to `ingest_file`

""",
)
async def ingest_file_local_to_source_handler(
    token: Annotated[
        str,
        Depends(APIDependencies.param_token),
    ],
    path: Annotated[
        str,
        Query(
            description="the path (relative to `$GULP_WORKING_DIR`) to the file to be ingested.",
            examples={
                "default": {"value": "/samples/win_evtx/Security_short_selected.evtx"}
            },
        ),
    ],
    source_id: Annotated[
        str,
        Depends(APIDependencies.param_source_id),
    ],
    ws_id: Annotated[
        str,
        Depends(APIDependencies.param_ws_id),
    ],
    plugin: Annotated[
        Optional[str],
        Query(
            description="if set, overrides the plugin associated with the source.",
            examples={"default": {"value": "win_evtx"}},
        ),
    ] = None,
    plugin_params: Annotated[
        Optional[GulpPluginParameters],
        Body(
            description="if set, they will override the existing plugin parameters associated with the source. required when overriding plugin, empty is allowed."
        ),
    ] = None,
    flt: Annotated[
        GulpIngestionFilter,
        Depends(APIDependencies.param_ingestion_flt_optional),
    ] = None,
    delete_after: Annotated[
        Optional[bool],
        Query(
            description="if set, the file will be deleted after processing.",
        ),
    ] = False,
    req_id: Annotated[
        str,
        Depends(APIDependencies.ensure_req_id_optional),
    ] = None,
) -> JSONResponse:
    params = locals()
    params["flt"] = flt.model_dump(exclude_none=True)
    plugin_params_was_supplied = plugin_params is not None
    if not plugin_params:
        plugin_params = GulpPluginParameters()
    params["plugin_params"] = plugin_params.model_dump(exclude_none=True)
    ServerUtils.dump_params(params)

    # compute local path
    path: str = muty.file.safe_path_join(
        GulpConfig.get_instance().path_ingest_local(), path
    )
    MutyLogger.get_instance().info(
        "ingesting local file=%s, to source=%s", path, source_id
    )
    try:
        if not await muty.file.exists(path):
            raise FileNotFoundError(f"file not found: {path}")

        async with GulpCollab.get_instance().session() as sess:
            # get source by id and check acl
            s: GulpUserSession
            src: GulpSource
            op: GulpOperation
            s, src, op = await GulpSource.get_by_id_wrapper(
                sess, token, source_id, GulpUserPermission.INGEST
            )

            # get context
            ctx: GulpContext = await GulpContext.get_by_id(sess, src.context_id)

            if plugin and not plugin_params_was_supplied:
                raise ValueError(
                    "plugin_params must be supplied when overriding plugin"
                )

            # use existing plugin parameters if not overridden
            if not plugin and plugin_params.is_empty():
                plugin_params = GulpPluginParameters(
                    mapping_parameters=GulpMappingParameters.model_validate(
                        src.mapping_parameters.mapping if src.mapping_parameters else {}
                    )
                )
            plugin = plugin or src.plugin
            payload = GulpIngestPayload(
                flt=flt,
                plugin_params=plugin_params,
                original_file_path=path,
                file_sha1=None,  # not needed
            )

            return await _preview_or_enqueue_ingest_task(
                sess,
                user_id=s.user_id,
                req_id=req_id,
                ws_id=ws_id,
                operation_id=op.id,
                context_name=ctx.name,
                source_name=src.name,
                index=op.index,
                plugin=plugin,
                file_path=path,
                payload=payload,
                delete_after=delete_after,
            )
    except Exception as ex:
        raise JSendException(req_id=req_id) from ex


async def _ingest_raw_internal(
    user_id: str,
    operation_id: str,
    index: str,
    req_id: str,
    ws_id: str,
    plugin: str,
    chunk: bytes,
    flt: GulpIngestionFilter,
    plugin_params: GulpPluginParameters,
    last: bool,
):
    async with GulpCollab.get_instance().session() as sess:
        # create (or get existing) stats
        stats: GulpRequestStats
        stats, _ = await GulpRequestStats.create_or_get_existing(
            sess,
            req_id,
            user_id,
            operation_id,
            ws_id=ws_id,
            never_expire=True,
            req_type=RequestStatsType.REQUEST_TYPE_RAW_INGESTION,
            data=GulpIngestionStats().model_dump(exclude_none=True),
        )

        # run plugin
        mod: GulpPluginBase = None
        ingestion_error: Exception | None = None
        try:
            mod = await GulpPluginBase.load(plugin)
            await mod.ingest_raw(
                sess,
                stats,
                user_id,
                req_id,
                ws_id,
                index,
                operation_id,
                chunk,
                flt=flt,
                plugin_params=plugin_params,
                last=last,
            )
        except Exception as ex:
            ingestion_error = ex
            MutyLogger.get_instance().exception(ex)
        finally:
            if mod:
                await mod.update_final_stats_and_unload(flt=flt, ex=ingestion_error)


@router.post(
    "/ingest_raw",
    tags=["ingest"],
    response_model=JSendResponse,
    response_model_exclude_none=True,
    responses={
        200: _EXAMPLE_DONE_UPLOAD,
    },
    description="""
ingests a chunk of raw data, i.e. coming from a gulp SIEM agent, bridge or generic ingestion tool.

- the request expects a multipart request with a JSON payload (content type `application/json`) and a bytes `chunk` (content type `application/octet-stream`) with a chunk of the file.

- **this function cannot be used from the `FastAPI /docs` page since it needs custom request handling to support multipart**.

### data

the data is expected to contain everything for gulp to (re)generate a GulpDocument successfully.

### payload

the json payload may contain the following fields:

* `flt` (GulpIngestionFilter): the ingestion filter, to restrict ingestion to a subset of the data specifying a `time_range`
* `plugin_params` (GulpPluginParameters): the plugin parameters, specific for the plugin being used

### plugin

by default, the `raw` plugin is used: the data `chunk` is expected as a JSON text with a list of `GulpDocument` dictionaries.
it is possible, however, to implement another plugin which takes a chunk of raw bytes as input.

### tracking progress

the flow is the same as `ingest_file`.

set `wait=true` when a producer needs this call to return only after
the chunk has been processed. this provides backpressure and preserves chunk
ordering when multiple chunks share a request id. waited calls return
`success` with `data.last` indicating whether this was the final chunk;
asynchronous calls return `pending`.

""",
    summary="ingest raw documents.",
)
async def ingest_raw_handler(
    r: Request,
    token: Annotated[
        str,
        Depends(APIDependencies.param_token),
    ],
    operation_id: Annotated[
        str,
        Depends(APIDependencies.param_operation_id),
    ],
    ws_id: Annotated[
        str,
        Depends(APIDependencies.param_ws_id),
    ],
    plugin: Annotated[
        str,
        Query(
            description=""""
the plugin used to process the raw chunk. by default, the `raw` plugin is used: the data `chunk` is expected as a JSON text with a list of `GulpDocument` dictionaries.""",
            examples={"default": {"value": "raw"}},
        ),
    ] = None,
    last: Annotated[
        bool,
        Query(
            description="if set, indicates the last chunk in a raw ingestion.",
        ),
    ] = False,
    wait: Annotated[
        bool,
        Query(
            description="wait for this chunk to finish processing before returning.",
        ),
    ] = False,
    req_id: Annotated[
        str,
        Depends(APIDependencies.ensure_req_id_optional),
    ] = None,
) -> JSONResponse:
    params = locals()
    params.pop("r")
    if not plugin:
        plugin = "raw"
        MutyLogger.get_instance().debug("using default 'raw' plugin")

    ServerUtils.dump_params(params)
    try:
        async with GulpCollab.get_instance().session() as sess:
            # get operation and check acl
            op: GulpOperation
            s: GulpUserSession
            s, op, _ = await GulpOperation.get_by_id_wrapper(
                sess,
                token,
                operation_id,
                permission=GulpUserPermission.INGEST,
            )
            user_id = s.user_id
            index = op.index

        # Do not retain the authentication session while a waited worker runs.
        payload, chunk = await ServerUtils.handle_multipart_body(r)
        flt: GulpIngestionFilter = GulpIngestionFilter.model_validate(
            payload.get("flt", GulpIngestionFilter())
        )
        plugin_params: GulpPluginParameters = GulpPluginParameters.model_validate(
            payload.get("plugin_params", GulpPluginParameters())
        )
        await GulpServer.get_instance().spawn_worker_task(
            _ingest_raw_internal,
            user_id,
            operation_id,
            index,
            req_id,
            ws_id,
            plugin,
            chunk,
            flt,
            plugin_params,
            last,
            wait=wait,
        )

        if wait:
            return JSONResponse(
                JSendResponse.success(req_id=req_id, data={"last": last})
            )
        return JSONResponse(JSendResponse.pending(req_id=req_id))
    except Exception as ex:
        raise JSendException(req_id=req_id) from ex


@router.get(
    "/ingest_local_list",
    tags=["ingest"],
    response_model=JSendResponse,
    response_model_exclude_none=True,
    responses={
        200: {
            "content": {
                "application/json": {
                    "example": {
                        "status": "success",
                        "timestamp_msec": 1701278479259,
                        "req_id": "903546ff-c01e-4875-a585-d7fa34a0d237",
                        "data": [
                            "samples/win_evtx/Security_short_selected_1.evtx",
                            "samples/win_evtx/Security_short_selected_2.evtx",
                            "samples/win_evtx/Security_short_selected_3.evtx",
                        ],
                    }
                }
            }
        }
    },
    summary="lists the `$GULP_WORKING_DIR/ingest_local` directory.",
    description="""
- returned paths are relative to `$GULP_WORKING_DIR/ingest_local`
""",
)
async def ingest_local_list_handler(
    token: Annotated[str, Depends(APIDependencies.param_token)],
    req_id: Annotated[str, Depends(APIDependencies.ensure_req_id_optional)] = None,
) -> JSONResponse:
    params = locals()
    ServerUtils.dump_params(params)

    try:
        async with GulpCollab.get_instance().session() as sess:
            local_dir: str = GulpConfig.get_instance().path_ingest_local()
            MutyLogger.get_instance().info(
                "listing local ingestion directory: %s", local_dir
            )
            if not await muty.file.exists(local_dir):
                raise FileNotFoundError(f"directory not found: {local_dir}")

            await GulpUserSession.check_token(
                sess, token, permission=GulpUserPermission.INGEST
            )

            l = await muty.file.list_directory_async(
                local_dir, files_only=True, recursive=True
            )

            # remove the local_dir prefix from the path
            d = []
            for f in l:
                f = os.path.relpath(f, local_dir)
                d.append(f)

            return JSendResponse.success(req_id=req_id, data=d)
    except Exception as ex:
        raise JSendException(req_id=req_id) from ex
