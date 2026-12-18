"""Expose Graylog stream discovery and seed the shared connection settings."""

from typing import Annotated, Any, override

from fastapi import Depends, HTTPException, Query
from muty.jsend import JSendException, JSendResponse

from gulp.api.collab.operation import GulpOperation
from gulp.api.collab.structs import GulpUserPermission
from gulp.api.collab.user_session import GulpUserSession
from gulp.api.collab_api import GulpCollab
from gulp.api.server.structs import APIDependencies
from gulp.api.server_api import GulpServer
from gulp.plugin import GulpPluginBase, GulpPluginType


class Plugin(GulpPluginBase):
    """Serve the Graylog discovery request in the GULP main process."""

    @override
    def type(self) -> GulpPluginType:
        """Classify the connection helper as a server extension."""
        return GulpPluginType.EXTENSION

    @override
    def display_name(self) -> str:
        """Identify the extension in the plugin list."""
        return "Graylog connection"

    @override
    def depends_on(self) -> list[str]:
        """Require the configuration store and matching external plugin."""
        return ["__shared_object", "query_graylog"]

    @override
    async def post_init(self, **kwargs: Any) -> None:
        """Seed settings and register discovery once in the main process."""
        if self.is_running_in_main_process():
            external = await GulpPluginBase.load("query_graylog", run_post_init=False)
            try:
                await external.seed_configuration()
            finally:
                await external.unload()
            GulpServer.get_instance().add_api_route(
                "/graylog/streams",
                self.streams,
                methods=["GET"],
                response_model=JSendResponse,
                response_model_exclude_none=True,
                tags=["query"],
                summary="List accessible Graylog streams for an operation.",
            )
        await super().post_init(**kwargs)

    async def streams(
        self,
        token: Annotated[str, Depends(APIDependencies.param_token)],
        operation_id: Annotated[str, Depends(APIDependencies.param_operation_id)],
        req_id: Annotated[str, Depends(APIDependencies.ensure_req_id_optional)],
        page: Annotated[int, Query(ge=1)] = 1,
        per_page: Annotated[int, Query(ge=1, le=100)] = 50,
        query: Annotated[str, Query(max_length=500)] = "",
    ) -> JSendResponse:
        """Check operation access before connecting with the server-managed token."""
        try:
            async with GulpCollab.get_instance().session() as sess:
                operation = await GulpOperation.get_by_id(sess, operation_id)
                await GulpUserSession.check_token(
                    sess,
                    token,
                    permission=GulpUserPermission.READ,
                    obj=operation,
                )
            external = await GulpPluginBase.load("query_graylog", run_post_init=False)
            try:
                result = await external.list_streams(page, per_page, query)
            finally:
                await external.unload()
        except JSendException as exc:
            exc.req_id = req_id
            raise
        except HTTPException:
            raise
        except Exception as exc:
            raise JSendException(req_id=req_id) from exc
        return JSendResponse.success(req_id=req_id, data=result)
