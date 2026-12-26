"""Local HTTP adapter. Only explicitly registered business commands can be dispatched."""

import asyncio
import logging
import secrets
import time
from collections.abc import Callable

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse

from investorch.application.backtests import BacktestOperations
from investorch.application.portfolios import PortfolioOperations
from investorch.application.settings import Settings
from investorch.config import CoreConfig
from investorch.contracts import ledger, rpc
from investorch.contracts.endpoint import Endpoint, environment

log = logging.getLogger("investorch.service")

SETTINGS = {"snapshot": rpc.Request, "update": rpc.Update, "reload": rpc.Request, "reserve": rpc.Reserve}
BACKTESTS = {
    "inspect": rpc.Inspect,
    "submit": rpc.Submit,
    "list": rpc.Request,
    "status": rpc.Run,
    "show": rpc.Run,
    "cancel": rpc.Run,
    "result": rpc.Run,
}


class Instance:
    def __init__(self, config: CoreConfig, tasks, endpoint: Endpoint):
        self.endpoint = endpoint
        self.settings = Settings(config)
        self.portfolios = PortfolioOperations(config=config)
        self.tasks = tasks
        self.stopping = False
        self.shutdown = asyncio.Event()
        self.pending: set[asyncio.Task] = set()
        self.drain: asyncio.Task | None = None
        self.submitting = 0

    def status(self):
        return {
            "state": "stopping" if self.stopping else "running",
            "service": {
                **environment(),
                "started_at": self.endpoint.started_at,
                "transport": "tcp-loopback" if self.endpoint.port else "uds",
            },
            "restart_required": self.settings.pending,
            "in_flight": len(self.pending),
            "queue": self.tasks.diagnostics(),
        }

    async def _finish(self, force: bool):
        if self.pending:
            await asyncio.gather(*self.pending, return_exceptions=True)
        await self.tasks.close(force=force)
        self.shutdown.set()

    def stop(self, options: rpc.Stop):
        if options.force and options.wait:
            raise ValueError("Choose wait or force.")
        if not self.stopping:
            info = self.tasks.diagnostics()
            if (info["running"] or info["queued"] or self.submitting) and not (options.force or options.wait):
                raise rpc.ServiceError("SERVICE_BUSY", "Backtests are active. Check the queue or stop with --wait.")
            self.stopping = True
            self.drain = asyncio.create_task(self._finish(options.force))
        return self.status()

    async def _execute(self, group: str, command: str, body: rpc.Request):
        if group == "portfolio":
            method = getattr(self.portfolios, command)
            return ledger.encode_result(await method(**ledger.arguments(body)))
        if group == "config":
            return await self.settings.execute(command, body, self.tasks.configure)
        if command == "inspect":
            backtests = BacktestOperations(config=self.settings.active)
            return await asyncio.to_thread(backtests.inspect, body.symbols)
        return await getattr(self.tasks, command)(**dict(body))

    def _complete(self, task: asyncio.Task):
        self.pending.discard(task)
        if not task.cancelled():
            task.exception()  # Consume failures even if the waiting socket disappeared.

    async def dispatch(self, group: str, command: str, body: rpc.Request):
        if group == "service":
            return self.stop(body) if command == "stop" else self.status()
        if self.stopping:
            raise rpc.ServiceError(
                "SERVICE_STOPPING", "Core is draining. Check service status before starting new work."
            )
        # Keep a strong reference and wait for every accepted operation at shutdown.
        # A cancelled HTTP request must not interrupt a transaction or setting publication.
        task = asyncio.create_task(self._execute(group, command, body))
        self.pending.add(task)
        task.add_done_callback(self._complete)
        if group == "backtest" and command == "submit":
            self.submitting += 1
            task.add_done_callback(self._submitted)
        return await asyncio.shield(task)

    def _submitted(self, _):
        self.submitting -= 1


def failure(error: Exception, status: int = 400):
    return JSONResponse({"error": rpc.encode_error(error)}, status_code=status)


def create_app(instance: Instance | None = None) -> FastAPI:
    """Build a schema without a live instance or attach a single initialized owner."""
    app = FastAPI(
        title="InvestOrch Local Core",
        version=rpc.VERSION,
        description="Local RPC over owner-only Unix sockets, or authenticated Windows loopback. "
        "Use the SDK to discover the endpoint and supply the instance, version and Windows bearer headers.",
        responses={status: {"model": rpc.Failure} for status in (400, 403, 409, 422)},
        docs_url=None,
        redoc_url=None,
        openapi_url=None,
        redirect_slashes=False,
    )

    @app.middleware("http")
    async def guard(request: Request, call_next):
        endpoint = instance.endpoint
        if endpoint.token is not None and not secrets.compare_digest(
            request.headers.get("authorization", "").encode(), ("Bearer " + endpoint.token).encode()
        ):
            return failure(rpc.ServiceError("SERVICE_AUTH", "Invalid local service credentials."), 403)
        if (
            request.url.path not in {"/v1/service/status", "/v1/service/stop"}
            and request.headers.get("x-investorch-version") != rpc.VERSION
        ):
            return failure(
                rpc.ServiceError(
                    "VERSION_MISMATCH", "Core versions differ. Use service restart after checking active tasks."
                ),
                409,
            )
        if request.headers.get("x-investorch-instance") != endpoint.started_at:
            return failure(
                rpc.ServiceError(
                    "INSTANCE_CHANGED", "The service restarted. Check the operation outcome before retrying."
                ),
                409,
            )
        return await call_next(request)

    @app.exception_handler(RequestValidationError)
    async def invalid(request: Request, exc: RequestValidationError):
        return failure(ValueError("Invalid RPC input. Check the command fields, types and timestamp offsets."), 422)

    def handler(group: str, command: str, model: type[rpc.Request]) -> Callable:
        async def execute(body: model):
            start = time.monotonic()
            result = "ok"
            try:
                return JSONResponse({"data": await instance.dispatch(group, command, body)})
            except Exception as exc:
                result = type(exc).__name__
                return failure(exc)
            finally:
                log.info(
                    "rpc %s.%s result=%s duration_ms=%.2f", group, command, result, (time.monotonic() - start) * 1000
                )

        return execute

    for group, commands in (
        ("service", {"status": rpc.Request, "stop": rpc.Stop}),
        ("config", SETTINGS),
        ("portfolio", ledger.COMMANDS),
        ("backtest", BACKTESTS),
    ):
        for command, model in commands.items():
            app.add_api_route(
                f"{rpc.PREFIX}/{group}/{command}",
                handler(group, command, model),
                methods=["POST"],
                response_model=rpc.Receipt,
                openapi_extra={
                    "parameters": [
                        {
                            "name": "x-investorch-instance",
                            "in": "header",
                            "required": True,
                            "schema": {"type": "string"},
                        },
                        {
                            "name": "x-investorch-version",
                            "in": "header",
                            "required": group != "service",
                            "schema": {"type": "string"},
                        },
                    ]
                },
                operation_id=f"{group}_{command}",
                tags=[group],
                name=f"{group} {command}",
            )
    return app
