"""Hand-written local clients with a common type-preserving Portfolio command adapter."""

from __future__ import annotations

import asyncio
import math
import time
from collections.abc import Awaitable, Callable
from dataclasses import replace
from functools import wraps
from inspect import signature
from pathlib import Path
from typing import Concatenate

from investorch.application.portfolios import PortfolioOperations
from investorch.backtest.parameters import BacktestOverrides
from investorch.client import transport
from investorch.config import CoreConfig, resolve_root
from investorch.config_schema import BusinessConfig
from investorch.contracts import ledger
from investorch.contracts.rpc import ServiceError, Submit


class _Group:
    def __init__(self, root: Path):
        self.root = root


def _request(method):
    name = method.__name__
    params = signature(method)
    if name not in ledger.COMMANDS:
        raise ValueError(f"Unregistered command {name}")

    def encode(*args, **kwargs):
        values = params.bind(None, *args, **kwargs).arguments
        del values["self"]
        return ledger.encode_arguments(values)

    return encode


def _sync[**P, T](
    method: Callable[Concatenate[PortfolioOperations, P], Awaitable[T]],
) -> Callable[Concatenate[Portfolios, P], T]:
    encode = _request(method)

    @wraps(method)
    def invoke(self, *args, **kwargs):
        values = encode(*args, **kwargs)
        data = transport.call(self.root, "portfolio/" + method.__name__, values)
        return ledger.decode_result(method.__name__, data)

    return invoke


def _async[**P, T](
    method: Callable[Concatenate[PortfolioOperations, P], Awaitable[T]],
) -> Callable[Concatenate[AsyncPortfolios, P], Awaitable[T]]:
    encode = _request(method)

    @wraps(method)
    async def invoke(self, *args, **kwargs):
        values = encode(*args, **kwargs)
        data = await transport.async_call(self.root, "portfolio/" + method.__name__, values)
        return ledger.decode_result(method.__name__, data)

    return invoke


def _snapshot(root: Path, payload: dict) -> CoreConfig:
    saved = CoreConfig.from_bytes(root, payload["source"].encode())
    return replace(
        saved,
        _values=BusinessConfig.model_validate(payload["values"]),
        restart_required=tuple(payload["restart_required"]),
    )


def _deadline(timeout):
    if timeout is None:
        return None
    if not math.isfinite(timeout) or timeout < 0:
        raise ValueError("timeout must be finite and non-negative")
    return time.monotonic() + timeout


def _delay(deadline, run_id):
    if deadline is None:
        return 0.25
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise ServiceError("WAIT_TIMEOUT", "Waiting ended. The backtest was not cancelled.", details={"run_id": run_id})
    return min(remaining, 0.25)


class Portfolios(_Group):
    """Typed ledger commands. Signatures come from the single application interface."""

    get = _sync(PortfolioOperations.get)
    list = _sync(PortfolioOperations.list)
    get_state = _sync(PortfolioOperations.get_state)
    list_ledger = _sync(PortfolioOperations.list_ledger)
    create = _sync(PortfolioOperations.create)
    update_metadata = _sync(PortfolioOperations.update_metadata)
    archive = _sync(PortfolioOperations.archive)
    restore = _sync(PortfolioOperations.restore)
    initialize = _sync(PortfolioOperations.initialize)
    record_trade = _sync(PortfolioOperations.record_trade)
    record_cash_flow = _sync(PortfolioOperations.record_cash_flow)
    record_income = _sync(PortfolioOperations.record_income)
    adjust_position = _sync(PortfolioOperations.adjust_position)
    adjust_cash = _sync(PortfolioOperations.adjust_cash)
    correct_entry = _sync(PortfolioOperations.correct_entry)
    transfer_position = _sync(PortfolioOperations.transfer_position)
    transfer_cash = _sync(PortfolioOperations.transfer_cash)
    get_state_with_attribution = _sync(PortfolioOperations.get_state_with_attribution)
    get_account_state = _sync(PortfolioOperations.get_account_state)
    create_broker = _sync(PortfolioOperations.create_broker)
    get_broker = _sync(PortfolioOperations.get_broker)
    list_brokers = _sync(PortfolioOperations.list_brokers)
    create_broker_account = _sync(PortfolioOperations.create_broker_account)
    get_broker_account = _sync(PortfolioOperations.get_broker_account)
    list_broker_accounts = _sync(PortfolioOperations.list_broker_accounts)


class Backtests(_Group):
    def _call(self, command: str, **body) -> dict:
        return transport.call(self.root, "backtest/" + command, body)

    def inspect(self, symbols: list[str] | None = None) -> dict:
        return self._call("inspect", symbols=symbols)

    def submit(
        self,
        strategy_path: str,
        start_date: str,
        end_date: str,
        initial_cash: float | None = None,
        benchmark: str | None = None,
        parameters: BacktestOverrides | None = None,
    ) -> dict:
        request = Submit(
            strategy_path=strategy_path,
            start_date=start_date,
            end_date=end_date,
            initial_cash=initial_cash,
            benchmark=benchmark,
            parameters=parameters,
        )
        return self._call("submit", **request.model_dump(mode="json"))

    def run(
        self,
        strategy_path: str,
        start_date: str,
        end_date: str,
        initial_cash: float | None = None,
        benchmark: str | None = None,
        parameters: BacktestOverrides | None = None,
    ) -> dict:
        item = self.submit(strategy_path, start_date, end_date, initial_cash, benchmark, parameters)
        self.wait(item["run_id"])
        return self._call("result", run_id=item["run_id"])

    def list(self) -> dict:
        return self._call("list")

    def show(self, run_id: str) -> dict:
        return self._call("show", run_id=run_id)

    def cancel(self, run_id: str) -> dict:
        return self._call("cancel", run_id=run_id)

    def status(self, run_id: str) -> dict:
        return self._call("status", run_id=run_id)

    def wait(self, run_id: str, timeout: float | None = None) -> dict:
        deadline = _deadline(timeout)
        while True:
            data = self.status(run_id)
            if data["status"] not in {"QUEUED", "RUNNING"}:
                return data
            time.sleep(_delay(deadline, run_id))


class Settings(_Group):
    def _call(self, command: str, **body) -> dict:
        return transport.call(self.root, "config/" + command, body)

    def snapshot(self) -> CoreConfig:
        return _snapshot(self.root, self._call("snapshot"))

    def saved(self) -> CoreConfig:
        return (self.snapshot()).saved()

    def reload(self) -> dict:
        data = self._call("reload")
        return {"values": data["values"], "restart_required": data["restart_required"]}

    def update_many(
        self, changes: dict, *, reset_keys: list[str] | None = None, expected: CoreConfig | None = None
    ) -> CoreConfig:
        payload = self._call(
            "update", changes=changes, reset_keys=reset_keys, expected=expected.revision if expected else None
        )
        return _snapshot(self.root, payload).saved()

    def reserve_workspace_path(self, value: str) -> None:
        self._call("reserve", value=value)


class Service(_Group):
    def status(self) -> dict:
        return transport.status(self.root)

    def start(self) -> dict:
        return transport.start(self.root)

    def stop(self, *, wait: bool = False, force: bool = False) -> dict:
        return transport.stop(self.root, wait=wait, force=force)

    def restart(self, *, wait: bool = False, force: bool = False) -> dict:
        return transport.restart(self.root, wait=wait, force=force)


class Client:
    """Resolve paths locally. Only business calls or an explicit start launch a service."""

    def __init__(self, root: str | Path | None = None):
        self.root = resolve_root(root)
        self.portfolios = Portfolios(self.root)
        self.backtests = Backtests(self.root)
        self.settings = Settings(self.root)
        self.service = Service(self.root)


class AsyncPortfolios(_Group):
    """Typed ledger commands. Signatures come from the single application interface."""

    get = _async(PortfolioOperations.get)
    list = _async(PortfolioOperations.list)
    get_state = _async(PortfolioOperations.get_state)
    list_ledger = _async(PortfolioOperations.list_ledger)
    create = _async(PortfolioOperations.create)
    update_metadata = _async(PortfolioOperations.update_metadata)
    archive = _async(PortfolioOperations.archive)
    restore = _async(PortfolioOperations.restore)
    initialize = _async(PortfolioOperations.initialize)
    record_trade = _async(PortfolioOperations.record_trade)
    record_cash_flow = _async(PortfolioOperations.record_cash_flow)
    record_income = _async(PortfolioOperations.record_income)
    adjust_position = _async(PortfolioOperations.adjust_position)
    adjust_cash = _async(PortfolioOperations.adjust_cash)
    correct_entry = _async(PortfolioOperations.correct_entry)
    transfer_position = _async(PortfolioOperations.transfer_position)
    transfer_cash = _async(PortfolioOperations.transfer_cash)
    get_state_with_attribution = _async(PortfolioOperations.get_state_with_attribution)
    get_account_state = _async(PortfolioOperations.get_account_state)
    create_broker = _async(PortfolioOperations.create_broker)
    get_broker = _async(PortfolioOperations.get_broker)
    list_brokers = _async(PortfolioOperations.list_brokers)
    create_broker_account = _async(PortfolioOperations.create_broker_account)
    get_broker_account = _async(PortfolioOperations.get_broker_account)
    list_broker_accounts = _async(PortfolioOperations.list_broker_accounts)


class AsyncBacktests(_Group):
    async def _call(self, command: str, **body) -> dict:
        return await transport.async_call(self.root, "backtest/" + command, body)

    async def inspect(self, symbols: list[str] | None = None) -> dict:
        return await self._call("inspect", symbols=symbols)

    async def submit(
        self,
        strategy_path: str,
        start_date: str,
        end_date: str,
        initial_cash: float | None = None,
        benchmark: str | None = None,
        parameters: BacktestOverrides | None = None,
    ) -> dict:
        request = Submit(
            strategy_path=strategy_path,
            start_date=start_date,
            end_date=end_date,
            initial_cash=initial_cash,
            benchmark=benchmark,
            parameters=parameters,
        )
        return await self._call("submit", **request.model_dump(mode="json"))

    async def run(
        self,
        strategy_path: str,
        start_date: str,
        end_date: str,
        initial_cash: float | None = None,
        benchmark: str | None = None,
        parameters: BacktestOverrides | None = None,
    ) -> dict:
        item = await self.submit(strategy_path, start_date, end_date, initial_cash, benchmark, parameters)
        await self.wait(item["run_id"])
        return await self._call("result", run_id=item["run_id"])

    async def list(self) -> dict:
        return await self._call("list")

    async def show(self, run_id: str) -> dict:
        return await self._call("show", run_id=run_id)

    async def cancel(self, run_id: str) -> dict:
        return await self._call("cancel", run_id=run_id)

    async def status(self, run_id: str) -> dict:
        return await self._call("status", run_id=run_id)

    async def wait(self, run_id: str, timeout: float | None = None) -> dict:
        deadline = _deadline(timeout)
        while True:
            data = await self.status(run_id)
            if data["status"] not in {"QUEUED", "RUNNING"}:
                return data
            await asyncio.sleep(_delay(deadline, run_id))


class AsyncSettings(_Group):
    async def _call(self, command: str, **body) -> dict:
        return await transport.async_call(self.root, "config/" + command, body)

    async def snapshot(self) -> CoreConfig:
        return _snapshot(self.root, await self._call("snapshot"))

    async def saved(self) -> CoreConfig:
        return (await self.snapshot()).saved()

    async def reload(self) -> dict:
        data = await self._call("reload")
        return {"values": data["values"], "restart_required": data["restart_required"]}

    async def update_many(
        self, changes: dict, *, reset_keys: list[str] | None = None, expected: CoreConfig | None = None
    ) -> CoreConfig:
        payload = await self._call(
            "update", changes=changes, reset_keys=reset_keys, expected=expected.revision if expected else None
        )
        return _snapshot(self.root, payload).saved()

    async def reserve_workspace_path(self, value: str) -> None:
        await self._call("reserve", value=value)


class AsyncService(_Group):
    async def status(self) -> dict:
        return await asyncio.to_thread(transport.status, self.root)

    async def start(self) -> dict:
        return await asyncio.to_thread(transport.start, self.root)

    async def stop(self, *, wait: bool = False, force: bool = False) -> dict:
        return await asyncio.to_thread(transport.stop, self.root, wait=wait, force=force)

    async def restart(self, *, wait: bool = False, force: bool = False) -> dict:
        return await asyncio.to_thread(transport.restart, self.root, wait=wait, force=force)


class AsyncClient:
    """Resolve paths locally. Only business calls or an explicit start launch a service."""

    def __init__(self, root: str | Path | None = None):
        self.root = resolve_root(root)
        self.portfolios = AsyncPortfolios(self.root)
        self.backtests = AsyncBacktests(self.root)
        self.settings = AsyncSettings(self.root)
        self.service = AsyncService(self.root)
