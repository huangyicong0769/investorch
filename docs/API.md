# Python API

Use `investorch.api` for typed domain objects, portfolio services, backtests and maintenance. Use `Client` in blocking scripts and `AsyncClient` in an event loop. The [CLI](CLI.md) is the supported integration for a shell-capable agent.

## First use

```python
import asyncio
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory

from investorch.api import AsyncClient, Client, InstrumentId, TradeSide, init_core


async def example(root: Path):
    core = AsyncClient(root=root)
    ops = core.portfolios
    portfolio = await ops.create(name="Demo", base_currency="CNY")
    await ops.initialize(portfolio.id, cash=Decimal("10000.00"), source="example")
    result = await ops.record_trade(
        portfolio.id,
        instrument=InstrumentId("600000", "SH"),
        side=TradeSide.BUY,
        quantity=Decimal("100"),
        price=Decimal("10.20"),
        commission=Decimal("5.00"),
        tax=Decimal("0"),
        other_fee=Decimal("0"),
        source="example",
    )
    state = await ops.get_state(portfolio.id)
    assert state.cash["CNY"] == Decimal("8975.00")
    assert state == result.states[portfolio.id]
    return portfolio.id, result.operation_id


with TemporaryDirectory() as directory:
    root = Path(directory).resolve()
    init_core(root=root)
    client = Client(root)
    try:
        portfolio_id, operation_id = asyncio.run(example(root))
        assert client.portfolios.get_state(portfolio_id).cash["CNY"] == Decimal("8975.00")
        print(operation_id)
    finally:
        # This example owns a disposable instance.
        client.service.stop(wait=True)
```

`init_core(root=..., workspace=..., state=...)` is offline. It creates or checks storage and returns a `CoreConfig`. For an existing v6 instance replace `open_core(root=root)` with `Client(root)` or `AsyncClient(root)`. Construction, imports and `service.status()` leave the service stopped. The first business operation starts it if needed. All async group methods require `await`, including settings and backtests. Clients can exit immediately. Stop a shared service only during coordinated maintenance.

## Migration and command map

The table maps [CLI commands](CLI.md) to the two SDKs. Portfolio and backtest method names are the corresponding `POST /v1/portfolio/<method>` and `POST /v1/backtest/<method>` routes unless qualified below. Export the schema with `investorch service openapi --json` and read `data`. The transport supplies the instance start time, Core version and any required local credential.

| Entry | SDK and execution |
| --- | --- |
| `portfolio list`, `show`, `ledger` | `portfolios.list`, `get` plus `get_state`, `list_ledger` |
| `create`, `update`, `archive`, `restore` | `create`, `update_metadata`, `archive`, `restore` |
| `initialize`, `trade`, `cash-flow`, `income` | `initialize`, `record_trade`, `record_cash_flow`, `record_income` |
| `adjust-position`, `adjust-cash`, `correct` | `adjust_position`, `adjust_cash`, `correct_entry` |
| `transfer-position`, `transfer-cash` | `transfer_position`, `transfer_cash` |
| Account attribution and brokers (Python) | `get_state_with_attribution`, `get_account_state`, `create_broker`, `get_broker`, `list_brokers`, `create_broker_account`, `get_broker_account`, `list_broker_accounts` |
| `backtest inspect`, `list`, `status`, `show`, `cancel` | Same names under `backtests` |
| `backtest run --detach`, `wait`, `run` | `submit`, client polling of `status`, or `submit` followed by `wait` and `result` |
| `config show`, `set`, `reset`, `reload` | `settings.snapshot` and `saved` use `config/snapshot`. `update_many` uses `config/update`. `reload` and `reserve_workspace_path` use `config/reload` and `config/reserve` |
| `service status`, `start`, `stop`, `restart` | `service` methods use local discovery, process launch and the `service/status` and `service/stop` routes |
| `init`, `migrate instance`, `migrate portfolio` | Offline `init_core`, `migrate_instance`, `migrate_portfolio`. `open_instance` validates local storage |
| `backup create`, `verify`, `restore` | Offline `create_backup`, `verify_backup`, `restore_backup` |
| `doctor`, `upgrade check` | `doctor_checks` and `doctor_exit_code`, read-only local checks and a service probe |
| Help, `version`, `service openapi`, `config schema` | Local metadata and schemas including `config_schema()`. Domain types, projections and request adapters stay local |
| `data` | Local CNEquity process, independent of the service |

Use [typed operations](Portfolio_Application_Operations.md) with `Decimal` and timezone-aware `datetime` values. Provide `source` for economic writes. `external_ref` carries provenance and offers no deduplication guarantee. Replace database-path helpers such as `get_portfolio_state_with_attribution` with the corresponding client method. Replace direct `create_portfolio` and `update_portfolio_metadata` calls with `portfolios.create` and `update_metadata`. Low-level `init_portfolio_storage`, `append_ledger_operation` and `rebuild_portfolio_projection` are outside the public API. Keep storage work offline and preserve transfer pairs.

Use `current = client.settings.snapshot()` for effective values. `current.saved()` returns saved values for the same revision. `client.settings.update_many({"backtest.stock_t1": False}, expected=current)` returns saved values with `restart_required`. To reset, pass `{}` and `reset_keys=["backtest.stock_t1"]`. Handle `ConfigChangedError` by inspecting the external change and coordinating a reload.

`client.backtests.submit("fixture.py", "2025-01-06", "2025-01-10", parameters=BacktestOverrides(slippage=0.001))` returns a dictionary containing `run_id`. Save it with the root. `wait(run_id, timeout=60)` returns a terminal status or raises `ServiceError` with code `WAIT_TIMEOUT`. Only `cancel(run_id)` requests cancellation. `run` accepts the same arguments as `submit` and waits for the result. Run only trusted strategies. Read [Worker and input semantics](workers.md) before comparing runs.

Both `backtests.run` and `backtests.show` return the resolved Core request in `runtime` and the
[engine observation](Configuration.md#checking-the-engine) in `engine_runtime`. A missing observation
is `None`. Review `diagnostics` and the trades before comparing results.

### Position transfers

Call `await ops.transfer_position(source_portfolio_id=a.id, destination_portfolio_id=b.id, instrument=stock, quantity=Decimal("100"), source="statement")`.
The optional `effective_at` sets the economic time. As of 0.4.1, omit `transferred_cost` from Python and CLI
requests. Core calculates it for both entries. The incoming entry's `payload.snapshot.components()` expands the
saved quantities and costs by acquisition ID as exact fractions. An unknown cost is `None`. Position and transfer
objects expose `exact_cost` for reconciliation. The ordinary state receipt shows decimal quantities and costs.

## Failures and maintenance

Catch `ConfigError`, `InstanceError` and `PortfolioStorageError` around instance handling. Handle `PortfolioOperationError` and `PortfolioDomainError` for rejected operations. Use the specific exception classes in `investorch.api.__all__` when distinguishing an archived portfolio, missing row or sequence conflict. If a writer stops before returning, inspect the ledger before any retry.

`migrate_instance(root=..., dry_run=True)` reports old settings and paths. `migrate_portfolio(path, dry_run=True)` inspects an individual database. Read the `safe` field before proceeding. `doctor_checks(root=...)` and `doctor_exit_code(checks)` implement offline checks. `create_backup(CoreConfig.load(root), output)`, `verify_backup(output)` and `restore_backup(output, destination)` provide the offline [archive contract](Backup_and_Recovery.md). The optional host supplies its own redacted settings for full archives.

A service holds the instance lock, serializes ledger mutations and keeps accepted writes alive through disconnects. For `ServiceError` with code `OUTCOME_UNKNOWN`, inspect the ledger or task list before considering another submission. Configuration publication is serialized separately. Use `service.status()` to check ongoing work before stopping Core for offline maintenance.
