"""Supported Python entry points. Opening an instance never creates or migrates it."""

from __future__ import annotations

from pathlib import Path

from investorch.application.portfolios import (
    PortfolioAlreadyActiveError,
    PortfolioAlreadyArchivedError,
    PortfolioAlreadyInitializedError,
    PortfolioArchivedError,
    PortfolioCorrectionError,
    PortfolioMutationResult,
    PortfolioOperationError,
    PortfolioSequenceRetryExhaustedError,
    PortfolioTransferCurrencyError,
)
from investorch.backtest.errors import BacktestDataError, BacktestStrategyError, unwrap_backtest_error
from investorch.backtest.parameters import BacktestOverrides
from investorch.client import AsyncBacktests, AsyncClient, AsyncPortfolios, Backtests, Client, Portfolios
from investorch.config import ConfigChangedError, ConfigError, CoreConfig, InstanceError
from investorch.config_schema import (
    BacktestConfig,
    BacktestRuntimeConfig,
    BusinessConfig,
    CNEquityConfig,
    PathsConfig,
    PortfolioToolsConfig,
    resolve_under_root,
)
from investorch.contracts.rpc import ServiceError
from investorch.maintenance.archive import restore_backup, verify_backup
from investorch.maintenance.backup import HostBackup, create_backup
from investorch.maintenance.diagnostics import doctor_checks, doctor_exit_code
from investorch.maintenance.instance import initialize_instance, migrate_instance, open_instance
from investorch.maintenance.instance import migrate_database as migrate_portfolio
from investorch.maintenance.scope import BackupError
from investorch.portfolio import (
    LATEST_SCHEMA_VERSION,
    Broker,
    BrokerAccount,
    CashAdjustment,
    CashFlow,
    CashTransfer,
    CurrencyMismatchError,
    HoldingState,
    Income,
    InstrumentId,
    InsufficientPositionError,
    InvalidLedgerError,
    InvalidVoidError,
    LedgerEntry,
    LedgerEntryType,
    LegacyLiveDeploymentActiveError,
    LegacyPortfolioMigrationRequiredError,
    OpeningCash,
    OpeningPosition,
    Portfolio,
    PortfolioAccountState,
    PortfolioAlreadyExistsError,
    PortfolioConflictError,
    PortfolioDataError,
    PortfolioDomainError,
    PortfolioNotFoundError,
    PortfolioSchemaError,
    PortfolioSequenceConflictError,
    PortfolioState,
    PortfolioStateWithAttribution,
    PortfolioStatus,
    PortfolioStorageError,
    PositionAdjustment,
    PositionTransfer,
    StrategyBinding,
    Trade,
    TradeSide,
    TransferDirection,
    UnsupportedPortfolioSchemaError,
    Void,
    project_portfolio,
    project_portfolio_with_attribution,
)
from investorch.portfolio.domain import LedgerPayload
from investorch.portfolio.migration import MigrationReport
from investorch.portfolio_presentation import (
    serialize_ledger_entry,
    serialize_portfolio,
    serialize_portfolio_state,
    serialize_portfolio_summary,
)


def config_schema() -> dict:
    """Return the business schema without starting a service."""
    return BusinessConfig.model_json_schema()


def init_core(
    *,
    root: str | Path | None = None,
    workspace: str | None = None,
    state: str | None = None,
    from_config_only: bool = False,
) -> CoreConfig:
    """Initialize an offline instance. Use Client or AsyncClient for business calls."""
    return initialize_instance(root, workspace=workspace, state=state, from_config_only=from_config_only)


__all__ = [
    "LATEST_SCHEMA_VERSION",
    "AsyncBacktests",
    "AsyncClient",
    "AsyncPortfolios",
    "BacktestConfig",
    "BacktestDataError",
    "BacktestOverrides",
    "BacktestRuntimeConfig",
    "BacktestStrategyError",
    "Backtests",
    "BackupError",
    "Broker",
    "BrokerAccount",
    "CNEquityConfig",
    "CashAdjustment",
    "CashFlow",
    "CashTransfer",
    "Client",
    "ConfigChangedError",
    "ConfigError",
    "CoreConfig",
    "CurrencyMismatchError",
    "HoldingState",
    "HostBackup",
    "Income",
    "InstanceError",
    "InstrumentId",
    "InsufficientPositionError",
    "InvalidLedgerError",
    "InvalidVoidError",
    "LedgerEntry",
    "LedgerEntryType",
    "LedgerPayload",
    "LegacyLiveDeploymentActiveError",
    "LegacyPortfolioMigrationRequiredError",
    "MigrationReport",
    "OpeningCash",
    "OpeningPosition",
    "PathsConfig",
    "Portfolio",
    "PortfolioAccountState",
    "PortfolioAlreadyActiveError",
    "PortfolioAlreadyArchivedError",
    "PortfolioAlreadyExistsError",
    "PortfolioAlreadyInitializedError",
    "PortfolioArchivedError",
    "PortfolioConflictError",
    "PortfolioCorrectionError",
    "PortfolioDataError",
    "PortfolioDomainError",
    "PortfolioMutationResult",
    "PortfolioNotFoundError",
    "PortfolioOperationError",
    "PortfolioSchemaError",
    "PortfolioSequenceConflictError",
    "PortfolioSequenceRetryExhaustedError",
    "PortfolioState",
    "PortfolioStateWithAttribution",
    "PortfolioStatus",
    "PortfolioStorageError",
    "PortfolioToolsConfig",
    "PortfolioTransferCurrencyError",
    "Portfolios",
    "PositionAdjustment",
    "PositionTransfer",
    "ServiceError",
    "StrategyBinding",
    "Trade",
    "TradeSide",
    "TransferDirection",
    "UnsupportedPortfolioSchemaError",
    "Void",
    "config_schema",
    "create_backup",
    "doctor_checks",
    "doctor_exit_code",
    "init_core",
    "migrate_instance",
    "migrate_portfolio",
    "open_instance",
    "project_portfolio",
    "project_portfolio_with_attribution",
    "resolve_under_root",
    "restore_backup",
    "serialize_ledger_entry",
    "serialize_portfolio",
    "serialize_portfolio_state",
    "serialize_portfolio_summary",
    "unwrap_backtest_error",
    "verify_backup",
]
