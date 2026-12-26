"""Values and safe exception types shared across the HTTP and Worker boundaries."""

from __future__ import annotations

import sqlite3
from importlib.metadata import version

from pydantic import BaseModel, ConfigDict, JsonValue, ValidationError

from investorch import portfolio
from investorch.application import portfolios
from investorch.backtest.errors import ENGINE_CAUSE, BacktestDataError, BacktestStrategyError
from investorch.backtest.parameters import BacktestOverrides
from investorch.config import ConfigChangedError, ConfigError, InstanceError
from investorch.config_schema import PositiveNumber
from investorch.maintenance.scope import BackupError

VERSION = version("investorch")
PREFIX = "/v1"


class ServiceError(RuntimeError):
    def __init__(self, code: str, message: str, *, exit_code: int = 4, details: dict | None = None):
        super().__init__(message)
        self.code = code
        self.exit_code = exit_code
        self.details = details or {}


_ERRORS = {
    cls.__name__: cls
    for cls in (
        ValueError,
        RuntimeError,
        TypeError,
        FileNotFoundError,
        ModuleNotFoundError,
        sqlite3.OperationalError,
        InstanceError,
        ConfigError,
        ConfigChangedError,
        BackupError,
        BacktestDataError,
        BacktestStrategyError,
        portfolio.PortfolioStorageError,
        portfolio.PortfolioSchemaError,
        portfolio.PortfolioNotFoundError,
        portfolio.PortfolioAlreadyExistsError,
        portfolio.PortfolioDataError,
        portfolio.PortfolioConflictError,
        portfolio.PortfolioSequenceConflictError,
        portfolio.PortfolioDomainError,
        portfolio.InsufficientPositionError,
        portfolio.CurrencyMismatchError,
        portfolio.InvalidLedgerError,
        portfolio.InvalidVoidError,
        portfolios.PortfolioOperationError,
        portfolios.PortfolioAlreadyActiveError,
        portfolios.PortfolioAlreadyArchivedError,
        portfolios.PortfolioAlreadyInitializedError,
        portfolios.PortfolioArchivedError,
        portfolios.PortfolioCorrectionError,
        portfolios.PortfolioSequenceRetryExhaustedError,
        portfolios.PortfolioTransferCurrencyError,
    )
}


def encode_error(exc: Exception) -> dict:
    """Send only known failure fields. Never send tracebacks, request bodies or validation input."""
    if isinstance(exc, ServiceError):
        return {
            "type": "ServiceError",
            "message": str(exc),
            "code": exc.code,
            "exit_code": exc.exit_code,
            "details": exc.details,
        }
    if isinstance(exc, ValidationError):
        return {"type": "ValidationError", "message": "Invalid request fields."}
    name = type(exc).__name__
    if type(exc) is not _ERRORS.get(name):
        name, message = "RuntimeError", "Core operation failed. Check saved records before retrying."
    else:
        message = str(exc)
    result = {"type": name, "message": message}
    if isinstance(exc, ConfigError):
        result["errors"] = exc.errors
    if isinstance(exc, ModuleNotFoundError):
        result["name"] = exc.name
    if isinstance(exc, sqlite3.OperationalError):
        result["sqlite_errorcode"] = getattr(exc, "sqlite_errorcode", None)
    notes = [n for n in getattr(exc, "__notes__", ()) if n.startswith(("Backtest artifacts: ", ENGINE_CAUSE))]
    if notes:
        result["notes"] = notes
    return result


def decode_error(data: dict) -> Exception:
    name = data["type"]
    if name == "ServiceError":
        return ServiceError(data["code"], data["message"], exit_code=data["exit_code"], details=data["details"])
    if name == "ValidationError":
        return ValidationError.from_exception_data("Invalid request fields", [])
    error = _ERRORS.get(name, RuntimeError)(data["message"])
    if isinstance(error, ConfigError):
        error.errors = data.get("errors", [])
    if isinstance(error, ModuleNotFoundError):
        error.name = data.get("name")
    if isinstance(error, sqlite3.OperationalError):
        error.sqlite_errorcode = data.get("sqlite_errorcode")
    for note in data.get("notes", []):
        error.add_note(note)
    return error


class Receipt(BaseModel):
    data: JsonValue


class ErrorDetail(BaseModel):
    model_config = ConfigDict(extra="allow")
    type: str
    message: str


class Failure(BaseModel):
    error: ErrorDetail


class Request(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, allow_inf_nan=False)


class Stop(Request):
    wait: bool = False
    force: bool = False


class Update(Request):
    changes: dict
    reset_keys: list[str] | None = None
    expected: str | None = None


class Reserve(Request):
    value: str


class Submit(Request):
    strategy_path: str
    start_date: str
    end_date: str
    initial_cash: PositiveNumber | None = None
    benchmark: str | None = None
    parameters: BacktestOverrides | None = None

    def to_payload(self) -> dict:
        """Preserve explicit null overrides and leave omitted keys out of the submission."""
        return self.model_dump(mode="json", exclude_unset=True)


class Run(Request):
    run_id: str


class Inspect(Request):
    symbols: list[str] | None = None
