"""Commands for RQAlpha data coverage, execution and saved results."""

import argparse
import json
from typing import Any

from pydantic import ValidationError

from investorch.backtest.errors import ENGINE_CAUSE, BacktestDataError, BacktestStrategyError
from investorch.backtest.parameters import BacktestOverrides
from investorch.cli.common import CliError, read_object
from investorch.contracts.rpc import ServiceError


def add_commands(subparsers) -> None:
    parser = subparsers.add_parser("backtest", help="Inspect market data, run a strategy or read a saved backtest")
    actions = parser.add_subparsers(dest="backtest_action", required=True)
    inspect = actions.add_parser("inspect", help="Check local RQAlpha metadata and observed daily bars")
    inspect.add_argument(
        "--symbol",
        action="append",
        dest="symbols",
        metavar="ID",
        help="Canonical RQAlpha ID (repeat for multiple instruments). Omit for aggregate stock coverage.",
    )
    run = actions.add_parser(
        "run",
        help="Run a trusted Workspace strategy and save the result",
        description="Run the submitted entry snapshot in a dedicated Worker. Keep its dependencies and data stable.",
    )
    run.add_argument("--detach", action="store_true", help="Return the accepted run ID without waiting")
    actions.add_parser("list", help="List saved tasks in this instance")
    for command in ("status", "wait", "cancel"):
        task = actions.add_parser(command, help=f"{command.capitalize()} a backtest by ID")
        task.add_argument("run_id", metavar="RUN_ID")
        if command == "wait":
            task.add_argument("--timeout", type=float, help="Stop waiting after this many seconds without cancelling")
    run.add_argument("strategy_path", metavar="FILE", help="Python strategy relative to the Workspace")
    run.add_argument("--start", required=True, metavar="DATE", help="First day in YYYY-MM-DD format")
    run.add_argument("--end", required=True, metavar="DATE", help="Last day in YYYY-MM-DD format")
    run.add_argument("--initial-cash", type=float, metavar="AMOUNT", help="Positive finite stock account cash")
    run.add_argument("--benchmark", metavar="ID", help="Canonical RQAlpha benchmark ID")
    run.add_argument(
        "--parameters",
        metavar="FILE",
        help="One-run JSON overrides relative to the caller's directory, or - for stdin. Null inherits a default.",
    )
    show = actions.add_parser("show", help="Read an existing backtest without running its strategy")
    show.add_argument("run_id", metavar="RUN_ID", help="ID returned by backtest run")


def execute(args: argparse.Namespace, core) -> dict[str, Any]:
    action = args.backtest_action
    api = core.backtests
    try:
        if action == "inspect":
            return api.inspect(args.symbols)
        if action == "list":
            return api.list()
        if action == "wait":
            return api.wait(args.run_id, timeout=args.timeout)
        if action in {"status", "cancel", "show"}:
            return getattr(api, action)(args.run_id)
        parameters = None
        if args.parameters is not None:
            parameters = BacktestOverrides.model_validate(read_object(args.parameters))
        method = api.submit if args.detach else api.run
        return method(
            args.strategy_path,
            args.start,
            args.end,
            initial_cash=args.initial_cash,
            benchmark=args.benchmark,
            parameters=parameters,
        )
    except (CliError, ServiceError):
        raise
    except Exception as error:
        raise _failure(action, error) from error


def _failure(action: str, error: Exception) -> CliError:
    details = {}
    engine_cause = None
    for note in reversed(getattr(error, "__notes__", ())):
        if not details and note.startswith("Backtest artifacts: "):
            artifacts = json.loads(note.removeprefix("Backtest artifacts: "))
            details = {"run_id": artifacts.pop("run_id"), "artifacts": artifacts}
        elif engine_cause is None and note.startswith(ENGINE_CAUSE):
            engine_cause = note.removeprefix(ENGINE_CAUSE)
    if isinstance(error, ValidationError):
        return CliError(
            "BACKTEST_PARAMETERS_INVALID", "Invalid backtest overrides. See config schema for allowed values."
        )
    if isinstance(error, ValueError) and (not details or str(error) == "start_date must be on or before end_date"):
        message = str(error).replace("inspect_rqalpha_data", "backtest inspect")
        return CliError("BACKTEST_INPUT_INVALID", message, details=details)
    if isinstance(error, FileNotFoundError) and not details and action != "inspect":
        if action in {"show", "status", "wait", "cancel"}:
            return CliError("BACKTEST_NOT_FOUND", "No saved backtest with this run ID.", exit_code=3)
        return CliError("STRATEGY_NOT_FOUND", "Strategy file not found in the Workspace.", exit_code=3)
    code = "BACKTEST_FAILED"
    message = "Backtest failed. Check the saved diagnostics and execution log."
    if isinstance(error, ModuleNotFoundError):
        code = "BACKTEST_DEPENDENCY_MISSING"
        if (error.name or "").split(".")[0] == "cnequity":
            message = "The configured CNEquity overlay requires the optional cnequity package."
        else:
            message = "A backtest dependency is missing. Check the RQAlpha installation."
    elif isinstance(error, BacktestStrategyError):
        code, message = "BACKTEST_STRATEGY_ERROR", str(error)
    elif isinstance(error, BacktestDataError):
        code, message = "BACKTEST_DATA_ERROR", str(error).replace("inspect_rqalpha_data", "backtest inspect")
    elif isinstance(error, FileNotFoundError):
        code = "BACKTEST_DATA_MISSING"
        message = "Required market data or configuration is missing."
        if str(error).startswith(("RQAlpha bundle not found", "CNEquity config not found")):
            message = str(error)
    elif action == "run" and details and engine_cause:
        message = engine_cause
    return CliError(code, message, exit_code=5, details=details)
