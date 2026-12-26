"""Wire models for PortfolioOperations. Use the canonical persisted payload for exact transfers."""

from __future__ import annotations

import json
from dataclasses import asdict, is_dataclass
from datetime import datetime
from decimal import Decimal, InvalidOperation
from fractions import Fraction
from typing import Annotated, Any, Literal

from pydantic import AfterValidator, Field, TypeAdapter

from investorch import portfolio as domain
from investorch.application.portfolios import PortfolioMutationResult, entry_type_for_payload
from investorch.contracts.rpc import Request
from investorch.portfolio.serialization import (
    deserialize_cost,
    deserialize_ledger_payload,
    serialize_cost,
    serialize_ledger_payload,
)
from investorch.portfolio_presentation import serialize_portfolio, serialize_portfolio_state


def _decimal(value: str) -> Decimal:
    try:
        amount = Decimal(value)
    except InvalidOperation:
        raise ValueError("Expected a decimal string.") from None
    if not amount.is_finite():
        raise ValueError("Expected a finite amount.")
    return amount


def _instant(value: str) -> datetime:
    instant = datetime.fromisoformat(value)
    if instant.utcoffset() is None:
        raise ValueError("Expected an ISO 8601 timestamp with offset.")
    return instant


Amount = Annotated[str, AfterValidator(_decimal)]
Instant = Annotated[str, AfterValidator(_instant)]


class Instrument(Request):
    code: str
    market: str


class Binding(Request):
    source_path: str
    parameters: dict


class Opening(Request):
    instrument: Instrument
    quantity: Amount
    total_cost: Amount | None


class ById(Request):
    portfolio_id: str


class Listing(Request):
    include_archived: bool = False


class Metadata(Request):
    name: str
    base_currency: str
    description: str | None = None
    strategy_binding: Binding | None = None


class Edit(ById):
    name: str | None = None
    description: str | None = None
    strategy_binding: Binding | None = None


class Provenance(Request):
    source: str
    effective_at: Instant | None = None
    external_ref: str | None = None


class Initialize(ById, Provenance):
    positions: list[Opening] = Field(default_factory=list)
    cash: Amount | None = None


class Fees(ById, Provenance):
    tax: Amount = "0"
    other_fee: Amount = "0"


class Trade(Fees):
    instrument: Instrument
    side: Literal["BUY", "SELL"]
    quantity: Amount
    price: Amount
    commission: Amount = "0"


class Flow(ById, Provenance):
    amount: Amount


class Income(Fees):
    gross_amount: Amount
    instrument: Instrument | None = None


class PositionAdjustment(ById, Provenance):
    instrument: Instrument
    resulting_quantity: Amount
    resulting_total_cost: Amount | None
    reason: str


class CashAdjustment(ById, Provenance):
    resulting_amount: Amount
    reason: str


class Replacement(Request):
    entry_type: Literal["OPENING_POSITION", "OPENING_CASH", "TRADE", "CASH_FLOW", "INCOME", "ADJUSTMENT"]
    payload: dict


class Correction(ById, Provenance):
    target_entry_id: str
    reason: str
    replacement_payload: Replacement


class Transfer(Provenance):
    source_portfolio_id: str
    destination_portfolio_id: str


class TransferCash(Transfer):
    amount: Amount


class TransferPosition(Transfer):
    instrument: Instrument
    quantity: Amount


class AccountState(ById):
    broker_account_id: str | None


class BrokerId(Request):
    broker_id: str


class AccountId(Request):
    broker_account_id: str


class Accounts(Request):
    broker_id: str | None = None


class BrokerData(Request):
    broker_id: str
    display_name: str
    created_at: Instant
    updated_at: Instant
    metadata: dict


class Broker(BrokerData):
    provider: str


class Account(BrokerData):
    broker_account_id: str
    external_account_id: str
    account_type: str


class AddBroker(Request):
    broker: Broker


class AddAccount(Request):
    account: Account


COMMANDS = {
    "list": Listing,
    "get": ById,
    "get_state": ById,
    "list_ledger": ById,
    "create": Metadata,
    "update_metadata": Edit,
    "archive": ById,
    "restore": ById,
    "initialize": Initialize,
    "record_trade": Trade,
    "record_cash_flow": Flow,
    "record_income": Income,
    "adjust_position": PositionAdjustment,
    "adjust_cash": CashAdjustment,
    "correct_entry": Correction,
    "transfer_position": TransferPosition,
    "transfer_cash": TransferCash,
    "get_state_with_attribution": ById,
    "get_account_state": AccountState,
    "create_broker": AddBroker,
    "create_broker_account": AddAccount,
    "list_brokers": Request,
    "list_broker_accounts": Accounts,
    "get_broker": BrokerId,
    "get_broker_account": AccountId,
}


def _primitive(value):
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, datetime):
        return value.isoformat()
    if is_dataclass(value):
        return asdict(value)
    raise TypeError("Unsupported portfolio field")


def encode_arguments(args: dict) -> dict:
    if "positions" in args:
        args["positions"] = list(args["positions"])
    if "replacement_payload" in args:
        payload = args["replacement_payload"]
        args["replacement_payload"] = {
            "entry_type": entry_type_for_payload(payload).value,
            "payload": json.loads(serialize_ledger_payload(payload)),
        }
    return json.loads(json.dumps(args, default=_primitive, allow_nan=False))


def arguments(request: Request) -> dict:
    """Restore only supplied values, preserving omitted versus explicitly cleared metadata."""
    args = {key: getattr(request, key) for key in request.model_fields_set}
    for key, model in (
        ("instrument", domain.InstrumentId),
        ("strategy_binding", domain.StrategyBinding),
        ("broker", domain.Broker),
        ("account", domain.BrokerAccount),
    ):
        if args.get(key) is not None:
            args[key] = model(**dict(args[key]))
    if "positions" in args:
        args["positions"] = [
            domain.OpeningPosition(domain.InstrumentId(**dict(row.instrument)), row.quantity, row.total_cost)
            for row in args["positions"]
        ]
    if "side" in args:
        args["side"] = domain.TradeSide(args["side"])
    if "replacement_payload" in args:
        item = args["replacement_payload"]
        args["replacement_payload"] = deserialize_ledger_payload(
            domain.LedgerEntryType(item.entry_type), json.dumps(item.payload), entry_id=args["target_entry_id"]
        )
    return args


def _entry(entry: domain.LedgerEntry) -> dict:
    return dict(
        entry_id=entry.entry_id,
        operation_id=entry.operation_id,
        portfolio_id=entry.portfolio_id,
        sequence=entry.sequence,
        entry_type=entry.entry_type.value,
        effective_at=entry.effective_at.isoformat(),
        recorded_at=entry.recorded_at.isoformat(),
        source=entry.source,
        external_ref=entry.external_ref,
        broker_account_id=entry.broker_account_id,
        payload=json.loads(serialize_ledger_payload(entry.payload)),
    )


def _state(state) -> dict:
    data = serialize_portfolio_state(state)
    for row in data["holdings"]:
        holding = state.holdings[domain.InstrumentId(**row["instrument"])]
        row["exact_cost"] = serialize_cost(holding.total_cost, holding.exact_cost)
    if isinstance(state, domain.PortfolioAccountState):
        data["broker_account_id"] = state.broker_account_id
    return data


def encode_result(value) -> Any:
    if isinstance(value, list):
        return [encode_result(row) for row in value]
    if isinstance(value, domain.Portfolio):
        return serialize_portfolio(value, include_timestamps=True)
    if isinstance(value, domain.LedgerEntry):
        return _entry(value)
    if isinstance(value, domain.PortfolioState | domain.PortfolioAccountState):
        return _state(value)
    if isinstance(value, domain.PortfolioStateWithAttribution):
        return {"aggregate": _state(value.aggregate), "accounts": [_state(row) for row in value.accounts.values()]}
    if isinstance(value, PortfolioMutationResult):
        return {
            "operation_id": value.operation_id,
            "entries": [_entry(row) for row in value.entries],
            "states": {key: _state(state) for key, state in value.states.items()},
        }
    if isinstance(value, domain.Broker | domain.BrokerAccount):
        return encode_arguments(asdict(value))
    if value is not None:
        raise TypeError("Missing portfolio result encoder")
    return None


def _read_entry(row: dict) -> domain.LedgerEntry:
    kind = domain.LedgerEntryType(row["entry_type"])
    return domain.LedgerEntry(
        **{
            **row,
            "entry_type": kind,
            "effective_at": datetime.fromisoformat(row["effective_at"]),
            "recorded_at": datetime.fromisoformat(row["recorded_at"]),
            "payload": deserialize_ledger_payload(kind, json.dumps(row["payload"]), entry_id=row["entry_id"]),
        }
    )


def _read_state(data: dict):
    holdings = {}
    for row in data["holdings"]:
        instrument = domain.InstrumentId(**row["instrument"])
        cost = deserialize_cost(row["exact_cost"])
        quantity = Decimal(row["quantity"])
        holdings[instrument] = (
            domain.HoldingState.from_exact(instrument, quantity, cost)
            if isinstance(cost, Fraction)
            else domain.HoldingState(instrument, quantity, cost)
        )
    cash = {currency: Decimal(amount) for currency, amount in data["cash"].items()}
    if "broker_account_id" in data:
        return domain.PortfolioAccountState(data["portfolio_id"], data["broker_account_id"], holdings, cash)
    return domain.PortfolioState(data["portfolio_id"], holdings, cash)


def decode_result(command: str, data: Any) -> Any:
    if isinstance(data, list):
        return [decode_result(command, row) for row in data]
    if data is None:
        return None
    if command in {"get", "list", "create", "update_metadata", "archive", "restore"}:
        return domain.Portfolio(
            data["portfolio_id"],
            data["name"],
            data["base_currency"],
            datetime.fromisoformat(data["created_at"]),
            datetime.fromisoformat(data["updated_at"]),
            data["description"],
            domain.PortfolioStatus(data["status"]),
            domain.StrategyBinding(**data["strategy_binding"]) if data["strategy_binding"] is not None else None,
        )
    if command == "list_ledger":
        return _read_entry(data)
    if command in {"get_state", "get_account_state"}:
        return _read_state(data)
    if command == "get_state_with_attribution":
        accounts = [_read_state(row) for row in data["accounts"]]
        return domain.PortfolioStateWithAttribution(
            _read_state(data["aggregate"]), {a.broker_account_id: a for a in accounts}
        )
    if command in {"list_brokers", "get_broker", "get_broker_account", "list_broker_accounts"}:
        return TypeAdapter(domain.BrokerAccount if "account" in command else domain.Broker).validate_python(data)
    return PortfolioMutationResult(
        data["operation_id"],
        tuple(_read_entry(row) for row in data["entries"]),
        {key: _read_state(state) for key, state in data["states"].items()},
    )
