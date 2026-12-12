"""Validate OpenD account routes and convert cash and margin amounts."""

from dataclasses import dataclass
from decimal import Decimal
from math import isfinite

from nautilus_trader.model.enums import CurrencyType
from nautilus_trader.model.objects import MONEY_MAX, MONEY_MIN, AccountBalance, Currency, MarginBalance, Money

from futu_opend_nt.constants import FUTU_CURRENCY_TO_STR


def active_account(account: dict, environment: int, market: int | None = None) -> bool:
    """Do not treat booleans or floats as account IDs, environments or market permissions."""
    markets = account.get("trd_market_auth_list")
    return (
        type(account.get("acc_id")) is int and 0 < account["acc_id"] < 2**64
        and type(account.get("trd_env")) is int and account["trd_env"] == environment
        and account.get("acc_status") in (None, 0)
        and all(account.get(k) is None or type(account[k]) is int for k in ("acc_status", "sim_acc_type", "acc_type"))
        and isinstance(markets, (list, tuple)) and all(type(m) is int for m in markets)
        and (market is None or market in markets)
    )


def _currency(code: str) -> Currency:
    # Some Nautilus versions classify an unregistered MYR as an 8-place
    # crypto currency. Keep the correction local to this adapter.
    if code == "MYR":
        return Currency("MYR", 2, 458, "Malaysian ringgit", CurrencyType.FIAT)
    return Currency.from_str(code)


def funds_currency(funds: dict, default: Currency) -> Currency:
    """Omitted currency means the requested denomination, never another enum."""
    value = funds.get("currency")
    if value is None or (type(value) is int and value == 0):
        return default
    if type(value) is not int or value not in FUTU_CURRENCY_TO_STR:
        raise ValueError("Unknown OpenD funds currency")
    return _currency(FUTU_CURRENCY_TO_STR[value])


def _money(value: object, currency: Currency, *, nonnegative: bool = False) -> Money:
    if (
        isinstance(value, bool) or not isinstance(value, int | float | Decimal)
        or not isfinite(value) or not MONEY_MIN <= value <= MONEY_MAX or (nonnegative and value < 0)
    ):
        raise ValueError("Invalid OpenD account amount")
    return Money(value, currency)


def _difference(total: Money, part: Money, currency: Currency) -> Money:
    # Avoid an overflowing fixed-point subtraction and a second float round trip.
    if not MONEY_MIN <= total.as_decimal() - part.as_decimal() <= MONEY_MAX:
        raise ValueError("Account balance difference exceeds Nautilus precision")
    return Money.from_raw(total.raw - part.raw, currency)


def parse_funds_to_balance(funds: dict, currency: Currency) -> AccountBalance:
    """Use cash, excluding the market value of positions and buying power."""
    total = _money(funds.get("cash", 0), currency)
    locked = _money(funds.get("frozen_cash", 0), currency, nonnegative=True)
    return AccountBalance(total=total, locked=locked, free=_difference(total, locked, currency))


def parse_funds_to_balances(
    funds: dict, default_currency: Currency, *, strict: bool = False,
) -> list[AccountBalance]:
    """Prefer per-currency cash, using the withdrawable amount as a capped proxy.

    The execution client uses strict mode to avoid publishing partial updates.
    Legacy standalone callers can still skip currencies not in the protocol.
    """
    balances: dict[str, AccountBalance] = {}
    rows = funds.get("cash_info_list") or []
    for info in rows:
        if not isinstance(info, dict):
            raise ValueError("Invalid OpenD cash row")
        value = info.get("currency")
        code = FUTU_CURRENCY_TO_STR.get(value) if type(value) is int else None
        if code is None or info.get("cash") is None:
            if strict:
                raise ValueError("Missing cash or unknown currency in OpenD cash breakdown")
            continue
        currency = _currency(code)
        total = _money(info["cash"], currency)
        available = info.get("available_balance")
        free = total if available is None else min(total, _money(available, currency))
        balance = AccountBalance(total=total, locked=_difference(total, free, currency), free=free)
        if code in balances and balances[code] != balance:
            raise ValueError("Conflicting amounts for the same OpenD cash currency")
        balances[code] = balance

    if not balances and funds.get("cash") is not None:
        return [parse_funds_to_balance(funds, funds_currency(funds, default_currency))]
    return list(balances.values())


def parse_funds_to_margins(funds: dict, currency: Currency) -> list[MarginBalance]:
    """OpenD may supply either margin independently."""
    initial = funds.get("initial_margin")
    maintenance = funds.get("maintenance_margin")
    if initial is None and maintenance is None:
        return []
    return [
        MarginBalance(
            initial=_money(initial if initial is not None else 0, currency, nonnegative=True),
            maintenance=_money(maintenance if maintenance is not None else 0, currency, nonnegative=True),
        )
    ]


@dataclass(slots=True)
class FundsSnapshot:
    balances: list[AccountBalance]
    margins: list[MarginBalance]
    sources: dict[str, str]


def parse_funds(funds: dict, default: Currency, *, margin_account: bool) -> FundsSnapshot:
    """Keep the basis for each free/locked split with its own snapshot."""
    balances = parse_funds_to_balances(funds, default, strict=True)
    margins = parse_funds_to_margins(funds, funds_currency(funds, default)) if margin_account else []
    sources: dict[str, str] = {}
    if rows := funds.get("cash_info_list"):
        for row in rows:
            code = FUTU_CURRENCY_TO_STR[row["currency"]]
            if row.get("available_balance") is not None:
                sources[code] = "available_balance"
            else:
                sources.setdefault(code, "cash_only")
    elif balances:
        sources[balances[0].currency.code] = "frozen_cash" if "frozen_cash" in funds else "cash_only"
    return FundsSnapshot(balances, margins, sources)
