"""Balance snapshots must be internally consistent before reaching a portfolio."""

from decimal import Decimal

import pytest
from nautilus_trader.model.currencies import HKD, USD
from nautilus_trader.model.objects import MONEY_MAX, MONEY_MIN

from futu_opend_nt.parsing.accounts import parse_funds_to_balance, parse_funds_to_balances, parse_funds_to_margins
from tests.python.test_execution import Harness


def assert_exact(balance):
    assert balance.total.raw == balance.free.raw + balance.locked.raw
    assert balance.total.currency == balance.free.currency == balance.locked.currency
    assert balance.locked.raw >= 0


@pytest.mark.parametrize("cash,frozen", [
    (39.122, 5.686), (100.005, 100.001), (0.01, 0.005), (-5.126, 2.232), (0, 5.55),
])
def test_cash_and_frozen_are_rounded_before_subtracting(cash, frozen):
    b = parse_funds_to_balance(dict(cash=cash, frozen_cash=frozen, total_assets=888888), USD)
    assert_exact(b)
    if cash == 39.122:
        assert b.total.as_decimal() == Decimal("39.12")
        assert b.locked.as_decimal() == Decimal("5.69")
        assert b.free.as_decimal() == Decimal("33.43")


@pytest.mark.parametrize("code", range(1, 9))
def test_all_cash_currencies_round_available_and_total_consistently(code):
    for cash, available in [(39.122, 5.686), (100.005, 100.001), (0.01, 0.005), (-20.441, -33.33), (15, 99)]:
        row = dict(currency=code, cash=cash, available_balance=available, net_cash_power=9999999)
        (balance,) = parse_funds_to_balances(dict(cash_info_list=[row, dict(row)]), HKD, strict=True)
        assert_exact(balance)
        assert balance.free <= balance.total
        if cash == 39.122:
            assert balance.total.as_decimal() == Decimal("39" if code == 4 else "39.12")
            assert balance.free.as_decimal() == Decimal("6" if code == 4 else "5.69")
            assert str(balance.locked).split()[0] == ("33" if code == 4 else "33.43")


@pytest.mark.parametrize("invalid", [True, "5", float("nan"), float("inf"), float("-inf"), MONEY_MAX * 2])
@pytest.mark.parametrize("field", ["cash", "frozen_cash", "initial_margin", "maintenance_margin", "available_balance"])
def test_invalid_funds_and_margin_values_never_become_money(invalid, field):
    with pytest.raises(ValueError):
        if field.endswith("_margin"):
            parse_funds_to_margins({field: invalid}, HKD)
        elif field == "available_balance":
            parse_funds_to_balances(dict(cash_info_list=[dict(currency=2, cash=55, available_balance=invalid)]), HKD)
        else:
            parse_funds_to_balance({field: invalid}, USD)


@pytest.mark.parametrize("funds", [
    dict(cash=10, frozen_cash=-1),
    dict(cash=MONEY_MIN, frozen_cash=MONEY_MAX),
    dict(cash=15, currency=999),
    dict(cash=15, currency=True),
    dict(cash=0, cash_info_list=[dict(currency=2, cash=50), dict(currency=2, cash=20)]),
    dict(cash=0, cash_info_list=[dict(currency=1, cash=50), dict(currency=2, cash=None)]),
    dict(cash=0, cash_info_list=[dict(currency=1, cash=50), dict(currency=7, cash=float("nan"))]),
    dict(cash=0, cash_info_list=[dict(currency=1, cash=50), dict(currency=99, cash=15)]),
    dict(cash=0, cash_info_list=[dict(currency=1, cash=50), None]),
    dict(cash=0, initial_margin=-1),
    dict(cash=0, maintenance_margin=float("inf")),
])
def test_invalid_row_discards_whole_snapshot_retains_previous_and_fails_bootstrap(funds):
    h = Harness(account_type="MARGIN")
    try:
        h.rust.get_funds.return_value = dict(cash=10, currency=1)
        h.run(h.client._update_account_state(initial=True))
        h.rust.get_funds.return_value = funds
        h.run(h.client._update_account_state())
        with pytest.raises(RuntimeError, match="without confirmed balances"):
            h.run(h.client._update_account_state(initial=True))
        assert len(h.account_states) == 1 and h.account_states[0].balances[0].total.as_decimal() == 10
    finally:
        h.run(h.loop.shutdown_default_executor())
        h.loop.close()


def test_account_events_identify_the_per_currency_sources_without_sharing_mutable_state():
    h = Harness()
    try:
        h.rust.get_funds.side_effect = [
            dict(cash=39.122, frozen_cash=5.686, currency=1),
            dict(cash_info_list=[
                dict(currency=1, cash=125, available_balance=115),
                dict(currency=2, cash=45),
            ]),
        ]
        h.run(h.client._update_account_state(initial=True))
        h.run(h.client._update_account_state())
        first, second = h.account_states
        assert first.info == {"futu_balance_sources": {"HKD": "frozen_cash"}}
        assert second.info == {"futu_balance_sources": {"HKD": "available_balance", "USD": "cash_only"}}
        assert first.balances[0].free.as_decimal() == Decimal("33.43")
    finally:
        h.run(h.loop.shutdown_default_executor())
        h.loop.close()
