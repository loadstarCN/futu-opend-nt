"""Read-only OpenD diagnostics. No market subscriptions or account mutations."""

from __future__ import annotations

import argparse
import json
import platform
from datetime import date
from typing import Any

from futu_opend_nt import __version__

_MESSAGES = {
    "runtime": "Cannot import the adapter extension or NautilusTrader. Check the installed wheel and Python version.",
    "connect": "Cannot connect to OpenD. Check that it is running, the host, port and RSA configuration.",
    "timeout": "OpenD timed out. Check the gateway or increase --timeout.",
    "encryption": "RSA requested but the connection is unencrypted. No account or quota queries were made.",
    "state": "Cannot read the OpenD version or login state.",
    "quote_login": "OpenD quote service is not logged in.",
    "trade_login": "OpenD trading service is not logged in.",
    "quota": "Cannot read subscription quotas.",
    "accounts": "Cannot read the account list.",
    "paper_selection": "Expected exactly one active stock simulation account for the selected market.",
    "paper_changed": "The selected paper account changed on reconnect. No second snapshot was read.",
    "paper_funds": "Cannot validate cash and margin balances for the simulation account.",
    "paper_orders": "Cannot read or convert the simulation account's current individual orders.",
    "paper_positions": "Cannot read or convert the simulation account's positions.",
    "future_info": "Cannot verify dated futures contract terms. Check CME quote permissions and contract details.",
    "instrument": "OpenD did not return matching instrument metadata. Check the symbol and venue.",
    "snapshot": "OpenD did not return a matching snapshot. Check the symbol and quote permissions.",
    "market_state": "OpenD did not return a matching market state.",
    "calendar": "Cannot read the requested trading calendar. Check the date range and permissions.",
    "reconnect": "The diagnostic connection could not be re-established and verified.",
    "session_changed": "The connection generation did not advance or the encryption setting changed.",
    "instrument_changed": "Instrument identity, currency, lot, precision, multiplier or expiry changed after reconnect.",
    "disconnect": "OpenD disconnect failed.",
}


def _instrument_id(value: str) -> Any:
    from nautilus_trader.model.identifiers import InstrumentId

    from futu_opend_nt.common import instrument_id_to_futu_security
    from futu_opend_nt.constants import FUTU_QUOTE_VENUES
    from futu_opend_nt.parsing.combo import is_spread_id

    symbol, _, venue = value.rpartition(".")
    if not symbol or not symbol.isprintable() or venue not in FUTU_QUOTE_VENUES or any(c.isspace() for c in symbol):
        raise argparse.ArgumentTypeError("use a single CODE.VENUE, e.g. 00700.HKEX or AAPL.NASDAQ")
    instrument_id = InstrumentId.from_str(value)
    if is_spread_id(instrument_id):
        raise argparse.ArgumentTypeError("check one option leg at a time")
    if not instrument_id_to_futu_security(instrument_id)[0]:
        raise argparse.ArgumentTypeError("use a dated BTC or MBT contract on CME")
    return instrument_id


def _inspect_instrument(client: Any, args: argparse.Namespace, report: dict) -> tuple | None:
    from futu_opend_nt.common import instrument_id_to_futu_security, is_cme_bitcoin_future
    from futu_opend_nt.markets import FutuMarketState, calendar_request, market_state_rows, trading_days
    from futu_opend_nt.parsing.instruments import parse_futu_instrument, with_future_details

    instrument_id = args.instrument
    security = instrument_id_to_futu_security(instrument_id)
    details: dict[str, Any] = {"metadata": False, "snapshot": False}
    report["instrument"] = details
    identity = None
    failure = "instrument"
    try:
        (row,) = client.get_static_info([security])
        if (row["market"], row["code"]) != security:
            raise ValueError
        if is_cme_bitcoin_future(*security):
            failure = "future_info"
            (contract,) = client.get_future_info([security])
            row = with_future_details(row, contract)
        instrument = parse_futu_instrument(row, requested_id=instrument_id)
        if instrument is None:
            raise ValueError
        # Used only for a local comparison. Keep identifiers out of reports.
        identity = (
            instrument.id, type(instrument), instrument.quote_currency, instrument.lot_size,
            instrument.price_precision, instrument.size_precision, instrument.price_increment, instrument.size_increment,
            instrument.multiplier, getattr(instrument, "expiration_ns", None),
        )
        details.update(metadata=True, kind=type(instrument).__name__)
    except Exception:
        report["errors"].append(failure)
    try:
        (snapshot,) = client.get_security_snapshot([security])
        if (snapshot["market"], snapshot["code"]) != security:
            raise ValueError
        details.update(snapshot=True, suspended=snapshot.get("is_suspended"))
    except Exception:
        report["errors"].append("snapshot")
    if args.market_state:
        try:
            states = market_state_rows(client.get_market_state([security]), (security,))
            state = FutuMarketState(instrument_id, *states[security])
            details.update(market_state=state.market_state, state_name=state.state_name)
        except Exception:
            report["errors"].append("market_state")
    if args.calendar:
        try:
            first, last = args.calendar
            request = calendar_request(first, last, None, instrument_id)
            days = trading_days(client.request_trade_date(*request), first, last)
            details["calendar"] = {
                "scheduled_days": len(days),
                "half_days": sum(d.type_name in ("MORNING", "AFTERNOON") for d in days),
                "unknown_type": sum(d.type_name is None for d in days),
            }
        except Exception:
            report["errors"].append("calendar")
    return identity


def _version_support(version: int, build: int) -> dict[str, bool | None]:
    from futu_opend_nt.constants import (
        FUTU_COMBO_ORDER_RELEASE,
        FUTU_EXTENDED_KL_RELEASE,
        FUTU_ORDER_SESSION_RELEASE,
        FUTU_QUOTE_SESSION_RELEASE,
    )

    def meets(minimum: tuple[int, int]) -> bool | None:
        if version <= 0 or (version == minimum[0] and build <= 0):
            return None
        return (version, build) >= minimum

    return {
        "us_quote_sessions": meets(FUTU_QUOTE_SESSION_RELEASE),
        "us_order_sessions": meets(FUTU_ORDER_SESSION_RELEASE),
        "option_combo_orders": meets(FUTU_COMBO_ORDER_RELEASE),
        "bars_10m_2h_3h_4h": meets(FUTU_EXTENDED_KL_RELEASE),
    }


def _paper_summary(accounts: list[dict]) -> dict[str, int]:
    from futu_opend_nt.constants import (
        FUTU_SIM_ACC_TYPE_OPTION,
        FUTU_SIM_ACC_TYPE_STOCK_AND_OPTION,
        FUTU_TRD_ENV_SIMULATE,
        FUTU_TRD_MARKET_US,
    )
    from futu_opend_nt.parsing.accounts import active_account

    paper = [account for account in accounts if active_account(account, FUTU_TRD_ENV_SIMULATE)]
    us = [a for a in paper if FUTU_TRD_MARKET_US in (a.get("trd_market_auth_list") or [])]
    option_types = (FUTU_SIM_ACC_TYPE_OPTION, FUTU_SIM_ACC_TYPE_STOCK_AND_OPTION)
    return {
        "active": len(paper),
        "us": len(us),
        "us_option_type": sum(a.get("sim_acc_type") in option_types for a in us),
        "us_unknown_type": sum(a.get("sim_acc_type") in (None, 0) for a in us),
    }


def _paper_check(client: Any, selected: str, report: dict, previous: tuple | None) -> tuple | None:
    """Two read-only snapshots. Only counts and fixed error codes may leave this function."""
    from nautilus_trader.model.identifiers import AccountId
    from nautilus_trader.model.objects import Currency

    from futu_opend_nt.constants import (
        FUTU_ACC_TYPE_MARGIN,
        FUTU_SIM_ACC_TYPE_STOCK,
        FUTU_SIM_ACC_TYPE_STOCK_AND_OPTION,
        FUTU_TRD_ENV_SIMULATE,
        FUTU_TRD_MARKET_HK,
        FUTU_TRD_MARKET_TO_CURRENCY,
        FUTU_TRD_MARKET_TO_FUTU_CURRENCY,
        FUTU_TRD_MARKET_US,
    )
    from futu_opend_nt.parsing.accounts import active_account, parse_funds
    from futu_opend_nt.parsing.combo import is_combo_row
    from futu_opend_nt.parsing.orders import parse_futu_order_to_report, parse_futu_position_to_report

    market = {"HK": FUTU_TRD_MARKET_HK, "US": FUTU_TRD_MARKET_US}[selected]
    code = "accounts"
    try:
        generation = client.connection_generation()
        accounts = client.get_acc_list(None, True)
        candidates = [
            item for item in accounts
            if active_account(item, FUTU_TRD_ENV_SIMULATE, market)
            and item.get("sim_acc_type") in (FUTU_SIM_ACC_TYPE_STOCK, FUTU_SIM_ACC_TYPE_STOCK_AND_OPTION)
        ]
        if len(candidates) != 1 or sum(row.get("acc_id") == candidates[0]["acc_id"] for row in accounts) != 1:
            report["errors"].append("paper_selection")
            return None
        account = candidates[0]
        identity = account["acc_id"], account["sim_acc_type"], account.get("acc_type")
        if previous is not None and identity != previous:
            report["errors"].append("paper_changed")
            return None

        # Never forward an arbitrary environment from a gateway response.
        route = (FUTU_TRD_ENV_SIMULATE, account["acc_id"], market)
        options = {"refresh_cache": previous is not None, "expected_generation": generation}
        code = "paper_funds"
        funds = client.get_funds(*route, FUTU_TRD_MARKET_TO_FUTU_CURRENCY[market], **options)
        snapshot = parse_funds(
            funds, Currency.from_str(FUTU_TRD_MARKET_TO_CURRENCY[market]),
            margin_account=account.get("acc_type") == FUTU_ACC_TYPE_MARGIN,
        )
        if not snapshot.balances:
            raise ValueError("No balances")
        code = "paper_orders"
        masked = AccountId("FUTU-PAPER")
        orders = client.get_order_list(*route, **options)
        skipped = 0
        for row in orders:
            if is_combo_row(row):
                skipped += 1
            else:
                parse_futu_order_to_report(row, masked)
        code = "paper_positions"
        positions = client.get_position_list(*route, **options)
        for row in positions:
            parse_futu_position_to_report(row, masked)
        if generation != client.connection_generation() or not client.is_connected():
            raise RuntimeError("Connection changed")
        report["paper_snapshot"] = {
            "market": selected, "balances": len(snapshot.balances), "orders": len(orders) - skipped,
            "skipped_combinations": skipped, "positions": len(positions),
        }
        return identity
    except Exception:
        report["errors"].append(code)
        return None


def _inspect_gateway(
    client: Any, args: argparse.Namespace, report: dict, previous: tuple | None = None,
    previous_session: tuple[int, bool] | None = None,
) -> tuple | None:
    errors = report["errors"]
    try:
        client.connect(
            args.host,
            args.port,
            "futu_opend_nt_doctor",
            100,
            rsa_key_path=args.rsa_key_path,
            request_timeout_secs=args.timeout,
        )
        report["connected"] = True
        report["encrypted"] = client.is_encrypted()
    except Exception as exc:
        errors.append("timeout" if "timed out" in str(exc).lower() else "connect")
        return None
    if args.rsa_key_path and not report["encrypted"]:
        errors.append("encryption")
        return None
    if previous_session is not None:
        generation, encrypted = previous_session
        if client.connection_generation() <= generation or report["encrypted"] != encrypted:
            errors.append("session_changed")
            return None

    # Only allow-listed values enter the report. Raw OpenD errors and responses
    # can include account numbers, connection identifiers and user file paths.
    try:
        state = client.get_global_state()
        report["opend"] = {
            "version": state["server_ver"],
            "build": state["server_build_no"],
            "quote_login": state["qot_logined"],
            "trade_login": state["trd_logined"],
        }
        report["version_support"] = _version_support(state["server_ver"], state["server_build_no"])
        logins = ("quote_login",) if args.quotes_only else ("quote_login", "trade_login")
        for key in ("trade_login",) if args.paper_check else logins:
            if not report["opend"][key]:
                errors.append(key)
    except Exception:
        errors.append("state")
    if args.paper_check:
        return None if errors else _paper_check(client, args.paper_check, report, previous)
    try:
        quota = client.get_sub_info(False)
        report["subscriptions"] = {
            "used": quota["total_used_quota"],
            "remaining": quota["remain_quota"],
            "option_used": quota.get("option_used_quota"),
            "option_remaining": quota.get("option_remain_quota"),
        }
    except Exception:
        errors.append("quota")
    identity = _inspect_instrument(client, args, report) if args.instrument is not None else None
    if args.quotes_only:
        return identity
    try:
        report["paper_accounts"] = _paper_summary(client.get_acc_list(None, True))
    except Exception:
        errors.append("accounts")
    return identity


def _check_reconnect(client: Any, args: argparse.Namespace, report: dict, identity: tuple | None) -> None:
    """Repeat successful, read-only diagnostics on a fresh TCP connection."""
    report["reconnected"] = False
    try:
        generation = client.connection_generation()
        client.disconnect()
        second: dict[str, Any] = {"errors": []}
        after = _inspect_gateway(
            client, args, second, previous=identity, previous_session=(generation, report["encrypted"]),
        )
        if second["errors"]:
            report["errors"].extend(["reconnect", *second["errors"]])
        elif identity != after:
            report["errors"].append("instrument_changed")
        else:
            report["reconnected"] = True
            if args.paper_check:
                report["paper_after_reconnect"] = second["paper_snapshot"]
    except Exception:
        report["errors"].append("reconnect")


def _doctor(args: argparse.Namespace) -> dict[str, Any]:
    report: dict[str, Any] = {
        "adapter": __version__,
        "python": platform.python_version(),
        "connected": False,
        "errors": [],
    }
    try:
        import nautilus_trader
        from nautilus_trader.model.objects import QUANTITY_MAX

        from futu_opend_nt._rust import PyFutuClient
        from futu_opend_nt.parsing.market_data import HAS_OPTION_GREEKS

        report["nautilus_trader"] = nautilus_trader.__version__
        report["quantity_max"] = int(QUANTITY_MAX)
        report["native_option_greeks"] = HAS_OPTION_GREEKS
        client = PyFutuClient()
    except (ImportError, OSError, RuntimeError):
        report["errors"].append("runtime")
        return report
    try:
        identity = _inspect_gateway(client, args, report)
        if (args.check_reconnect or args.paper_check) and not report["errors"]:
            _check_reconnect(client, args, report, identity)
    finally:
        try:
            client.disconnect()
        except Exception:
            report["errors"].append("disconnect")
    return report


def _print_report(report: dict[str, Any]) -> None:
    print(f"futu-opend-nt {report['adapter']}  Python {report['python']}")
    if "nautilus_trader" in report:
        print(f"NautilusTrader {report['nautilus_trader']}  Native OptionGreeks {report['native_option_greeks']}")
        print(f"Maximum Quantity {report['quantity_max']}")
    if report["connected"]:
        print(f"OpenD connected  Encrypted {report.get('encrypted', 'unknown')}")
    if state := report.get("opend"):
        print(
            f"Server {state['version']} build {state['build']}  Quote login {state['quote_login']}  Trade login {state['trade_login']}"
        )
    if quota := report.get("subscriptions"):
        print(f"Subscriptions  {quota['used']} used  {quota['remaining']} remaining")
        used = quota["option_used"]
        remaining = quota["option_remaining"]
        print(
            f"Options  {used if used is not None else 'unknown'} used  {remaining if remaining is not None else 'unknown'} remaining"
        )
    if support := report.get("version_support"):
        labels = {True: "yes", False: "no", None: "unknown"}
        print(
            f"OpenD version support  US quote sessions {labels[support['us_quote_sessions']]}  "
            f"US order sessions {labels[support['us_order_sessions']]}  "
            f"Option combos {labels[support['option_combo_orders']]}  "
            f"10m/2h/3h/4h bars {labels[support['bars_10m_2h_3h_4h']]}"
        )
    if "reconnected" in report:
        kind = "Paper" if "paper_snapshot" in report else "Quote"
        print(f"{kind} reconnect verified  {report['reconnected']}")
    for key, label in (("paper_snapshot", "Cached"), ("paper_after_reconnect", "Refreshed")):
        if snapshot := report.get(key):
            print(
                f"{label} {snapshot['market']} paper account  Balance currencies {snapshot['balances']}  "
                f"Orders {snapshot['orders']}  Positions {snapshot['positions']}  "
                f"Skipped combinations {snapshot['skipped_combinations']}"
            )
    if paper := report.get("paper_accounts"):
        print(
            f"Paper accounts  {paper['active']} active  {paper['us']} US  {paper['us_option_type']} US option-capable types  "
            f"{paper['us_unknown_type']} US unknown types"
        )
        print("Account types alone do not confirm combo order permission. No orders submitted.")
    if info := report.get("instrument"):
        print(f"Instrument  {info.get('kind', 'unknown')}  Metadata {info['metadata']}  Snapshot {info['snapshot']}")
        if "market_state" in info:
            print(f"Market phase  {info['state_name'] or 'unknown'} ({info['market_state']})")
        if calendar := info.get("calendar"):
            print(
                f"Calendar  Scheduled days {calendar['scheduled_days']}  Half days {calendar['half_days']}  "
                f"Unknown types {calendar['unknown_type']}"
            )
    for error in report["errors"]:
        print(f"[{error}] {_MESSAGES[error]}")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="futu-opend-nt")
    commands = parser.add_subparsers(required=True)
    doctor = commands.add_parser("doctor", help="Check the local adapter and OpenD without trading or subscribing")
    doctor.add_argument("--host", default="127.0.0.1")
    doctor.add_argument("--port", type=int, default=11111)
    doctor.add_argument("--timeout", type=int, default=5, help="Seconds per connection, handshake and request")
    doctor.add_argument("--rsa-key-path", help="PEM key for encrypted OpenD connections")
    doctor.add_argument("--quotes-only", action="store_true", help="Skip account queries and trading login checks")
    doctor.add_argument(
        "--paper-check", choices=("HK", "US"),
        help="Read a unique simulated stock account's balances, orders and positions twice, with a reconnect and refresh",
    )
    doctor.add_argument(
        "--check-reconnect", action="store_true",
        help="Repeat quote checks on a fresh connection and compare instrument metadata (implies --quotes-only)",
    )
    doctor.add_argument(
        "--instrument", type=_instrument_id, metavar="CODE.VENUE", help="Check metadata and one snapshot"
    )
    doctor.add_argument("--market-state", action="store_true", help="Check the market phase for --instrument")
    doctor.add_argument(
        "--calendar", nargs=2, type=date.fromisoformat, metavar=("START", "END"),
        help="Check the --instrument calendar for two inclusive local dates (YYYY-MM-DD)",
    )
    doctor.add_argument("--json", action="store_true", help="Print a redacted JSON report")
    args = parser.parse_args(argv)
    if args.check_reconnect:
        args.quotes_only = True
    if args.paper_check and (args.quotes_only or args.instrument is not None):
        doctor.error("--paper-check cannot be combined with quote probes")
    if not 0 < args.port <= 65535:
        doctor.error("port must be in 1..65535")
    if not 0 < args.timeout <= 2**64 - 1:
        doctor.error("timeout must be a positive number of seconds")
    if (args.market_state or args.calendar) and args.instrument is None:
        doctor.error("--market-state and --calendar require --instrument")
    if args.calendar and args.calendar[0] > args.calendar[1]:
        doctor.error("calendar start must not be after end")
    report = _doctor(args)
    if args.json:
        print(json.dumps(report, sort_keys=True))
    else:
        _print_report(report)
    return int(bool(report["errors"]))


if __name__ == "__main__":
    raise SystemExit(main())
