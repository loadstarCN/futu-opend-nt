"""Read a single OpenD snapshot. History and live quotes require separate flags.

This example makes no trading requests. Subscriptions and historical requests
can consume OpenD quotas. Use a symbol and market your login can access.
"""

from __future__ import annotations

import argparse
import sys
from datetime import date
from time import monotonic

from nautilus_trader.model.identifiers import InstrumentId

from futu_opend_nt._rust import PyFutuClient
from futu_opend_nt.common import instrument_id_to_futu_security
from futu_opend_nt.constants import (
    FUTU_KL_TYPE_DAY,
    FUTU_PROTO_BASIC_QOT,
    FUTU_REHAB_TYPE_FORWARD,
    FUTU_ROUTING_VENUES,
    FUTU_SUB_TYPE_BASIC,
)


def print_quotes(client: PyFutuClient, security: tuple[int, str], seconds: int) -> None:
    """Register the push consumer before the first quote can arrive."""
    channel = client.start_push([FUTU_PROTO_BASIC_QOT])
    try:
        client.subscribe([security], [FUTU_SUB_TYPE_BASIC], True)
        try:
            end = monotonic() + seconds
            while monotonic() < end:
                message = client.poll_push(channel, timeout_ms=250)
                if message is not None:
                    for quote in message["data"]:
                        if (quote["market"], quote["code"]) == security:
                            print(f"Last price  {quote['cur_price']}")
        finally:
            client.subscribe([security], [FUTU_SUB_TYPE_BASIC], False)
    finally:
        client.stop_push(channel)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=11111)
    parser.add_argument("--rsa-key-path", help="OpenD RSA private key file for an encrypted connection")
    parser.add_argument("--instrument", default="00700.HKEX", help="One CODE.VENUE such as AAPL.NASDAQ")
    parser.add_argument("--history", nargs=2, type=date.fromisoformat, metavar=("START", "END"),
                        help="Request up to 30 daily bars for these exchange-local dates (uses history quota)")
    parser.add_argument("--subscribe-seconds", type=int,
                        help="Subscribe to basic quotes for at least 60 seconds (uses one subscription)")
    args = parser.parse_args(argv)
    symbol, _, venue = args.instrument.rpartition(".")
    if not symbol or not symbol.isprintable() or any(c.isspace() for c in symbol) or venue not in FUTU_ROUTING_VENUES:
        parser.error("Use a single instrument in CODE.VENUE format")
    if not 1 <= args.port <= 65535:
        parser.error("Port must be in 1..65535")
    if args.history and args.history[0] > args.history[1]:
        parser.error("History start must not be after end")
    if args.subscribe_seconds is not None and args.subscribe_seconds < 60:
        parser.error("OpenD requires at least 60 seconds before unsubscribe")
    instrument = InstrumentId.from_str(args.instrument)
    security = instrument_id_to_futu_security(instrument)
    client = PyFutuClient()
    try:
        client.connect(args.host, args.port, "futu_opend_nt_example", 100,
                       rsa_key_path=args.rsa_key_path, request_timeout_secs=5)
        if args.rsa_key_path is not None and not client.is_encrypted():
            raise ConnectionError("Encryption was requested")
        (snapshot,) = client.get_security_snapshot([security])
        if (snapshot["market"], snapshot["code"]) != security:
            raise ValueError("Snapshot identity mismatch")
        print(f"{instrument}  Snapshot price  {snapshot.get('cur_price')}")
        if args.history:
            start, end = args.history
            bars = client.get_history_kl(
                *security, FUTU_REHAB_TYPE_FORWARD, FUTU_KL_TYPE_DAY, start.isoformat(), end.isoformat(), max_count=30,
            )
            print(f"Daily bars  {len(bars)}")
        if args.subscribe_seconds is not None:
            print_quotes(client, security, args.subscribe_seconds)
    except KeyboardInterrupt:
        return 130
    except (ConnectionError, RuntimeError, TimeoutError, ValueError):
        print("Quote example stopped. Check the symbol, OpenD login and permissions with doctor --quotes-only.",
              file=sys.stderr)
        return 1
    finally:
        client.disconnect()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
