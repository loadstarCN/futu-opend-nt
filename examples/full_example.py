"""Offline examples for configuring the adapter, mapping an order and building a node.

Run "python examples/full_example.py --all" with the adapter installed.
No OpenD session, credentials, market data subscription or order is needed.
For connected quote requests see live_market_data.py.
"""

from __future__ import annotations

import argparse
import asyncio

from nautilus_trader.common.component import LiveClock
from nautilus_trader.common.factories import OrderFactory
from nautilus_trader.config import InstrumentProviderConfig, LoggingConfig, TradingNodeConfig
from nautilus_trader.live.node import TradingNode
from nautilus_trader.model.enums import OrderSide, TimeInForce
from nautilus_trader.model.identifiers import InstrumentId, StrategyId, TraderId
from nautilus_trader.model.objects import Price, Quantity
from nautilus_trader.trading.strategy import Strategy

from futu_opend_nt import (
    FutuDataClientConfig,
    FutuExecClientConfig,
    FutuLiveDataClientFactory,
    FutuLiveExecClientFactory,
)
from futu_opend_nt.parsing.orders import build_futu_order_params

INSTRUMENT = InstrumentId.from_str("00700.HKEX")
TRADER = TraderId("EXAMPLE-001")


def node_config() -> TradingNodeConfig:
    """Both factories use the same transport settings and event loop."""
    instruments = InstrumentProviderConfig(load_ids=frozenset({INSTRUMENT.value}))
    data = FutuDataClientConfig(
        instrument_provider=instruments,
        rehab_type=1,  # forward adjusted
        allow_synthetic_quotes=False,
        handle_revised_bars=False,
    )
    execution = FutuExecClientConfig(
        instrument_provider=instruments,
        trd_env=0,  # simulated
        trd_market=1,  # HK
        account_type="CASH",
    )
    return TradingNodeConfig(
        trader_id=TRADER,
        data_clients={"FUTU": data},
        exec_clients={"FUTU": execution},
        logging=LoggingConfig(log_level="ERROR", log_colors=False),
    )


class QuoteObserver(Strategy):
    """A minimal consumer. Trading decisions belong in your application."""

    def on_start(self) -> None:
        self.subscribe_quote_ticks(INSTRUMENT)

    def on_quote_tick(self, tick) -> None:
        self.log.info(f"{tick.instrument_id}  {tick.bid_price} / {tick.ask_price}")

    def on_stop(self) -> None:
        self.unsubscribe_quote_ticks(INSTRUMENT)


def demo_order_mapping() -> None:
    """Use a fictional symbol and stop before any command reaches a client."""
    factory = OrderFactory(trader_id=TRADER, strategy_id=StrategyId("EXAMPLE-001"), clock=LiveClock())
    order = factory.limit(
        instrument_id=InstrumentId.from_str("DEMO.NASDAQ"),
        order_side=OrderSide.BUY,
        quantity=Quantity.from_int(1),
        price=Price.from_str("12.34"),
        time_in_force=TimeInForce.DAY,
        tags=["FUTU_RTH:0"],
    )
    fields = build_futu_order_params(order)
    print(f"Offline limit order  qty={fields['qty']}  price={fields['price']}  transmitted=False")


def demo_nautilus_node(config: TradingNodeConfig) -> None:
    # An explicit loop works with CPython 3.14 as well. Never start the node
    # here. Starting a configured execution client would query the account.
    loop = asyncio.new_event_loop()
    try:
        node = TradingNode(config=config, loop=loop)
        try:
            node.add_data_client_factory("FUTU", FutuLiveDataClientFactory)
            node.add_exec_client_factory("FUTU", FutuLiveExecClientFactory)
            node.trader.add_strategy(QuoteObserver())
            node.build()
            print("TradingNode built offline with data and simulated execution clients.")
        finally:
            node.dispose()
    finally:
        if not loop.is_closed():
            loop.close()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--node", "--all", action="store_true", help="Also build and dispose an offline TradingNode")
    args = parser.parse_args(argv)
    config = node_config()
    print(f"Configured {INSTRUMENT} for FUTU. No network connection will be opened.")
    demo_order_mapping()
    if args.node:
        demo_nautilus_node(config)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
