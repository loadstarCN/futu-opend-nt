"""Configuration for Futu OpenD adapter."""

from __future__ import annotations

from math import isfinite

from nautilus_trader.config import (
    InstrumentProviderConfig,
    LiveDataClientConfig,
    LiveExecClientConfig,
    RoutingConfig,
)

from futu_opend_nt.constants import FUTU_QUOTE_SESSIONS, FUTU_ROUTING_VENUES

# Route HKEX/NYSE/NASDAQ/SSE/SZSE/SGX instruments to the FUTU clients by default.
FUTU_DEFAULT_ROUTING = RoutingConfig(venues=FUTU_ROUTING_VENUES)


class FutuDataClientConfig(LiveDataClientConfig, frozen=True):
    """Configuration for Futu live data client.

    Parameters
    ----------
    host : str, default "127.0.0.1"
        The Futu OpenD gateway host.
    port : int, default 11111
        The Futu OpenD gateway port.
    client_id : str, default "futu_opend_nt"
        Client identifier for the connection.
    client_ver : int, default 100
        Client version number.
    rsa_key_path : str | None, default None
        Path to the RSA private key shared with OpenD.  When set, the
        handshake is RSA-encrypted and all traffic is AES-encrypted.
    request_timeout : float, default 15.0
        Seconds allowed for sending a request and receiving its reply.
    instrument_provider : InstrumentProviderConfig
        The instrument provider configuration.
    rehab_type : int, default 1
        Adjustment for live and historical K-lines. 0=None, 1=Forward, 2=Backward.
    us_session : str, default "NONE"
        OpenD trading session for US tickers and K-lines up to 60 minutes.
        Accepts NONE (gateway default), RTH, ETH or ALL. Does not configure orders.
    reconnect : bool, default True
        Whether to auto-reconnect on connection loss.
    reconnect_interval : float, default 5.0
        Seconds to wait between reconnection attempts.
    order_book_depth : int, default 10
        Maximum number of levels emitted per side for order book subscriptions
        (OpenD pushes up to 10 for HK/US, 5 for CN).
    routing : RoutingConfig
        Venue routing; defaults to all Futu venues so ``00700.HKEX`` etc.
        are routed to this client without extra configuration.
    allow_synthetic_quotes : bool, default False
        Allow last price, spread and daily volume to stand in for a missing order book.
    handle_revised_bars : bool, default False
        When True, every K-line push for the *current* (unfinished) bar is
        forwarded to the data engine with ``is_revision=True``. Leave False
        when validating data sequences to keep partial bars out of the cache.
    publish_bar_updates : bool, default False
        Also publish unfinished bars as local FutuBarUpdate events. This uses
        the existing subscription and is independent of handle_revised_bars.
    """

    host: str = "127.0.0.1"
    port: int = 11111
    client_id: str = "futu_opend_nt"
    client_ver: int = 100
    rsa_key_path: str | None = None
    request_timeout: float = 15.0
    instrument_provider: InstrumentProviderConfig = InstrumentProviderConfig()
    rehab_type: int = 1
    us_session: str = "NONE"
    reconnect: bool = True
    reconnect_interval: float = 5.0
    order_book_depth: int = 10
    allow_synthetic_quotes: bool = False
    routing: RoutingConfig = FUTU_DEFAULT_ROUTING
    publish_bar_updates: bool = False

    def __post_init__(self) -> None:
        if type(self.rehab_type) is not int or self.rehab_type not in (0, 1, 2):
            raise ValueError("rehab_type must be 0, 1 or 2")
        if not isinstance(self.us_session, str) or self.us_session not in FUTU_QUOTE_SESSIONS:
            raise ValueError("us_session must be NONE, RTH, ETH or ALL")


class FutuExecClientConfig(LiveExecClientConfig, frozen=True):
    """Configuration for Futu live execution client.

    Parameters
    ----------
    host : str, default "127.0.0.1"
        The Futu OpenD gateway host.
    port : int, default 11111
        The Futu OpenD gateway port.
    client_id : str, default "futu_opend_nt"
        Client identifier for the connection.
    client_ver : int, default 100
        Client version number.
    rsa_key_path : str | None, default None
        Path to the RSA private key shared with OpenD (see data config).
    request_timeout : float, default 15.0
        Seconds allowed for sending a request and receiving its reply.
    instrument_provider : InstrumentProviderConfig
        The instrument provider configuration.
    trd_env : int, default 0
        Trading environment: 0=Simulate, 1=Real.
    acc_id : int, default 0
        Trading account ID. 0 means auto-detect.
    trd_market : int, default 1
        Default trading market: 1=HK, 2=US, 3=CN, 4=HKCC, 5=Futures.  Orders
        for other authorized markets are routed by the instrument's venue.
    unlock_pwd_md5 : str, default ""
        Optional 32-digit hexadecimal digest for automatic live unlock.
        Simulated sessions never issue an unlock request.
    security_firm : int, default 1
        Futu security firm for unlock: 1=FutuSecurities (HK), 2=FutuInc (US),
        3=FutuSG, 4=FutuAU.
    account_type : str, default "CASH"
        "CASH" or "MARGIN".  Must match the reported Futu account type.  Margin accounts also publish margin balances.
    fill_outside_rth : bool, default False
        Default for US limit orders: allow fills in pre/after market.  Can be
        overridden per order with the tag ``FUTU_RTH:1`` / ``FUTU_RTH:0``.
    set_specific_venue : bool, default True
        Register the FUTU account as the account for every venue in the
        cache, so ``Portfolio`` can resolve balances for ``HKEX``/``NYSE``
        instruments.  Disable when running other adapters in the same node.
    account_refresh_interval : float, default 0.0
        Seconds between periodic account balance refreshes (0 disables).
        Balances are always refreshed after order/fill pushes.
    reconnect : bool, default True
        Whether to auto-reconnect on connection loss.
    reconnect_interval : float, default 5.0
        Seconds to wait between reconnection attempts.
    routing : RoutingConfig
        Venue routing; defaults to all Futu venues.
    """

    host: str = "127.0.0.1"
    port: int = 11111
    client_id: str = "futu_opend_nt"
    client_ver: int = 100
    rsa_key_path: str | None = None
    request_timeout: float = 15.0
    instrument_provider: InstrumentProviderConfig = InstrumentProviderConfig()
    trd_env: int = 0
    acc_id: int = 0
    trd_market: int = 1
    unlock_pwd_md5: str = ""
    security_firm: int = 1
    account_type: str = "CASH"
    fill_outside_rth: bool = False
    set_specific_venue: bool = True
    account_refresh_interval: float = 0.0
    reconnect: bool = True
    reconnect_interval: float = 5.0
    routing: RoutingConfig = FUTU_DEFAULT_ROUTING

    def __post_init__(self) -> None:
        # Direct construction of msgspec structs does not check annotations.
        # In particular, True compares equal to the real trading environment.
        if type(self.trd_env) is not int or self.trd_env not in (0, 1):
            raise ValueError("trd_env must be the integer 0 (simulate) or 1 (real)")
        if type(self.acc_id) is not int or not 0 <= self.acc_id < 2**64:
            raise ValueError("acc_id must be a uint64, with 0 for automatic selection")
        if type(self.trd_market) is not int or not 0 < self.trd_market < 2**31:
            raise ValueError("trd_market must be a positive int32")
        if type(self.request_timeout) not in (int, float) or not isfinite(self.request_timeout) or self.request_timeout <= 0:
            raise ValueError("request_timeout must be a positive, finite number")
        if type(self.fill_outside_rth) is not bool:
            raise ValueError("fill_outside_rth must be a boolean")

    def __repr__(self) -> str:
        if not self.unlock_pwd_md5:
            return super().__repr__()
        return (
            f"{type(self).__name__}(trd_env={self.trd_env}, trd_market={self.trd_market}, "
            "unlock_pwd_md5=<redacted>, ...)"
        )
