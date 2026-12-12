"""Futu OpenD adapter for NautilusTrader."""

from importlib import import_module as _import_module

__version__ = "1.0.0rc1"

_EXPORTS = {
    "FUTU_VENUE": "futu_opend_nt.constants",
    "FutuBarUpdate": "futu_opend_nt.markets",
    "FutuConnectionManager": "futu_opend_nt.connection",
    "FutuDataClientConfig": "futu_opend_nt.config",
    "FutuDataRequestFailure": "futu_opend_nt.markets",
    "FutuExecClientConfig": "futu_opend_nt.config",
    "FutuFillGap": "futu_opend_nt.fills",
    "FutuFillRevision": "futu_opend_nt.fills",
    "FutuInstrumentProvider": "futu_opend_nt.providers",
    "FutuLiveDataClient": "futu_opend_nt.data",
    "FutuLiveDataClientFactory": "futu_opend_nt.factories",
    "FutuLiveExecClientFactory": "futu_opend_nt.factories",
    "FutuLiveExecutionClient": "futu_opend_nt.execution",
    "FutuMarketState": "futu_opend_nt.markets",
    "FutuOrderCommandIssue": "futu_opend_nt.commands",
    "FutuOrderFeeItem": "futu_opend_nt.fees",
    "FutuOrderFeeReport": "futu_opend_nt.fees",
    "FutuSessionStatus": "futu_opend_nt.session",
    "FutuTradingDay": "futu_opend_nt.markets",
}
__all__ = sorted(_EXPORTS)


def __getattr__(name: str) -> object:
    """Keep the native transport importable without the trading framework."""
    if name not in _EXPORTS:
        raise AttributeError(f"module 'futu_opend_nt' has no attribute {name!r}")
    value = getattr(_import_module(_EXPORTS[name]), name)
    globals()[name] = value
    return value


def __dir__() -> list[str]:
    return sorted(set(globals()) | set(__all__))
