"""Futu OpenD adapter for NautilusTrader."""

__version__ = "0.7.0"


def __getattr__(name):
    """Lazy imports to avoid requiring nautilus_trader at import time."""
    _imports = {
        "FutuDataClientConfig": "futu_opend_nt.config",
        "FutuExecClientConfig": "futu_opend_nt.config",
        "FUTU_VENUE": "futu_opend_nt.constants",
        "FutuConnectionManager": "futu_opend_nt.connection",
        "FutuLiveDataClient": "futu_opend_nt.data",
        "FutuLiveExecutionClient": "futu_opend_nt.execution",
        "FutuLiveDataClientFactory": "futu_opend_nt.factories",
        "FutuLiveExecClientFactory": "futu_opend_nt.factories",
        "FutuInstrumentProvider": "futu_opend_nt.providers",
        "FutuBarUpdate": "futu_opend_nt.markets",
        "FutuDataRequestFailure": "futu_opend_nt.markets",
        "FutuFillGap": "futu_opend_nt.fills",
        "FutuFillRevision": "futu_opend_nt.fills",
        "FutuMarketState": "futu_opend_nt.markets",
        "FutuTradingDay": "futu_opend_nt.markets",
        "FutuOrderCommandIssue": "futu_opend_nt.commands",
        "FutuOrderFeeItem": "futu_opend_nt.fees",
        "FutuOrderFeeReport": "futu_opend_nt.fees",
    }
    if name in _imports:
        import importlib

        module = importlib.import_module(_imports[name])
        return getattr(module, name)
    raise AttributeError(f"module 'futu_opend_nt' has no attribute {name!r}")


__all__ = [
    "FUTU_VENUE",
    "FutuBarUpdate",
    "FutuConnectionManager",
    "FutuDataClientConfig",
    "FutuDataRequestFailure",
    "FutuExecClientConfig",
    "FutuFillGap",
    "FutuFillRevision",
    "FutuInstrumentProvider",
    "FutuLiveDataClient",
    "FutuLiveDataClientFactory",
    "FutuLiveExecClientFactory",
    "FutuLiveExecutionClient",
    "FutuMarketState",
    "FutuOrderCommandIssue",
    "FutuOrderFeeItem",
    "FutuOrderFeeReport",
    "FutuTradingDay",
]
