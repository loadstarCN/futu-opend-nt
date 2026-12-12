"""Static exports for the lazy top-level package."""

from .commands import FutuOrderCommandIssue as FutuOrderCommandIssue
from .config import FutuDataClientConfig as FutuDataClientConfig
from .config import FutuExecClientConfig as FutuExecClientConfig
from .connection import FutuConnectionManager as FutuConnectionManager
from .constants import FUTU_VENUE as FUTU_VENUE
from .data import FutuLiveDataClient as FutuLiveDataClient
from .execution import FutuLiveExecutionClient as FutuLiveExecutionClient
from .factories import FutuLiveDataClientFactory as FutuLiveDataClientFactory
from .factories import FutuLiveExecClientFactory as FutuLiveExecClientFactory
from .fees import FutuOrderFeeItem as FutuOrderFeeItem
from .fees import FutuOrderFeeReport as FutuOrderFeeReport
from .fills import FutuFillGap as FutuFillGap
from .fills import FutuFillRevision as FutuFillRevision
from .markets import FutuBarUpdate as FutuBarUpdate
from .markets import FutuDataRequestFailure as FutuDataRequestFailure
from .markets import FutuMarketState as FutuMarketState
from .markets import FutuTradingDay as FutuTradingDay
from .providers import FutuInstrumentProvider as FutuInstrumentProvider
from .session import FutuSessionStatus as FutuSessionStatus

__all__: list[str]
__version__: str
