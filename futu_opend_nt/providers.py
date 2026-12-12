"""Instrument provider for Futu OpenD."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from itertools import batched
from typing import Any

from nautilus_trader.common.providers import InstrumentProvider
from nautilus_trader.config import InstrumentProviderConfig
from nautilus_trader.model.identifiers import InstrumentId, Venue
from nautilus_trader.model.instruments import Instrument, OptionContract

from futu_opend_nt.common import futu_security_to_instrument_id, instrument_id_to_futu_security, is_cme_bitcoin_future
from futu_opend_nt.constants import FUTU_QOT_MARKET_CNSH, FUTU_QOT_MARKET_CNSZ, VENUE_TO_FUTU_MARKET
from futu_opend_nt.limits import InstrumentRequestLimits, RequestWindow
from futu_opend_nt.markets import Security, requested_security
from futu_opend_nt.parsing.combo import is_spread_id, make_option_spread, spread_legs
from futu_opend_nt.parsing.instruments import parse_futu_instrument, parse_option_chain, with_future_details

# OpenD accepts at most this many securities per Qot_GetStaticInfo request.
STATIC_INFO_BATCH_SIZE = 100
# Page size for Qot_StockFilter when enumerating a whole market.
STOCK_FILTER_PAGE_SIZE = 200
_CN_MARKETS = frozenset({FUTU_QOT_MARKET_CNSH, FUTU_QOT_MARKET_CNSZ})
type _CheckOwner = Callable[[], object] | None


def _security_key(item: Any) -> Security:
    if isinstance(item, dict):
        market, code = item.get("market"), item.get("code")
        if type(market) is int and market > 0 and isinstance(code, str) and code and code == code.strip():
            return market, code
    raise ValueError("Invalid OpenD security identity")


class FutuInstrumentProvider(InstrumentProvider):
    """Provides instrument definitions from Futu OpenD.

    ``load_all_async`` needs ``filters`` to know what to enumerate, e.g.::

        InstrumentProviderConfig(load_all=True, filters={"venues": ["HKEX"]})
        InstrumentProviderConfig(load_all=True, filters={"markets": [1, 11]})
        InstrumentProviderConfig(load_all=True, filters={"plates": [(1, "HK.BK1001")]})
        InstrumentProviderConfig(load_all=True, filters={
            "option_chains": [{"instrument_id": "00700.HKEX", "begin": "2026-10-01", "end": "2026-12-31"}]
        })

    Parameters
    ----------
    client : Any
        The Futu Rust client instance.
    config : InstrumentProviderConfig | None
        The instrument provider configuration.
    """

    def __init__(
        self,
        client: Any,
        config: InstrumentProviderConfig | None = None,
        *,
        stock_filter_limit: RequestWindow | None = None,
        limits: InstrumentRequestLimits | None = None,
    ) -> None:
        super().__init__(config=config)
        self._client = client
        self._limits = limits or InstrumentRequestLimits()
        self._stock_filter_limit = stock_filter_limit or self._limits.stock_filter

    def _generation(self) -> int:
        # Lightweight standalone providers may not have a connection manager.
        generation = getattr(self._client, "connection_generation", None)
        return int(generation()) if generation is not None else 0

    def _check_session(self, generation: int, check_owner: _CheckOwner = None) -> None:
        if check_owner is not None:
            check_owner()
        connected = getattr(self._client, "is_connected", None)
        if self._generation() != generation or (connected is not None and not connected()):
            raise ConnectionError("OpenD session changed during instrument query")

    async def _rows(
        self, window: RequestWindow, method: Callable[..., Any], /, *args: Any, **kwargs: Any,
    ) -> list[dict[str, Any]]:
        generation = self._generation()
        self._check_session(generation)
        await window.acquire()
        self._check_session(generation)
        rows = await asyncio.to_thread(method, *args, **kwargs)
        self._check_session(generation)
        if not isinstance(rows, list) or not all(isinstance(row, dict) for row in rows):
            raise ValueError("Invalid OpenD instrument response")
        return rows

    # ------------------------------------------------------------------
    # InstrumentProvider API
    # ------------------------------------------------------------------

    async def load_all_async(self, filters: dict | None = None) -> None:
        """Load instruments described by ``filters`` (see class docstring)."""
        filters = dict(filters or {})
        if not filters:
            self._log.warning(
                "load_all requires filters (venues/markets/plates/option_chains); nothing loaded",
            )
            return

        venues: dict[int, set[Venue]] = {market: set() for market in filters.get("markets") or []}
        for venue in filters.get("venues") or []:
            if isinstance(venue, Venue):
                venue_obj = venue
            else:
                value = str(venue)
                if not value.isascii() or not value.isprintable() or not value.strip():
                    raise ValueError("Invalid OpenD venue filter")
                venue_obj = Venue(value)
            market = VENUE_TO_FUTU_MARKET.get(venue_obj)
            if market is None:
                self._log.warning(f"Unknown venue for Futu: {venue}")
            else:
                venues.setdefault(market, set()).add(venue_obj)
        generation = self._generation()
        instruments = await self._fetch_markets(venues)

        for plate in filters.get("plates") or []:
            plate_market, plate_code = plate
            instruments.extend(await self._fetch_plate(int(plate_market), str(plate_code)))

        for chain in filters.get("option_chains") or []:
            instrument_id = chain["instrument_id"]
            if not isinstance(instrument_id, InstrumentId):
                symbol, _, exchange = str(instrument_id).rpartition(".")
                if (
                    not symbol.strip() or not symbol.isprintable()
                    or not exchange.strip() or not exchange.isascii() or not exchange.isprintable()
                ):
                    raise ValueError("Invalid OpenD option chain instrument ID")
                instrument_id = InstrumentId.from_str(str(instrument_id))
            contracts = await self._fetch_option_chain(
                instrument_id,
                begin=str(chain.get("begin", "")),
                end=str(chain.get("end", "")),
                option_type=chain.get("option_type"),
                condition=chain.get("condition"),
                index_option_type=chain.get("index_option_type"),
            )
            instruments.extend(contracts)

        self._check_session(generation)
        for instrument in instruments:
            self.add(instrument)

    async def load_ids_async(
        self,
        instrument_ids: list[InstrumentId],
        filters: dict | None = None,
    ) -> None:
        """Load instruments by their IDs (batched into single OpenD requests)."""
        for instrument in await self.fetch_ids_async(instrument_ids):
            self.add(instrument)

    async def fetch_ids_async(
        self, instrument_ids: list[InstrumentId], *, ts_init: int = 0, check_owner: _CheckOwner = None,
    ) -> list[Instrument]:
        """Return fresh leg definitions followed by complete spreads, without touching the cache."""
        requested: dict[Security, set[InstrumentId]] = {}
        spreads: dict[InstrumentId, list[InstrumentId]] = {}
        for iid in instrument_ids:
            ids = [iid]
            if is_spread_id(iid):
                try:
                    ids = [leg for leg, _ in spread_legs(iid)]
                except ValueError as exc:
                    self._log.warning(f"Cannot load {iid}: {exc}")
                    continue
                spreads[iid] = ids
            for leg in ids:
                requested.setdefault(requested_security(leg), set()).add(leg)
        loaded = await self._fetch_securities(
            list(requested), requested=requested, ts_init=ts_init, check_owner=check_owner,
        )
        found = {inst.id for inst in loaded}
        options = {inst.id: inst for inst in loaded if isinstance(inst, OptionContract)}
        for iid, ids in spreads.items():
            try:
                spread = make_option_spread(iid, [options[leg] for leg in ids if leg in options])
            except ValueError as exc:
                self._log.warning(f"Cannot load {iid}: {exc}")
                continue
            loaded.append(spread)
            found.add(iid)
        for instrument_id in instrument_ids:
            if instrument_id not in found:
                self._log.warning(f"Instrument not found on Futu: {instrument_id}")
        return loaded

    async def load_async(
        self,
        instrument_id: InstrumentId,
        filters: dict | None = None,
    ) -> None:
        """Load a single instrument by ID."""
        await self.load_ids_async([instrument_id], filters)

    # ------------------------------------------------------------------
    # Futu-specific helpers
    # ------------------------------------------------------------------

    async def fetch_venue_async(
        self, venue: Venue, *, ts_init: int = 0, check_owner: _CheckOwner = None,
    ) -> list[Instrument]:
        """Fetch a complete venue result independently of existing provider entries."""
        market = VENUE_TO_FUTU_MARKET.get(venue)
        if market is None:
            raise ValueError(f"Unknown venue for Futu: {venue}")
        return await self._fetch_markets({market: {venue}}, ts_init=ts_init, check_owner=check_owner)

    async def _fetch_markets(
        self, venues: dict[int, set[Venue]], *, ts_init: int = 0, check_owner: _CheckOwner = None,
    ) -> list[Instrument]:
        requested: dict[Security, set[InstrumentId]] = {}
        enumerated: set[int] = set()
        for market in venues:
            if market in enumerated:
                continue
            # Either mainland market returns both. Count every row towards
            # pagination, then select only the requested exchanges.
            if market in _CN_MARKETS:
                enumerated.update(_CN_MARKETS)
            for key in await self._enumerate_market(market, check_owner):
                actual, code = key
                if actual not in venues:
                    continue
                primary = futu_security_to_instrument_id(actual, code)
                requested[key] = {InstrumentId(primary.symbol, venue) for venue in venues[actual]} or {primary}
        return await self._fetch_securities(
            list(requested), requested=requested, ts_init=ts_init, require_all=True, check_owner=check_owner,
        )

    async def load_securities_async(
        self, securities: list[Security], *,
        requested: dict[Security, set[InstrumentId]] | None = None,
    ) -> list[Instrument]:
        """Fetch static information and add it only after all batches succeed."""
        instruments = await self._fetch_securities(list(dict.fromkeys(securities)), requested=requested)
        for instrument in instruments:
            self.add(instrument)
        return instruments

    async def _fetch_securities(
        self, securities: list[Security], *,
        requested: dict[Security, set[InstrumentId]] | None = None,
        ts_init: int = 0,
        require_all: bool = False,
        check_owner: _CheckOwner = None,
    ) -> list[Instrument]:
        generation = self._generation()
        instruments: list[Instrument] = []
        for batch in batched(securities, STATIC_INFO_BATCH_SIZE):
            self._check_session(generation, check_owner)
            rows = await asyncio.to_thread(self._client.get_static_info, list(batch))
            self._check_session(generation, check_owner)
            if not isinstance(rows, list):
                raise ValueError("Invalid OpenD static information response")
            pending = set(batch)
            by_key = {}
            for info in rows:
                key = _security_key(info)
                if key not in pending:
                    raise ValueError("Unexpected or duplicate OpenD static information")
                pending.remove(key)
                by_key[key] = info
            if require_all and pending:
                raise ValueError("OpenD returned incomplete static information for the market")
            contracts = [key for key in by_key if is_cme_bitcoin_future(*key)]
            if contracts:
                # The static batch is smaller than the 200-contract detail limit.
                await self._limits.future_info.acquire()
                self._check_session(generation, check_owner)
                details = await asyncio.to_thread(self._client.get_future_info, contracts)
                self._check_session(generation, check_owner)
                missing = set(contracts)
                if not isinstance(details, list):
                    raise ValueError("Invalid OpenD futures response")
                for detail in details:
                    key = _security_key(detail)
                    if key not in missing:
                        raise ValueError("Unexpected or duplicate OpenD futures contract")
                    missing.remove(key)
                    by_key[key] = with_future_details(by_key[key], detail)
                if missing:
                    raise ValueError("Missing OpenD futures contract details")
            for key in batch:
                if key in pending:
                    continue
                targets = requested.get(key, ()) if requested is not None else (None,)
                for iid in targets:
                    instrument = parse_futu_instrument(by_key[key], ts_init, requested_id=iid)
                    if instrument is None:
                        raise ValueError(f"Invalid OpenD instrument metadata for {key}")
                    instruments.append(instrument)
        return instruments

    async def load_plate_async(self, plate_market: int, plate_code: str) -> list[Instrument]:
        """Load a plate/sector. Propagate query errors to distinguish them from empty results."""
        instruments = await self._fetch_plate(plate_market, plate_code)
        for instrument in instruments:
            self.add(instrument)
        return instruments

    async def _fetch_plate(self, plate_market: int, plate_code: str) -> list[Instrument]:
        static_info = await self._rows(
            self._limits.plate_security, self._client.get_plate_security, plate_market, plate_code,
        )
        instruments: list[Instrument] = []
        seen = set()
        for info in static_info:
            key = _security_key(info)
            instrument = parse_futu_instrument(info)
            if instrument is None or key in seen:
                raise ValueError("Invalid or duplicate OpenD plate security")
            seen.add(key)
            instruments.append(instrument)
        return instruments

    async def get_option_expirations_async(
        self,
        underlying: InstrumentId,
        *,
        index_option_type: int | None = None,
    ) -> list[dict[str, Any]]:
        """Return OpenD expiration dates and cycles without loading any contracts.

        Errors propagate so a failed query is distinct from an empty list.
        """
        market, code = instrument_id_to_futu_security(underlying)
        if not market or is_spread_id(underlying):
            raise ValueError(f"Expected an OpenD underlying security, got {underlying}")
        return await self._rows(
            self._limits.option_expiration, self._client.get_option_expiration_date, market, code, index_option_type,
        )

    async def load_option_chain_async(
        self,
        underlying: InstrumentId,
        begin: str,
        end: str,
        option_type: int | None = None,
        *,
        condition: int | None = None,
        index_option_type: int | None = None,
    ) -> list[OptionContract]:
        """Load a chain over explicit dates. Errors propagate without modifying the cache."""
        contracts = await self._fetch_option_chain(underlying, begin, end, option_type, condition, index_option_type)
        for contract in contracts:
            self.add(contract)
        return contracts

    async def _fetch_option_chain(
        self, underlying: InstrumentId, begin: str, end: str, option_type: int | None,
        condition: int | None, index_option_type: int | None,
    ) -> list[OptionContract]:
        market, code = instrument_id_to_futu_security(underlying)
        if not market or is_spread_id(underlying):
            raise ValueError(f"Expected an OpenD underlying security, got {underlying}")
        chain = await self._rows(
            self._limits.option_chain, self._client.get_option_chain, market, code, begin, end, option_type,
            condition=condition, index_option_type=index_option_type,
        )
        return parse_option_chain(chain, market, code, venue=underlying.venue)

    async def _enumerate_market(self, market: int, check_owner: _CheckOwner = None) -> list[tuple[int, str]]:
        """Read one consistent stock-filter result, including both mainland exchanges for A shares."""
        generation = self._generation()
        allowed = _CN_MARKETS if market in _CN_MARKETS else {market}
        securities: dict[Security, None] = {}
        total = None
        while True:
            self._check_session(generation, check_owner)
            await self._stock_filter_limit.acquire()
            self._check_session(generation, check_owner)
            page = await asyncio.to_thread(self._client.stock_filter, market, len(securities), STOCK_FILTER_PAGE_SIZE)
            self._check_session(generation, check_owner)
            if not isinstance(page, dict):
                raise ValueError("Invalid OpenD stock-filter response")
            count, last, data = page.get("all_count"), page.get("last_page"), page.get("data")
            if type(count) is not int or count < 0 or (total is not None and count != total):
                raise ValueError("Invalid or changing OpenD stock-filter count")
            total = count
            if not isinstance(last, bool) or not isinstance(data, list) or len(data) > STOCK_FILTER_PAGE_SIZE:
                raise ValueError("Invalid OpenD stock-filter page")
            for item in data:
                key = _security_key(item)
                if key[0] not in allowed or key in securities:
                    raise ValueError("Unexpected or duplicate OpenD stock-filter security")
                securities[key] = None
            if len(securities) > total or last != (len(securities) == total) or (not data and not last):
                raise ValueError("Inconsistent or stalled OpenD stock-filter pagination")
            if last:
                return list(securities)
