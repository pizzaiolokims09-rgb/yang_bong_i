"""Exchange-aware clocks with DST support and explicit degraded fallback."""
from __future__ import annotations

import logging
from datetime import date, datetime, time
from zoneinfo import ZoneInfo

logger = logging.getLogger("ssangbong.calendar")

MARKET_TIMEZONES = {
    "KR": ZoneInfo("Asia/Seoul"),
    "US": ZoneInfo("America/New_York"),
}


class ExchangeClock:
    def __init__(self):
        try:
            import exchange_calendars as xcals

            self._calendars = {
                "KR": xcals.get_calendar("XKRX"),
                "US": xcals.get_calendar("XNYS"),
            }
            self.degraded = False
        except Exception as exc:
            self._calendars = {}
            self.degraded = True
            logger.warning("exchange_calendars unavailable; holiday checks degraded: %s", exc)

    def is_session(self, market: str, day: date | None = None) -> bool:
        market = market.upper()
        tz = MARKET_TIMEZONES[market]
        day = day or datetime.now(tz).date()
        calendar = self._calendars.get(market)
        if calendar is not None:
            try:
                return bool(calendar.is_session(day.isoformat()))
            except Exception:
                pass
        return day.weekday() < 5

    def is_open(self, market: str, now: datetime | None = None) -> bool:
        market = market.upper()
        tz = MARKET_TIMEZONES[market]
        now = (now or datetime.now(tz)).astimezone(tz)
        if not self.is_session(market, now.date()):
            return False
        calendar = self._calendars.get(market)
        if calendar is not None:
            try:
                session = now.date().isoformat()
                opened = calendar.session_open(session).to_pydatetime().astimezone(tz)
                closed = calendar.session_close(session).to_pydatetime().astimezone(tz)
                return opened <= now <= closed
            except Exception:
                pass
        if market == "KR":
            return time(9, 0) <= now.time() <= time(15, 30)
        return time(9, 30) <= now.time() <= time(16, 0)

    def session_key(self, market: str, now: datetime | None = None) -> str:
        tz = MARKET_TIMEZONES[market.upper()]
        return (now or datetime.now(tz)).astimezone(tz).date().isoformat()
