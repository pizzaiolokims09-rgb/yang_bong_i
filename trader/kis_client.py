"""
kis_client.py - KIS(한국투자증권) API 통신 모듈 (하이브리드 모드)
현재가는 KIS_MARKET_ENV(기본: 매매환경)로 조회한다.
기존 차트/스캐너는 실전 시세 경로를 유지한다(Phase 2에서 분리).
주문, 잔고조회는 KIS_TRADING_ENV 설정에 따라 분기
"""
import json
import hashlib
import os
import threading
import time
import logging
from pathlib import Path
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo
from typing import Optional

import requests
from dotenv import load_dotenv
from trader.safety import ApiBudgetExceeded, ApiUsageLedger, KisApiGovernor, OrderStatus, atomic_write_json
from trader.process_lock import ProcessLock

load_dotenv(Path(__file__).resolve().parents[1] / ".env")
logger = logging.getLogger("ssangbong.kis")

TR_MAP = {
    "demo": {
        "balance":       "VTTC8434R",
        "buy":           "VTTC0012U",
        "sell":          "VTTC0011U",
        "cancel":        "VTTC0013U",
        "price":         "FHKST01010100",
        "minute_chart":  "FHKST03010200",
        "daily_chart":   "FHKST03010100",
        "volume_rank":   "FHKST01010300",
        "orderbook":     "FHKST01010200",
        "conclusion":    "VTTC0081R",
    },
    "real": {
        "balance":       "TTTC8434R",
        "buy":           "TTTC0012U",
        "sell":          "TTTC0011U",
        "cancel":        "TTTC0013U",
        "price":         "FHKST01010100",
        "minute_chart":  "FHKST03010200",
        "daily_chart":   "FHKST03010100",
        "volume_rank":   "FHPST01710000",
        "orderbook":     "FHKST01010200",
        "conclusion":    "TTTC0081R",
    },
}

class KISAPIError(RuntimeError):
    """A failed inquiry must never be interpreted as an empty account."""

    def __init__(self, message, error_code=''):
        super().__init__(message)
        # Only an API code, never an arbitrary response message, is reportable.
        code = str(error_code)
        self.error_code = code if code.isascii() and code.replace('_', '').isalnum() and len(code) <= 32 else ''


class KISAuthenticationError(KISAPIError):
    pass


class KISClient:
    """한국투자증권 API 래퍼 (하이브리드 모드)"""

    def __init__(self, data_dir: str | Path = "data", market_env: str | None = None):
        self.env = os.environ.get("KIS_TRADING_ENV", "demo").strip().lower()
        if self.env not in {"demo", "real"}:
            raise ValueError("KIS_TRADING_ENV must be demo or real")
        self.market_env = market_env or os.environ.get("KIS_MARKET_ENV", self.env)
        if self.market_env not in {"demo", "real"}:
            raise ValueError("KIS_MARKET_ENV must be demo or real")
        if self.market_env == 'demo' and self.env != 'demo':
            raise ValueError('demo quote environment requires demo account')
        self.account_pd = os.environ.get("KIS_ACCOUNT_PRODUCT_CODE", "01")

        # 1) 정보 수집용 고정 세팅 (항상 실전 API)
        self.real_app_key    = os.environ.get("KIS_APP_KEY", "")
        self.real_app_secret = os.environ.get("KIS_APP_SECRET", "")
        self.real_base_url   = "https://openapi.koreainvestment.com:9443"

        # 2) 매매용 세팅 (모의 or 실전)
        if self.env == "demo":
            self.trade_app_key    = os.environ.get("KIS_PAPER_APP_KEY", "")
            self.trade_app_secret = os.environ.get("KIS_PAPER_APP_SECRET", "")
            self.trade_account_no = os.environ.get("KIS_PAPER_ACCOUNT_NO", "")
            self.trade_base_url   = "https://openapivts.koreainvestment.com:29443"
        else:
            self.trade_app_key    = self.real_app_key
            self.trade_app_secret = self.real_app_secret
            self.trade_account_no = os.environ.get("KIS_ACCOUNT_NO", "")
            self.trade_base_url   = self.real_base_url

        self._token_cache = Path(data_dir) / "kis_token.json"
        self._token_cache.parent.mkdir(parents=True, exist_ok=True)
        self._api_error_count = 0
        # 토큰 발급 직렬화 락 (감시 스레드와 메인 스레드의 동시 발급 → 403 방지)
        self._token_lock = threading.Lock()
        # 일봉 차트 캐시 (장중 트랙 스캔이 같은 종목 일봉을 매분 재조회하는 부하 절감)
        self.governor = KisApiGovernor(str(Path(data_dir) / "kis_api_budget.json"), ApiUsageLedger(str(Path(data_dir) / "journal.db")))
        self._daily_cache: dict = {}
        self._daily_cache_ttl = 180  # 초 (당일봉 갱신을 위해 3분 제한)

        logger.info('[KIS] client started (environment=%s, account configured=%s)',
                    self.env, bool(self.trade_account_no))

    def _get_token(self, env_type: str) -> str:
        app_key = self.real_app_key if env_type == "real" else self.trade_app_key
        app_secret = self.real_app_secret if env_type == "real" else self.trade_app_secret
        base_url = self.real_base_url if env_type == "real" else self.trade_base_url
        if not app_key or not app_secret or "__YOUR_" in app_key:
            raise KISAuthenticationError("missing credentials for " + env_type)
        fingerprint = hashlib.sha256((base_url + app_key + app_secret).encode()).hexdigest()
        cache_key = f"token_{env_type}"
        with self._token_lock, ProcessLock(self._token_cache.with_suffix('.lock')):
            cached = {}
            try:
                cached = json.loads(self._token_cache.read_text(encoding="utf-8"))
                entry = cached.get(cache_key, {})
                expiry = datetime.fromisoformat(entry.get("expires_at", ""))
                if expiry.tzinfo is None:
                    expiry = expiry.astimezone()
                if (entry.get("fingerprint") == fingerprint
                        and expiry > datetime.now(timezone.utc) + timedelta(minutes=5)
                        and entry.get("token")):
                    return entry["token"]
            except (OSError, ValueError, TypeError, AttributeError):
                cached = {}
            try:
                self.governor.before_request('critical')
                response = requests.post(base_url + "/oauth2/tokenP",
                    headers={"content-type": "application/json"},
                    json={"grant_type": "client_credentials", "appkey": app_key, "appsecret": app_secret},
                    timeout=10)
                response.raise_for_status()
                data = response.json()
                token = data.get("access_token")
                if not token:
                    raise KISAuthenticationError("token response missing access token")
                seconds = min(int(data.get("expires_in", 82800)), 82800)
                if seconds <= 300:
                    raise KISAuthenticationError("token expiry too short")
            except Exception as exc:
                self.governor.ledger.record(provider='kis', endpoint='/oauth2/tokenP', task='token',
                    success=False, error_type=type(exc).__name__)
                raise KISAuthenticationError("token issuance failed (" + type(exc).__name__ + "); no automatic retry") from None
            cached[cache_key] = {"token": token, "fingerprint": fingerprint,
                "expires_at": (datetime.now(timezone.utc) + timedelta(seconds=seconds)).isoformat()}
            atomic_write_json(self._token_cache, cached)
            self.governor.ledger.record(provider='kis', endpoint='/oauth2/tokenP', task='token', success=True)
            return token

    def _headers(self, tr_id: str, env_type: str = "real") -> dict:
        app_key = self.real_app_key if env_type == "real" else self.trade_app_key
        app_secret = self.real_app_secret if env_type == "real" else self.trade_app_secret
        token = self._get_token(env_type)
        return {
            "content-type": "application/json; charset=utf-8",
            "authorization": f"Bearer {token}",
            "appkey": app_key,
            "appsecret": app_secret,
            "tr_id": tr_id,
            "custtype": "P",
        }



    # =========================================================
    # 정보 수집용 API (무조건 REAL)
    # =========================================================
    def _hashkey(self, payload: dict, env_type: str = 'real') -> str:
        '''Governed hash-key request; it counts against the critical budget.'''
        app_key = self.real_app_key if env_type == 'real' else self.trade_app_key
        app_secret = self.real_app_secret if env_type == 'real' else self.trade_app_secret
        base_url = self.real_base_url if env_type == 'real' else self.trade_base_url
        endpoint = f'{base_url}/uapi/hashkey'
        started = time.monotonic()
        try:
            self.governor.before_request('critical')
            resp = requests.post(
                endpoint,
                headers={
                    'content-type': 'application/json',
                    'appkey': app_key,
                    'appsecret': app_secret,
                },
                json=payload,
                timeout=10,
            )
            data = resp.json() if resp.content else {}
            success = resp.ok and bool(data.get('HASH'))
            self.governor.ledger.record(
                provider='kis',
                endpoint='/uapi/hashkey',
                task='hashkey',
                success=success,
                http_status=resp.status_code,
                latency_ms=(time.monotonic() - started) * 1000,
                error_type=None if success else 'INVALID_HASH_RESPONSE',
            )
            return data.get('HASH', '') if success else ''
        except Exception as exc:
            self.governor.ledger.record(
                provider='kis',
                endpoint='/uapi/hashkey',
                task='hashkey',
                success=False,
                latency_ms=(time.monotonic() - started) * 1000,
                error_type=type(exc).__name__,
            )
            logger.error('[KIS] governed hashkey failed (%s)', type(exc).__name__)
            return ''

    def _safe_request(self, method: str, url: str, **kwargs) -> Optional[dict]:
        '''Rate-limited, metered, cached and singleflight KIS request.'''
        request_class = kwargs.pop('_request_class', None)
        bypass_cache = bool(kwargs.pop('_bypass_cache', False))
        if request_class is None:
            request_class = 'critical' if '/trading/' in url else 'market'
        ttl = kwargs.pop('_cache_ttl', None)
        if ttl is None and method.upper() == 'GET':
            if 'volume-rank' in url:
                ttl = 600
            elif 'time-itemchartprice' in url:
                ttl = 60
            elif 'daily-itemchartprice' in url:
                ttl = 21600
            elif 'inquire-price' in url:
                ttl = 2
            elif 'inquire-index-price' in url:
                ttl = 5
            elif 'inquire-balance' in url or 'inquire-daily-ccld' in url:
                ttl = 3
            else:
                ttl = 0
        ttl = float(ttl or 0)
        key = self.governor.request_key(method.upper(), url, kwargs.get('params'))
        cached = None if bypass_cache else self.governor.cache.get(key)
        if cached is not None:
            self.governor.ledger.record(
                provider='kis', endpoint=url, task=request_class,
                attempted=False, success=True, cache_hit=True,
            )
            return cached

        def invoke():
            started = time.monotonic()
            status = None
            self._last_failure_code = ''
            try:
                self.governor.before_request(request_class)
                kwargs.setdefault('timeout', 10)
                request_guard = getattr(self, 'request_guard', None)
                if request_guard is not None:
                    request_guard(method.upper(), url)
                resp = requests.request(method.upper(), url, **kwargs)
                status = resp.status_code
                data = resp.json()
                if not isinstance(data, dict):
                    raise KISAPIError('response is not an object')
                success = resp.ok and str(data.get('rt_cd', '0')) == '0'
                data['_tr_cont'] = getattr(resp, 'headers', {}).get('tr_cont', '')
                self.governor.ledger.record(
                    provider='kis',
                    endpoint=url,
                    task=request_class,
                    success=success,
                    http_status=status,
                    latency_ms=(time.monotonic() - started) * 1000,
                    error_type=None if success else (f'HTTP_{status}' if not resp.ok else str(data.get('msg_cd', 'BUSINESS_ERROR'))),
                )
                if not resp.ok:
                    self._api_error_count += 1
                    self._last_failure_code = f'HTTP_{status}'
                    msg_cd = str(data.get('msg_cd', '') or '')
                    msg1 = str(data.get('msg1', '') or '')[:120]
                    logger.error('[KIS] HTTP error %s at %s (msg_cd=%s, msg1=%s)', status, url, msg_cd, msg1)
                    return None
                self._api_error_count = 0
                if success:
                    self.governor.cache.put(key, data, ttl)
                else:
                    self._last_failure_code = str(data.get('msg_cd', 'BUSINESS_ERROR'))
                return data
            except ApiBudgetExceeded as exc:
                self._last_failure_code = 'API_BUDGET_EXCEEDED'
                self.governor.ledger.record(
                    provider='kis', endpoint=url, task=request_class,
                    success=False, http_status=status,
                    latency_ms=(time.monotonic() - started) * 1000,
                    error_type='API_BUDGET_EXCEEDED',
                )
                logger.critical('[KIS] %s', exc)
                return None
            except Exception as exc:
                self._last_failure_code = f'HTTP_{status}' if status else type(exc).__name__
                self._api_error_count += 1
                self.governor.ledger.record(
                    provider='kis', endpoint=url, task=request_class,
                    success=False, http_status=status,
                    latency_ms=(time.monotonic() - started) * 1000,
                    error_type=type(exc).__name__,
                )
                logger.error('[KIS] request failed (%s)', type(exc).__name__)
                return None

        if method.upper() == 'GET':
            return self.governor.singleflight.run(key, invoke)
        return invoke()

    def enable_realtime(self, symbols) -> object:
        from trader.kis_websocket import KISRealtimeFeed
        feed = KISRealtimeFeed(self, symbols)
        self.realtime_feed = feed
        feed.start()
        return feed

    def get_quote(self, ticker: str) -> dict:
        feed = getattr(self, 'realtime_feed', None)
        if feed is not None:
            cached = feed.get_quote(ticker)
            if cached is not None:
                return cached
        result = self._safe_request(
            "GET",
            f"{self.trade_base_url if self.market_env == self.env else self.real_base_url}/uapi/domestic-stock/v1/quotations/inquire-price",
            headers=self._headers(TR_MAP[self.market_env]["price"], env_type=self.market_env),
            params={"FID_COND_MRKT_DIV_CODE": "J", "FID_INPUT_ISCD": ticker},
        )
        if not result or str(result.get("rt_cd", "")) != "0":
            raise KISAPIError("current-price inquiry failed")

        out = result.get("output", {})

        # 체결강도 = 매수체결량 합계 / 매도체결량 합계 * 100 (100 초과 = 매수 우위)
        # 주의: seln_cnqn_smtn 단독은 '매도체결량 합계'일 뿐이므로 비율로 직접 계산
        seln_qty = float(out.get("seln_cnqn_smtn", 0) or 0)   # 매도 체결량 합계
        shnu_qty = float(out.get("shnu_cnqn_smtn", 0) or 0)   # 매수 체결량 합계
        exec_strength = round(shnu_qty / seln_qty * 100, 1) if seln_qty > 0 else 0.0

        return {
            "current":    int(out.get("stck_prpr", 0)),
            "ask1":       int(out.get("askp1", 0)),
            "bid1":       int(out.get("bidp1", 0)),
            "volume":     int(out.get("acml_vol", 0)),
            "trade_amount": int(out.get("acml_tr_pbmn", 0)),
            "market_cap": int(out.get("hts_avls", 0)),
            "per":        float(out.get("per", 0) or 0),
            "high":       int(out.get("stck_hgpr", 0)),
            "low":        int(out.get("stck_lwpr", 0)),
            "open":       int(out.get("stck_oprc", 0)),
            "prev_close": int(out.get("stck_sdpr", 0)),
            "change_pct": float(out.get("prdy_ctrt", 0) or 0),
            "name":       out.get("hts_kor_isnm", ticker),
            "execution_strength": exec_strength,
            # 상장일 (YYYYMMDD)
            "listing_date": out.get("stck_lstn_date", ""),
        }

    def get_minute_chart(self, ticker: str, period: str = "1") -> list:
        result = self._safe_request(
            "GET",
            f"{self.real_base_url}/uapi/domestic-stock/v1/quotations/inquire-time-itemchartprice",
            headers=self._headers(TR_MAP["real"]["minute_chart"], env_type="real"),
            params={
                "FID_ETC_CLS_CODE": "",
                "FID_COND_MRKT_DIV_CODE": "J",
                "FID_INPUT_ISCD": ticker,
                "FID_INPUT_HOUR_1": datetime.now().strftime("%H%M%S"),
                "FID_PW_DATA_INCU_YN": "Y",
            },
        )
        if not result:
            return []

        candles = []
        for item in result.get("output2", []):
            try:
                candles.append({
                    "time":   item.get("stck_cntg_hour", ""),
                    "open":   int(item.get("stck_oprc", 0)),
                    "high":   int(item.get("stck_hgpr", 0)),
                    "low":    int(item.get("stck_lwpr", 0)),
                    "close":  int(item.get("stck_prpr", 0)),
                    "volume": int(item.get("cntg_vol", 0)),
                })
            except (ValueError, TypeError):
                continue
        return candles

    def _fetch_daily_window(self, ticker: str, start_date: str, end_date: str) -> list:
        """일봉 1회 조회 (KIS API는 1회 최대 100건 반환)"""
        result = self._safe_request(
            "GET",
            f"{self.real_base_url}/uapi/domestic-stock/v1/quotations/inquire-daily-itemchartprice",
            headers=self._headers(TR_MAP["real"]["daily_chart"], env_type="real"),
            params={
                "FID_COND_MRKT_DIV_CODE": "J",
                "FID_INPUT_ISCD": ticker,
                "FID_INPUT_DATE_1": start_date,
                "FID_INPUT_DATE_2": end_date,
                "FID_PERIOD_DIV_CODE": "D",
                "FID_ORG_ADJ_PRC": "0",
            },
        )
        if not result:
            return []

        candles = []
        for item in result.get("output2", []):
            try:
                candles.append({
                    "date":   item.get("stck_bsop_date", ""),
                    "open":   int(item.get("stck_oprc", 0)),
                    "high":   int(item.get("stck_hgpr", 0)),
                    "low":    int(item.get("stck_lwpr", 0)),
                    "close":  int(item.get("stck_clpr", 0)),
                    "volume": int(item.get("acml_vol", 0)),
                })
            except (ValueError, TypeError):
                continue
        return candles

    def get_daily_chart(self, ticker: str, start_date: str = "", end_date: str = "",
                        days: int = 90) -> list:
        """일봉 조회 (최신이 앞). KIS API의 1회 100건 한계를 페이지네이션으로 극복.
        Track E(250거래일+)/F(200거래일+) 장기 스캔이 이 페이지네이션에 의존한다."""
        if not end_date:
            end_date = datetime.now().strftime("%Y%m%d")
        if not start_date:
            start_date = (datetime.now() - timedelta(days=days)).strftime("%Y%m%d")

        # 캐시 확인 (TTL 3분)
        cache_key = (ticker, start_date, end_date)
        hit = self._daily_cache.get(cache_key)
        if hit and time.time() - hit[0] < self._daily_cache_ttl:
            return hit[1]

        candles = []
        seen_dates = set()
        cur_end = end_date
        for _ in range(5):  # 최대 5페이지 = 약 500거래일
            batch = self._fetch_daily_window(ticker, start_date, cur_end)
            if not batch:
                break
            for c in batch:
                if c["date"] and c["date"] not in seen_dates:
                    seen_dates.add(c["date"])
                    candles.append(c)
            if len(batch) < 100:
                break  # 요청 범위 내 데이터를 모두 수신함
            oldest = batch[-1].get("date", "")
            if not oldest or oldest <= start_date:
                break
            try:
                cur_end = (datetime.strptime(oldest, "%Y%m%d") - timedelta(days=1)).strftime("%Y%m%d")
            except ValueError:
                break
            time.sleep(0.05)  # KIS 초당 호출 제한 준수

        if candles:
            # 캐시 무한 증식 방지 (500개 초과 시 통째로 비움)
            if len(self._daily_cache) > 500:
                self._daily_cache.clear()
            self._daily_cache[cache_key] = (time.time(), candles)
        return candles

    def get_market_index(self, market_code: str = "0001") -> dict:
        """
        코스피(0001), 코스닥(1001) 등 시장 지수 현재가 조회
        """
        result = self._safe_request(
            "GET",
            f"{self.real_base_url}/uapi/domestic-stock/v1/quotations/inquire-index-price",
            headers=self._headers("FHPUP02100000", env_type="real"),
            params={
                "FID_COND_MRKT_DIV_CODE": "U",
                "FID_INPUT_ISCD": market_code,
            },
        )
        if not result:
            return {}
        
        out = result.get("output", {})
        return {
            "current": float(out.get("bstp_nmix_prpr", 0) or 0),
            "high": float(out.get("bstp_nmix_hgpr", 0) or 0),
            "low": float(out.get("bstp_nmix_lwpr", 0) or 0),
            "change_pct": float(out.get("bstp_nmix_prdy_ctrt", 0) or 0)
        }

    def market_drop_from_high(self) -> float:
        """KOSPI/KOSDAQ 중 당일 고점 대비 낙폭이 더 큰(더 음수인) 값을 % 로 반환.

        로그를 남기지 않으므로 스캔 사이클마다 호출해도 안전하다. 반환값이 0 또는
        양수면 낙폭 없음. 데이터 미확보 시 0.0 을 반환한다.
        (브레이커 상태기계는 이 원시 낙폭값을 임계값과 비교해 soft/hard 를 판단)
        """
        kosdaq = self.get_market_index("1001")
        time.sleep(0.05)
        kospi = self.get_market_index("0001")

        worst = 0.0
        for name, idx in [("KOSDAQ", kosdaq), ("KOSPI", kospi)]:
            if not idx or idx.get("high", 0) == 0:
                continue
            drop_from_high_pct = ((idx["current"] - idx["high"]) / idx["high"]) * 100
            if drop_from_high_pct < worst:
                worst = drop_from_high_pct
        return worst

    def is_market_crashing(self) -> bool:
        """당일 고점 대비 지수가 -3.0% 이상 급락 중인지 판단 (하위 호환 래퍼).

        신규 코드는 market_drop_from_high()로 원시 낙폭을 받아 히스테리시스 상태기계로
        처리하는 것을 권장. 이 래퍼는 외부 호출부 호환을 위해 유지한다.
        """
        return self.market_drop_from_high() <= -3.0

    def get_volume_rank(self) -> list:
        result = self._safe_request(
            "GET",
            f"{self.real_base_url}/uapi/domestic-stock/v1/quotations/volume-rank",
            headers=self._headers(TR_MAP["real"]["volume_rank"], env_type="real"),
            params={
                "FID_COND_MRKT_DIV_CODE": "J",
                "FID_COND_SCR_DIV_CODE": "20101",
                "FID_INPUT_ISCD": "0000",
                "FID_DIV_CLS_CODE": "0",
                "FID_BLNG_CLS_CODE": "0",
                "FID_TRGT_CLS_CODE": "111111111",
                "FID_TRGT_EXLS_CLS_CODE": "000000",
                "FID_INPUT_PRICE_1": "",
                "FID_INPUT_PRICE_2": "",
                "FID_VOL_CNT": "",
                "FID_INPUT_DATE_1": "",
            },
        )
        if not result:
            return []

        stocks = []
        for item in result.get("output", []):
            try:
                stocks.append({
                    "ticker":       item.get("mksc_shrn_iscd", ""),
                    "name":         item.get("hts_kor_isnm", ""),
                    "current":      int(item.get("stck_prpr", 0)),
                    "change_pct":   float(item.get("prdy_ctrt", 0) or 0),
                    "volume":       int(item.get("acml_vol", 0)),
                    "trade_amount": int(item.get("acml_tr_pbmn", 0)),
                    "market_cap":   int(item.get("hts_avls", 0) or 0),
                })
            except (ValueError, TypeError):
                continue
        return stocks

    def get_orderbook(self, ticker: str) -> dict:
        result = self._safe_request(
            "GET",
            f"{self.real_base_url}/uapi/domestic-stock/v1/quotations/inquire-asking-price-exp-ccn",
            headers=self._headers(TR_MAP["real"]["orderbook"], env_type="real"),
            params={"FID_COND_MRKT_DIV_CODE": "J", "FID_INPUT_ISCD": ticker},
        )
        if not result:
            return {"total_ask_qty": 0, "total_bid_qty": 0, "bid_ask_ratio": 0}

        out = result.get("output1", {})
        total_ask = int(out.get("total_askp_rsqn", 0) or 0)
        total_bid = int(out.get("total_bidp_rsqn", 0) or 0)
        return {
            "total_ask_qty": total_ask,
            "total_bid_qty": total_bid,
            "bid_ask_ratio": round(total_bid / max(total_ask, 1), 2),
        }

    # =========================================================
    # 매매/계좌용 API (설정에 따라 분기)
    # =========================================================
    def get_balance(self, force_refresh: bool = False) -> dict:
        return self._account_pages('inquire-balance', TR_MAP[self.env]['balance'], {
            'CANO': self.trade_account_no, 'ACNT_PRDT_CD': self.account_pd,
            'AFHR_FLPR_YN': 'N', 'OFL_YN': '', 'INQR_DVSN': '02', 'UNPR_DVSN': '01',
            'FUND_STTL_ICLD_YN': 'N', 'FNCG_AMT_AUTO_RDPT_YN': 'N', 'PRCS_DVSN': '01',
        }, force_refresh)


    def place_order(self, ticker: str, side: str, quantity: int, price: int = 0) -> dict:
        '''Submit without ever converting an ambiguous response into success.'''
        mode = os.environ.get('TRADING_MODE', 'shadow').strip().lower()
        if mode == 'shadow':
            return {
                'blocked': True,
                'status': OrderStatus.REJECTED.value,
                'reason': 'TRADING_MODE=shadow',
                'order_no': '',
            }
        if mode == 'live':
            if self.env != 'real' or os.environ.get('ENABLE_LIVE_TRADING', 'false').lower() != 'true':
                return {
                    'blocked': True,
                    'status': OrderStatus.REJECTED.value,
                    'reason': 'live mode requires real account and ENABLE_LIVE_TRADING=true',
                    'order_no': '',
                }
        elif mode != 'paper' or self.env != 'demo':
            return {
                'blocked': True,
                'status': OrderStatus.REJECTED.value,
                'reason': 'paper mode requires KIS_TRADING_ENV=demo',
                'order_no': '',
            }
        if side not in {'BUY', 'SELL'} or int(quantity) <= 0:
            return {
                'error': 'invalid order',
                'status': OrderStatus.REJECTED.value,
                'order_no': '',
            }

        tr_id = TR_MAP[self.env]['buy'] if side == 'BUY' else TR_MAP[self.env]['sell']
        body = {
            'CANO': self.trade_account_no,
            'ACNT_PRDT_CD': self.account_pd,
            'PDNO': ticker,
            'ORD_DVSN': '00' if price > 0 else '01',
            'ORD_QTY': str(quantity),
            'ORD_UNPR': str(price) if price > 0 else '0',
            'EXCG_ID_DVSN_CD': 'KRX',
            'SLL_TYPE': '',
            'CNDT_PRIC': '',
        }
        # KIS API에서 2026-11-24부로 /uapi/hashkey 폐지 (EGW00318): hashkey 없이 주문 전송
        headers = self._headers(tr_id, env_type=self.env)
        result = self._safe_request(
            'POST',
            f'{self.trade_base_url}/uapi/domestic-stock/v1/trading/order-cash',
            headers=headers,
            json=body,
            _request_class='critical',
        )
        if not result:
            return {
                'error': 'transport or HTTP failure',
                'status': OrderStatus.UNKNOWN.value,
                'order_no': '',
            }
        rt_cd = str(result.get('rt_cd', ''))
        output = result.get('output') if isinstance(result.get('output'), dict) else {}
        order_no = str(output.get('ODNO', output.get('odno', '')) or '').strip()
        if rt_cd != '0':
            return {
                'error': result.get('msg1', 'broker rejected order'),
                'status': OrderStatus.REJECTED.value,
                'order_no': '',
                'raw': result,
            }
        if not order_no:
            return {
                'error': 'HTTP/business success without order number',
                'status': OrderStatus.UNKNOWN.value,
                'order_no': '',
                'raw': result,
            }
        logger.info('[KIS] order accepted: %s %s x %s order=%s', side, ticker, quantity, order_no)
        return {
            'status': OrderStatus.ACCEPTED.value,
            'order_no': order_no,
            'raw': result,
        }


    def cancel_order(self, order_no: str, ticker: str, quantity: int) -> dict:
        mode = os.environ.get('TRADING_MODE', 'shadow').strip().lower()
        permitted = (mode == 'paper' and self.env == 'demo') or (
            mode == 'live' and self.env == 'real' and os.environ.get('ENABLE_LIVE_TRADING', 'false').lower() == 'true')
        if not permitted:
            return {'status': OrderStatus.REJECTED.value, 'error': 'cancel blocked by trading mode'}
        if not order_no:
            return {'status': OrderStatus.UNKNOWN.value, 'error': 'missing order number'}
        tr_id = TR_MAP[self.env]['cancel']
        rows = self.get_conclusions(force_refresh=True)
        row = next((r for r in rows if str(r.get('odno', r.get('ODNO', ''))) == str(order_no)), {})
        orgno = row.get('ord_gno_brno', row.get('KRX_FWDG_ORD_ORGNO', ''))
        if not orgno:
            return {'status': OrderStatus.UNKNOWN.value, 'error': 'cancel organization number unavailable'}
        body = {
            'CANO': self.trade_account_no,
            'ACNT_PRDT_CD': self.account_pd,
            'KRX_FWDG_ORD_ORGNO': orgno,
            'ORGN_ODNO': order_no,
            'ORD_DVSN': '01',
            'RVSE_CNCL_DVSN_CD': '02',
            'ORD_QTY': str(quantity),
            'ORD_UNPR': '0',
            'QTY_ALL_ORD_YN': 'Y',
            'EXCG_ID_DVSN_CD': 'KRX',
        }
        # KIS API에서 2026-11-24부로 /uapi/hashkey 폐지 (EGW00318): hashkey 없이 취소 전송
        headers = self._headers(tr_id, env_type=self.env)
        result = self._safe_request(
            'POST',
            f'{self.trade_base_url}/uapi/domestic-stock/v1/trading/order-rvsecncl',
            headers=headers,
            json=body,
            _request_class='critical',
        )
        if not result:
            return {'status': OrderStatus.UNKNOWN.value, 'error': 'cancel response unknown'}
        if str(result.get('rt_cd', '')) != '0':
            return {
                'status': OrderStatus.REJECTED.value,
                'error': result.get('msg1', 'cancel rejected'),
                'raw': result,
            }
        output = result.get('output') if isinstance(result.get('output'), dict) else {}
        cancel_no = str(output.get('ODNO', '') or order_no).strip()
        if not cancel_no:
            return {'status': OrderStatus.UNKNOWN.value, 'error': 'cancel order number missing', 'raw': result}
        return {'status': OrderStatus.CANCELLED.value, 'order_no': cancel_no, 'raw': result}

    def get_conclusions(self, force_refresh: bool = False) -> list:
        return self._account_pages('inquire-daily-ccld', TR_MAP[self.env]['conclusion'],
            self._conclusion_params('00'), force_refresh)['output1']

    def get_unfilled_orders(self, force_refresh: bool = False) -> Optional[list]:
        try:
            return self._account_pages('inquire-daily-ccld', TR_MAP[self.env]['conclusion'],
                self._conclusion_params('02'), force_refresh)['output1']
        except KISAPIError:
            return None

    def _conclusion_params(self, division: str) -> dict:
        today = datetime.now(ZoneInfo('Asia/Seoul')).strftime('%Y%m%d')
        return {'CANO': self.trade_account_no, 'ACNT_PRDT_CD': self.account_pd,
            'INQR_STRT_DT': today, 'INQR_END_DT': today, 'SLL_BUY_DVSN_CD': '00',
            'INQR_DVSN': '00', 'PDNO': '', 'CCLD_DVSN': division, 'ORD_GNO_BRNO': '',
            'ODNO': '', 'INQR_DVSN_3': '00', 'INQR_DVSN_1': '', 'EXCG_ID_DVSN_CD': 'KRX'}

    def _account_pages(self, endpoint: str, tr_id: str, params: dict, force_refresh: bool) -> dict:
        params = dict(params, CTX_AREA_FK100='', CTX_AREA_NK100='')
        rows, seen = [], set()
        summary = None
        continuation = ''
        for _ in range(100):
            result = None
            for attempt in range(3):
                headers = self._headers(tr_id, env_type=self.env)
                headers['tr_cont'] = continuation
                result = self._safe_request('GET', self.trade_base_url + '/uapi/domestic-stock/v1/trading/' + endpoint,
                    headers=headers, params=dict(params), _request_class='critical', _bypass_cache=force_refresh)
                if result is not None:
                    break
                if getattr(self, '_last_failure_code', '') not in {'HTTP_500', 'HTTP_502', 'HTTP_503', 'HTTP_504'} or attempt == 2:
                    break
                wait_sec = 1.2 * (attempt + 1)
                logger.warning('[KIS] %s 일시적 %s 오류, %.1f초 후 재시도 (%d/2)', endpoint, self._last_failure_code, wait_sec, attempt + 1)
                time.sleep(wait_sec)
            if (not result or str(result.get('rt_cd', '')) != '0'
                    or not isinstance(result.get('output1'), list)):
                code = result.get('msg_cd', 'INVALID_RESPONSE') if isinstance(result, dict) else (
                    getattr(self, '_last_failure_code', '') or 'NO_RESPONSE')
                raise KISAPIError(endpoint + ' failed', code)
            rows.extend(result['output1'])
            if summary is None:
                summary = result.get('output2')
            fk = str(result.get('ctx_area_fk100', result.get('CTX_AREA_FK100', '')) or '')
            nk = str(result.get('ctx_area_nk100', result.get('CTX_AREA_NK100', '')) or '')
            more = result.get('_tr_cont') in {'M', 'F'} or bool(nk.strip())
            if not more:
                if endpoint == 'inquire-balance' and (not isinstance(summary, list) or not summary):
                    raise KISAPIError('balance summary missing')
                return {'rt_cd': '0', 'output1': rows, 'output2': summary}
            if (fk, nk) in seen or not nk.strip():
                raise KISAPIError('pagination cursor invalid; account state unknown')
            seen.add((fk, nk))
            params.update(CTX_AREA_FK100=fk, CTX_AREA_NK100=nk)
            continuation = 'N'
        raise KISAPIError('pagination limit exceeded; account state unknown')

    def get_financial_summary(self, ticker: str) -> dict:
        """
        네이버 금융 크롤링으로 유보율/총자산증감률 조회
        Track D 세력주 매집 재무 필터용
        """
        result = {"retention_ratio": 0, "asset_growth_pct": 0}
        try:
            url = f"https://finance.naver.com/item/main.naver?code={ticker}"
            headers = {'User-Agent': 'Mozilla/5.0'}
            resp = requests.get(url, headers=headers, timeout=5)
            resp.encoding = 'euc-kr'

            from bs4 import BeautifulSoup
            soup = BeautifulSoup(resp.content, 'lxml', from_encoding='euc-kr')

            # 유보율 추출 (네이버 금융 종목 메인 페이지 테이블)
            tables = soup.find_all('table', {'class': 'tb_type1'})
            for table in tables:
                for row in table.find_all('tr'):
                    th = row.find('th')
                    tds = row.find_all('td')
                    if th and '유보율' in th.text and tds:
                        text = tds[0].text.strip().replace(',', '').replace('%', '')
                        try:
                            result["retention_ratio"] = float(text)
                        except ValueError:
                            pass
                    if th and '총자산' in th.text and len(tds) >= 2:
                        try:
                            cur = float(tds[0].text.strip().replace(',', ''))
                            prev = float(tds[1].text.strip().replace(',', ''))
                            if prev > 0:
                                result["asset_growth_pct"] = round((cur - prev) / prev * 100, 1)
                        except (ValueError, IndexError):
                            pass

            logger.info(f"[KIS] 재무요약 {ticker}: 유보율={result['retention_ratio']}%, "
                        f"총자산증감={result['asset_growth_pct']}%")
        except Exception as e:
            logger.warning(f"[KIS] 재무요약 크롤링 실패 ({ticker}): {e}")
        return result

