import logging
import asyncio
from telegram_ui import YangbongBot
from broker_kis import KISBroker, KISAPIError
from trader.kis_client import KISAPIError as TraderKISAPIError
from council import MultiAssetCouncil
from data_provider import MarketDataProvider
from state_manager import StateManager
from config import INITIAL_WEIGHTS, TELEGRAM_BOT_TOKEN, GEMINI_API_KEY, KIS_API_KEY, KIS_API_SECRET, KIS_CANO, KIS_ACNT_PRDT_CD, KIS_IS_PAPER

from rebalancer import Rebalancer
from chat_parser import ChatParser
from trend_hunter import TrendHunter
from market_sentinel import MarketSentinel
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from datetime import datetime, timedelta
import pytz

# Configure Logging
logging.basicConfig(
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    level=logging.INFO
)

async def handle_api_error(e, broker, bot, state_manager=None):
    logging.error(f"⚠️ [API 통신 장애 감지] KISAPIError: {e}")
    kst = pytz.timezone('Asia/Seoul')
    now = datetime.now(kst)
    
    # KIS API 연속 실패 처리
    failures = 0
    if state_manager:
        # [수정] 이미 쿨다운 중이면 카운터를 추가로 올리지 않음 (카운터 무한 누적 방지)
        if state_manager.is_kis_in_cooldown():
            logging.info("⚠️ KIS API 쿨다운 중. 추가 알림 생략.")
        else:
            failures = state_manager.record_kis_failure()
            if failures >= 3:
                state_manager.set_kis_cooldown(900)  # 15분 쿨다운
                msg = f"⚠️ KIS API 연속 {failures}회 실패. 15분 동안 API 호출을 차단합니다."
                logging.warning(msg)
                await bot.send_notification(msg)
            else:
                logging.warning(f"⚠️ [일시적 KIS 오류] {failures}회 연속 실패 중. (3회 미만이면 알림 생략)")
    
    is_night_maintenance = False
    if now.hour == 23 and now.minute >= 30:
        is_night_maintenance = True
    elif 0 <= now.hour < 6:
        is_night_maintenance = True
        
    if is_night_maintenance:
        if now.hour == 23:
            target = (now + timedelta(days=1)).replace(hour=8, minute=0, second=0, microsecond=0)
        else:
            target = now.replace(hour=8, minute=0, second=0, microsecond=0)
            
        sleep_seconds = (target - now).total_seconds()
        msg = f"🛠️ [API 통신 장애] 증권사 서버 점검이 감지되었습니다.\n다음 날 아침 8시까지 봇을 수면 모드(Hibernation)로 전환합니다.\n(예상 대기: {sleep_seconds/3600:.1f}시간)"
        logging.warning(msg)
        await bot.send_notification(msg)
        
        await asyncio.sleep(sleep_seconds)
        
        logging.info("☀️ 기상 완료! KIS 토큰을 즉각 재발급받으며 세션을 복구합니다...")
        broker.auth()
        if state_manager:
            state_manager.record_kis_success()
        await bot.send_notification("☀️ [수면 해제 & 세션 복구 완료] 양봉이가 기상하여 접속 토큰을 갱신하고 정상 작동을 재개합니다.")
    else:
        # 야간 점검이 아닌 일반 주간 장애 시
        if state_manager and state_manager.is_kis_in_cooldown():
            logging.info("⚠️ KIS API 쿨다운 중. 추가 알림 생략.")
        else:
            # 쿨다운 상태가 아닌 단순 실패 시 (3회 미만)
            logging.warning("⚠️ [일시적 서버 과부하] KIS API 오류 발생. (텔레그램 알림 생략)")


async def run_market_surveillance(state_manager, broker, data_provider, council, bot, rebalancer):
    """15분마다 돌아가는 시장 가격 모니터링 및 배당금(DRIP) 스나이핑 백그라운드 태스크"""
    if not state_manager.state.get('is_auto_mode',False) or not broker.execution_runtime.is_open():return
    try:
        if state_manager.state.get("is_emergency_stop", False):
            logging.warning("🚨 [긴급] 패닉 모드가 활성화되어 있습니다. 감시 태스크를 스킵합니다.")
            return
        
        # [패치] KIS API 쿨다운 중이면 태스크 스킵 (불필요한 재시도 방지)
        if state_manager.is_kis_in_cooldown():
            logging.info("⚠️ KIS API 쿨다운 중. 시장 감시 태스크를 스킵합니다.")
            return
            
        logging.info("🔍 [스케줄링 태스크] 정기 시장 감시 및 잔고 추적을 시작합니다...")
        market_data = await data_provider.get_latest_data(bot)
        balance_data = broker.get_balance()
        
        # --- 🎯 [Smart DRIP] 배당금 감지 로직 (하드코딩 방식 - AI 호출 없음) ---
        current_cash = balance_data.get("cash", 0)
        last_cash = state_manager.state.get("last_cash_balance", current_cash)
        cash_diff = current_cash - last_cash
        
        if cash_diff >= 10000:
            logging.info(f"💰 현금 급증 감지: +{cash_diff:,}원 (배당금 등)")
            # [패치] AI 호출 제거: 목표 비중 대비 가장 부족한 종목에 자동 투자 (하드코딩)
            from config import ASSET_TICKERS
            config_assets = state_manager.portfolio_config.get("assets", {})  # {name: target_weight}
            holdings = balance_data.get("assets", {})  # {ticker: {quantity, price, ...}}
            total_value = balance_data.get("total_value", 1)

            # 각 종목의 목표 비중 vs 현재 비중 차이를 계산하여 가장 부족한 종목 선택
            best_target = None
            best_gap = -999
            for asset_name, target_pct in config_assets.items():
                ticker = ASSET_TICKERS.get(asset_name)
                if not ticker:
                    continue
                current_info = holdings.get(ticker, {})
                current_val = current_info.get("quantity", 0) * current_info.get("price", 0)
                current_pct = (current_val / total_value * 100) if total_value > 0 else 0
                gap = target_pct - current_pct  # 양수이면 부족
                if gap > best_gap:
                    best_gap = gap
                    best_target = {"name": asset_name, "ticker": ticker}
            
            if best_target and best_gap > 0.5:  # 0.5% 이상 부족한 경우만 매수
                ticker = best_target["ticker"]
                price = broker.get_price(ticker)
                if price > 0:
                    qty = int(cash_diff / price)
                    if qty > 0:
                        logging.info(f"[Smart DRIP] {best_target['name']} {qty}주 매수 스나이핑 실행")
                        broker.place_order(ticker, qty, "BUY")
                        await bot.send_notification(
                            f"🎯 [DRIP 스나이핑]\n\n"
                            f"새로운 현금(배당금) {cash_diff:,}원이 입금되었습니다!\n"
                            f"목표 비중 대비 가장 부족한 {best_target['name']} {qty}주를 추가 매수했습니다."
                        )
        
        # 현금 잔고 업데이트
        state_manager.state["last_cash_balance"] = balance_data.get("cash", 0)
        state_manager.save_state()
        
        # --- 시장 이상 감지 (Crash Check) - 하드코딩 안전장치만 작동 (패치: AI 호출 제거) ---
        from config import ASSET_TICKERS
        name_map = {
            "NIKKEI225": "일본니케이225", "CSI300": "차이나CSI300", "K200TR": "200TR",
            "NASDAQ100": "미국나스닥100", "NIFTY50": "인도Nifty", "DIVIDEND_DOW": "미국배당다우존스",
            "GOLD": "ACE KRX금현물"
        }

        for eng_name, info in market_data.items():
            if isinstance(info, dict) and info.get("is_real_crash", False):
                kor_name = name_map.get(eng_name)
                ticker = ASSET_TICKERS.get(kor_name) if kor_name else None
                
                if ticker and not state_manager.is_ticker_in_crisis(ticker):
                    await bot.send_notification(
                        f"🚨 [시장 긴급 상황 발생]\n\n"
                        f"실제 자산인 {kor_name}({ticker}) 종목의 폭락이 2차 검증을 통해 확인되었습니다.\n"
                        f"즉시 보유 비중 50%를 매도(브레이크)하고 위기 모드로 전환합니다.\n"
                        f"(포트폴리오 재배치는 오후 3시 정규 리밸런싱 시점에 AI 위원회가 수행합니다.)"
                    )
                    
                    logging.critical(f"🚨 [변동성 브레이크] {kor_name}({ticker}) 폭락 감지! 브레이크를 가동합니다.")
                    state_manager.set_crisis_mode(ticker, True)
                    await rebalancer.execute_emergency_brake(ticker, kor_name)
                    # [패치] AI 위원회 긴급 소집 제거 - 브레이크만 작동시키고, 재배치는 15시 정규 리밸런싱에 위임
                    logging.info(f"✅ [변동성 브레이크 완료] {kor_name} 50% 매도 실행. 재배치는 15시 정규 리밸런싱에서 수행됩니다.")
        
        # 스케줄 종료 후 메모리 최적화
        state_manager.optimize_memory()
            
    except (KISAPIError, TraderKISAPIError) as e:
        await handle_api_error(e, broker, bot, state_manager)
    except Exception as e:
        logging.error(f"Error in market surveillance task: {e}")

async def run_daily_rebalance(state_manager,broker,data_provider,council,bot,rebalancer):
    import asyncio
    from rebalance_runtime import validate_weights
    if state_manager.state.get('is_emergency_stop',False) or not state_manager.state.get('is_auto_mode',False):return
    if not broker.execution_runtime.is_open():return
    # A persisted STARTED state survives process restart and prevents a second daily decision.
    day=broker.execution_runtime.day()
    with broker.execution_runtime.lock:
        if state_manager.state.get('daily_rebalance_date')==day:return
        state_manager.state.update(daily_rebalance_date=day,daily_rebalance_status='STARTED')
        state_manager.save_state()
    try:
        market_data=await data_provider.get_latest_data(bot)
        from data_provider import validate_market_data
        validate_market_data(market_data)
        balance_data=await asyncio.to_thread(broker.get_balance)
        decision=await council.generate_rebalance_decision(state_manager,market_data,balance_data)
        if not isinstance(decision,dict):raise ValueError('Invalid AI decision')
        action=decision.get('action')
        if action not in {'HOLD','REBALANCE','CRISIS_RESOLVED'}:raise ValueError('AI decision failed')
        minutes=decision.get('minutes','')
        await state_manager.add_meeting_record(minutes,summarizer_fn=council.summarize_instructions)
        if action=='REBALANCE':
            weights=validate_weights(decision.get('weights'),state_manager.portfolio_config['assets'])
            # Snapshot the plan with the old managed universe before persisting new weights.
            orders,tlh,dust,bad_prices=await asyncio.to_thread(rebalancer.calculate_orders,weights)
            if bad_prices:raise ValueError('Incomplete price snapshot; no order allowed')
            state_manager.update_portfolio_config({'assets':weights})
            state_manager.state['last_rebalancing_plan']=decision;state_manager.save_state()
            broker.execution_runtime.context='daily:'+day
            results=await rebalancer.execute_rebalancing(orders,[])
            status='FILLED' if results else 'NO_ORDERS'
            text=f'📅 [일일 리밸런싱] {len(results)}개 주문 체결 확인 완료.\n{minutes}' if results else f'📅 [일일 리밸런싱] 정수 주수 기준 변경 주문 없음.\n{minutes}'
        elif action=='CRISIS_RESOLVED':
            state_manager.state['crisis_tickers']=[]
            status='CRISIS_RESOLVED';text=f'📅 [AI 판단] 위기 상태 해제.\n{minutes}'
        else:
            status='HOLD';text=f'📅 [AI 판단] 기존 비중 유지.\n{minutes}'
        state_manager.state['daily_rebalance_status']=status;state_manager.save_state()
        await bot.send_notification(text)
    except Exception as exc:
        state_manager.state['daily_rebalance_status']='REVIEW_REQUIRED';state_manager.save_state()
        logging.exception('Daily rebalance requires review: %s', exc)
        await bot.send_notification('⚠️ 일일 리밸런싱을 중단했습니다. 미확인 주문이나 판단 오류를 점검해야 합니다. 자동 재주문은 하지 않습니다.')
    finally:
        broker.execution_runtime.context='direct'



async def run_sentinel_scan(sentinel, state_manager, bot):
    """장 중 15분 간격으로 실행되는 시장 구조 감시 태스크"""
    try:
        logging.info("🛡️ [MarketSentinel] 시장 구조적 위험 신호 스캔 시작...")
        scan_result = await sentinel.run_full_scan(state_manager, bot)

        alerts = scan_result.get("alerts_sent", 0)
        exposure = scan_result.get("dynamic_exposure", {})
        exposure_pct = exposure.get("max_exposure_pct", 100) if exposure else 100

        logging.info(
            f"🛡️ [MarketSentinel] 스캔 완료. "
            f"알림 발송: {alerts}건, "
            f"가변 비중: {exposure_pct}%"
        )
    except (KISAPIError, TraderKISAPIError) as e:
        logging.error(f"⚠️ [MarketSentinel] KIS API 오류로 스캔 스킵: {e}")
        await bot.send_notification(
            f"⚠️ **[MarketSentinel API 오류]**\n"
            f"한투 거래소가 점검중이거나 장마감 시간이어서 API 호출이 실패했습니다.\n"
            f"사유: {str(e)[:200]}"
        )
    except Exception as e:
        logging.error(f"❌ [MarketSentinel] 스캔 중 예외 발생: {e}")


async def send_expiry_alerts(bot):
    """만기일 알림을 확인하고 해당하는 경우 텔레그램으로 발송합니다."""
    try:
        kst = pytz.timezone('Asia/Seoul')
        today = datetime.now(kst).date()
        expiry_dates = MarketSentinel.get_next_expiry_dates(months_ahead=2)

        for expiry in expiry_dates:
            days_diff = (expiry["date"] - today).days

            # 2일 전, 1일 전, 당일 알림
            if days_diff in [2, 1, 0]:
                msg = MarketSentinel.format_expiry_alert(expiry, days_diff)
                await bot.send_notification(msg)
                logging.info(f"📅 [만기일 알림] {expiry['label']} (D-{days_diff})")
                break  # 가장 가까운 만기일만 알림

    except Exception as e:
        logging.error(f"❌ [만기일 알림] 오류: {e}")

async def retry_failed_orders(broker,state_manager,bot):
    import asyncio
    # Poll exact owned order IDs; never cancel/re-submit an ambiguous quantity.
    if broker.execution_runtime.is_open():
        await asyncio.to_thread(broker.execution_runtime.recover)

            # 실패 시 그대로 큐에 남겨둬 다음 사이클을 기다림

def build_scheduler(state_manager,broker,data_provider,council,bot,rebalancer,sentinel):
    scheduler = AsyncIOScheduler(timezone=pytz.timezone('Asia/Seoul'),job_defaults={'max_instances':1,'coalesce':True,'misfire_grace_time':60})
    
    # [신규] 15분 간격 앰뷸런스 매매 재시도 스케줄 (가장 높은 우선도)
    scheduler.add_job(
        retry_failed_orders,
        trigger='cron',
        minute='*/15',
        second=10,  # [패치] API 병목 방지를 위해 10초 딜레이
        day_of_week='mon-fri',
        args=[broker, state_manager, bot]
    )
    
    # 1. 시장 감시 및 DRIP 태스크 (한국 장 평일 09:00 ~ 14:45, 15분 간격 실행)
    scheduler.add_job(
        run_market_surveillance, 
        'cron', 
        day_of_week='mon-fri',
        hour='9-14',
        minute='0,15,30,45',
        second=0,   # 정각 실행
        args=[state_manager, broker, data_provider, council, bot, rebalancer],
        id='market_surveillance_task'
    )
    
    # 2. 정규 리밸런싱 (한국 장 평일 마감 30분 전인 15:00 정각 1회 실행)
    scheduler.add_job(
        run_daily_rebalance, 
        'cron', 
        day_of_week='mon-fri',
        hour=15, 
        minute=0, 
        second=20,  # [패치] API 병목 방지를 위해 20초 딜레이
        args=[state_manager, broker, data_provider, council, bot, rebalancer],
        id='daily_rebalance_task'
    )
    
    # 3. [신규] MarketSentinel 시장 구조 감시 (장 중 09:05 ~ 15:20, 15분 간격)
    scheduler.add_job(
        run_sentinel_scan,
        'cron',
        day_of_week='mon-fri',
        hour='9-15',
        minute='5,20,35,50',
        args=[sentinel, state_manager, bot],
        id='sentinel_scan_task'
    )
    
    # 4. [신규] 만기일 알림 (2일 전/1일 전: 14:00, 당일: 08:30)
    scheduler.add_job(
        send_expiry_alerts,
        'cron',
        day_of_week='mon-fri',
        hour=14,
        minute=0,
        args=[bot],
        id='expiry_alert_afternoon'
    )
    scheduler.add_job(
        send_expiry_alerts,
        'cron',
        day_of_week='mon-fri',
        hour=8,
        minute=30,
        args=[bot],
        id='expiry_alert_morning'
    )
    
    return scheduler

async def main():
    logging.info("Initializing Yangbong-i Bot (KIS + Gemini Version)...")
    
    # Initialize components
    state_manager = StateManager()
    broker = KISBroker(KIS_API_KEY, KIS_API_SECRET, f"{KIS_CANO}{KIS_ACNT_PRDT_CD}", KIS_IS_PAPER)
    from rebalance_runtime import make_runtime
    broker.execution_runtime=make_runtime(broker,state_manager)

    data_provider = MarketDataProvider()
    council = MultiAssetCouncil(GEMINI_API_KEY, state_manager)
    chat_parser = ChatParser(GEMINI_API_KEY, state_manager)
    trend_hunter = TrendHunter(GEMINI_API_KEY, state_manager)
    rebalancer = Rebalancer(broker, state_manager)
    sentinel = MarketSentinel(broker)  # 신규: 시장 구조 감시 모듈
    
    bot = YangbongBot(
        TELEGRAM_BOT_TOKEN, 
        state_manager, 
        broker, 
        council, 
        data_provider,
        chat_parser,
        rebalancer,
        trend_hunter
    )
    
    # 의존성 브로커 내부 주입 (Rate Limiter 연동용)
    broker.state_manager = state_manager
    broker.bot = bot
    
    # Auth broker
    broker.auth()
    
    # 텔레그램 봇 비동기 실행 (이벤트 기반 대기)
    await bot.start_polling()
    
    # K-API를 통한 데이터 강제 동기화 (복구 및 안전 부팅)
    await rebalancer.boot_sequence_audit()
    
    logging.info("Yangbong-i is ready! Switching to Event-driven Async architecture.")
    
    # CPU 점유율 극소화를 위한 APScheduler 세팅 (한국 표준시 기준)
    from migration_safety import orders_enabled
    if not orders_enabled():
        logging.info('Read-only migration: scheduled trading and AI tasks suspended; Telegram status available')
        await asyncio.Event().wait()

    scheduler = build_scheduler(state_manager,broker,data_provider,council,bot,rebalancer,sentinel)

    scheduler.start()
    import json
    logging.info("Scheduler ready: %s",json.dumps([{'id':j.id,'next':j.next_run_time.isoformat()} for j in scheduler.get_jobs()]))
    logging.info(
        "APScheduler has been started with Asia/Seoul timezone. "
        "Configured tasks: Surveillance(Mon-Fri 09-14:45, every 15m), "
        "Rebalance(Mon-Fri at 15:00 KST), "
        "Sentinel(Mon-Fri 09:05-15:20, every 15m), "
        "ExpiryAlert(Mon-Fri 08:30 & 14:00)."
    )
    
    # 메인 스레드를 무기한으로 잠재워 CPU 점유율을 0%에 가깝게 유지 (Event-driven)
    await asyncio.Event().wait()

if __name__ == "__main__":
    asyncio.run(main())
