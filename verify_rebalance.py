import os,unittest,tempfile,threading
from pathlib import Path
from types import SimpleNamespace
from datetime import datetime
from zoneinfo import ZoneInfo
from unittest.mock import patch,Mock,AsyncMock
from migration_safety import guard_request,ReadOnlyTradingBlocked
from rebalance_runtime import RebalanceRuntime,calculate_plan,validate_weights
from trader.broker import BrokerAdapter,BrokerOrder,BrokerPosition,BrokerFill
from trader.execution import ExecutionStore
from trader.safety import OrderStatus

class State:
    def __init__(self):
        self.state={'seed_amount':200000,'protected_amount':0,'max_exposure_pct':100,'is_auto_mode':True,'is_emergency_stop':False}
        self.portfolio_config={'assets':{'200TR':100}};self.add_meeting_record=AsyncMock()
    def save_state(self):pass
    def update_portfolio_config(self,p):self.portfolio_config=p
    def is_ticker_in_crisis(self,t):return False
    def is_bottom_fishing_active(self):return False
    def check_and_update_rate_limit(self,v):return True,''

class Client:
    env='real';trade_base_url='https://example.test';trade_account_no='12345678';account_pd='01'
    def __init__(self):self.qty=5;self.cash=100000;self.orders=[];self.unknown=False;self.fill=None;self.power_qty=100
    def get_quote(self,t):return {'current':10000}
    def get_balance(self,**k):return {'output1':[{'pdno':'278530','hldg_qty':str(self.qty),'prpr':'10000','prdt_name':'TEST'}],'output2':[{'nass_amt':str(self.cash+self.qty*10000),'dnca_tot_amt':str(self.cash)}]}
    def get_unfilled_orders(self,**k):return []
    def _headers(self,*a,**k):return {}
    def _safe_request(self,*a,**k):return {'rt_cd':'0','output':{'ord_psbl_cash':str(self.cash),'nrcvb_buy_qty':str(self.power_qty)}}

class Adapter(BrokerAdapter):
    market='KR'
    def __init__(self,c):self.c=c
    def submit_order(self,ticker,side,quantity,price,key):
        self.c.orders.append({'id':'O'+str(len(self.c.orders)+1),'ticker':ticker,'side':side,'quantity':quantity,'applied':0})
        return BrokerOrder('' if self.c.unknown else self.c.orders[-1]['id'],'KR',ticker,side,quantity,OrderStatus.UNKNOWN if self.c.unknown else OrderStatus.ACCEPTED,{})
    def cancel_order(self,*a):raise AssertionError('Automatic cancellation forbidden')
    def list_positions(self,force_refresh=False):return [BrokerPosition('KR','278530',self.c.qty,10000,'KRW')] if self.c.qty else []
    def get_cash(self):return {'dnca_tot_amt':self.c.cash}
    def list_fills(self,force_refresh=False):
        result=[]
        for o in self.c.orders:
            if self.c.unknown:continue
            qty=o['quantity'] if self.c.fill is None else min(self.c.fill,o['quantity']);delta=qty-o['applied']
            self.c.qty+=delta if o['side']=='BUY' else -delta;self.c.cash+=(-delta if o['side']=='BUY' else delta)*10000;o['applied']=qty
            if qty:result.append(BrokerFill(o['id'],'KR',o['ticker'],o['side'],qty,10000,'2026-10-13T15:00:00+09:00',{'_cumulative':True}))
        return result
    def get_order(self,id):
        o=next(o for o in self.c.orders if o['id']==id)
        status=OrderStatus.FILLED if o['applied']==o['quantity'] else OrderStatus.PARTIALLY_FILLED if o['applied'] else OrderStatus.ACCEPTED
        return BrokerOrder(id,'KR',o['ticker'],o['side'],o['quantity'],status,{})

class Clock:
    degraded=False
    def is_open(self,m):return True

class ExecutionTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.state=State();self.client=Client();self.owner=SimpleNamespace(is_emergency_stop=False)
        self.store=ExecutionStore(str(Path(self.tmp.name)/'orders.db'))
        self.r=RebalanceRuntime(self.owner,self.state,self.client,Adapter(self.client),self.store,Clock(),timeout=0)
        self.env=patch.dict(os.environ,{'YANGBONG_READ_ONLY':'0','YANGBONG_ALLOW_ORDERS':'1'});self.env.start()
    def tearDown(self):self.env.stop();self.tmp.cleanup()
    def test_buy_confirmed_and_replay(self):
        self.assertEqual(self.r.submit('278530',1,'BUY')['status'],'FILLED');self.r.submit('278530',1,'BUY');self.assertEqual(len(self.client.orders),1)
    def test_sell_confirmed_and_replay(self):
        self.r.submit('278530',5,'SELL');self.r.submit('278530',5,'SELL');self.assertEqual(len(self.client.orders),1)
    def test_unknown_survives_restart(self):
        self.client.unknown=True
        with self.assertRaises(RuntimeError):self.r.submit('278530',1,'BUY')
        restored=RebalanceRuntime(self.owner,self.state,self.client,Adapter(self.client),self.store,Clock(),timeout=0)
        with self.assertRaises(RuntimeError):restored.submit('278530',1,'BUY')
        self.assertEqual(len(self.client.orders),1)
    def test_partial_is_not_complete_or_resent(self):
        self.client.fill=1
        with self.assertRaises(RuntimeError):self.r.submit('278530',2,'SELL')
        with self.assertRaises((RuntimeError,ValueError)):self.r.submit('278530',2,'SELL')
        self.assertEqual(len(self.client.orders),1);self.assertEqual(self.store.filled_quantity('O1'),1)
    def test_protected_cash(self):
        self.state.state['protected_amount']=100000
        with self.assertRaises(ValueError):self.r.submit('278530',1,'BUY')
        self.assertEqual(self.client.orders,[])
    def test_seed_limit(self):
        self.state.state['seed_amount']=55000
        with self.assertRaises(ValueError):self.r.submit('278530',1,'BUY')
    def test_exposure_limit(self):
        self.state.state['max_exposure_pct']=20
        with self.assertRaises(ValueError):self.r.submit('278530',1,'BUY')
    def test_no_margin_buy(self):
        self.client.power_qty=0
        with self.assertRaises(ValueError):self.r.submit('278530',1,'BUY')
    def test_sell_exceeds_holdings(self):
        with self.assertRaises(ValueError):self.r.submit('278530',6,'SELL')
    def test_manual_and_panic(self):
        for field in ['is_auto_mode','is_emergency_stop']:
            old=self.state.state[field];self.state.state[field]=field=='is_emergency_stop'
            with self.assertRaises(RuntimeError):self.r.submit('278530',1,'BUY')
            self.state.state[field]=old
    def test_calendar_closed_or_degraded(self):
        self.r.clock.degraded=True
        with self.assertRaises(RuntimeError):self.r.submit('278530',1,'BUY')
        self.r.clock.degraded=False;self.r.clock.is_open=lambda m:False
        with self.assertRaises(RuntimeError):self.r.submit('278530',1,'BUY')
    def test_foreign_open_order(self):
        self.client.get_unfilled_orders=lambda **k:[{'odno':'OTHER','rmn_qty':'1'}]
        with self.assertRaises(RuntimeError):self.r.submit('278530',1,'BUY')
    def test_unknown_open_orders(self):
        self.client.get_unfilled_orders=lambda **k:None
        with self.assertRaises(RuntimeError):self.r.submit('278530',1,'BUY')
    def test_unmanaged_order(self):
        with self.assertRaises(ValueError):self.r.submit('005930',1,'BUY')
    def test_legacy_post_blocked_even_live(self):
        with self.assertRaises(ReadOnlyTradingBlocked):guard_request('POST','https://example.test/order')
        guard_request('GET','https://example.test/quote')
    def test_missing_permission(self):
        with patch.dict(os.environ,{},clear=True):
            with self.assertRaises(ReadOnlyTradingBlocked):self.r.submit('278530',1,'BUY')
    def test_execute_plan_sell_first_and_failure_stops_buy(self):
        self.r.submit=Mock(side_effect=[RuntimeError('Sell pending')])
        with self.assertRaises(RuntimeError):self.r.execute_plan([{'ticker':'278530','side':'BUY','quantity':1},{'ticker':'278530','side':'SELL','quantity':1}])
        self.assertEqual(self.r.submit.call_count,1);self.assertEqual(self.r.submit.call_args.args[-1],'SELL')
    def test_panic_during_preflight_blocks_submission(self):
        original=self.r.engine.reconcile
        def reconcile(*args):
            result=original(*args);self.owner.is_emergency_stop=True;return result
        self.r.engine.reconcile=reconcile
        with self.assertRaises(RuntimeError):self.r.submit('278530',1,'BUY')
        self.assertEqual(self.client.orders,[])
    def test_panic_after_rate_limit_wait_blocks_http(self):
        from trader.kis_client import KISClient
        with patch.dict(os.environ,{'KIS_TRADING_ENV':'real'}):
            client=KISClient(data_dir=Path(self.tmp.name)/'api',market_env='real')
        self.r._approved_capital=self.r.capital();client.request_guard=self.r.guard_send
        client.governor.before_request=lambda task:setattr(self.owner,'is_emergency_stop',True)
        with patch('trader.kis_client.requests.request') as request:
            self.assertIsNone(client._safe_request('POST','https://example.test/trading/order-cash'))
            request.assert_not_called()

class PlanTests(unittest.TestCase):
    def test_invalid_weights(self):
        for w in [{},{'200TR':105},{'200TR':float('nan')},{'200TR':float('inf')},{'200TR':-1},{'UNKNOWN':100}]:
            with self.assertRaises(ValueError):validate_weights(w,{'200TR':100})
    def test_no_seed_expansion_or_unmanaged_liquidation(self):
        state=State();state.state['seed_amount']=50000;broker=Mock()
        broker.get_balance.return_value={'cash':100000,'assets':{'278530':{'quantity':5,'price':10000},'005930':{'quantity':50,'price':10000}}};broker.get_price.return_value=10000
        self.assertEqual(calculate_plan(broker,state,{'200TR':100})[0],[]);self.assertEqual(state.state['seed_amount'],50000)
    def test_protected_capital_plan(self):
        state=State();state.state['protected_amount']=100000;broker=Mock()
        broker.get_balance.return_value={'cash':100000,'assets':{'278530':{'quantity':5,'price':10000}}};broker.get_price.return_value=10000
        self.assertEqual(calculate_plan(broker,state,{'200TR':100})[0],[])
    def test_invalid_price_blocks_plan(self):
        broker=Mock();broker.get_balance.return_value={'cash':100000,'assets':{}};broker.get_price.return_value=0
        with self.assertRaises(ValueError):calculate_plan(broker,State(),{'200TR':100})

class WorkflowTests(unittest.IsolatedAsyncioTestCase):
    async def test_sell_fill_before_buy(self):
        from rebalancer import Rebalancer
        broker=Mock();broker.execution_runtime.execute_plan.side_effect=RuntimeError('Sell pending')
        orders=[{'ticker':'278530','side':'BUY','quantity':1},{'ticker':'241180','side':'SELL','quantity':1}]
        with self.assertRaises(RuntimeError):await Rebalancer(broker,State()).execute_rebalancing(orders)
        broker.execution_runtime.execute_plan.assert_called_once_with(orders)
        broker.place_order.assert_not_called()
    async def test_boot_no_cancellation(self):
        from rebalancer import Rebalancer
        broker=Mock();await Rebalancer(broker,State()).boot_sequence_audit()
        broker.execution_runtime.recover.assert_called_once();broker.cancel_order.assert_not_called()
    def fixtures(self,weights):
        state=State();broker=Mock();broker.execution_runtime.day.return_value='2026-10-13';broker.execution_runtime.lock=threading.RLock()
        council=Mock();council.generate_rebalance_decision=AsyncMock(return_value={'action':'REBALANCE','weights':weights,'minutes':'test'})
        provider=Mock();provider.get_latest_data=AsyncMock(return_value={n:{'price':100} for n in ['NIKKEI225','CSI300','K200TR','NASDAQ100','NIFTY50','DIVIDEND_DOW','GOLD','US_10Y','DXY','VIX']});bot=Mock();bot.send_notification=AsyncMock()
        r=Mock();r.calculate_orders.return_value=([{'ticker':'278530','side':'BUY','quantity':1}],[],[],[]);r.execute_rebalancing=AsyncMock(return_value=[{'status':'FILLED'}])
        return state,broker,provider,council,bot,r
    async def test_daily_once(self):
        from main import run_daily_rebalance
        args=self.fixtures({'200TR':100});await run_daily_rebalance(*args);await run_daily_rebalance(*args)
        self.assertEqual(args[3].generate_rebalance_decision.await_count,1);self.assertEqual(args[0].state['daily_rebalance_status'],'FILLED')
    async def test_invalid_ai_no_orders(self):
        from main import run_daily_rebalance
        args=self.fixtures({'200TR':105});await run_daily_rebalance(*args)
        args[-1].execute_rebalancing.assert_not_awaited();self.assertEqual(args[0].state['daily_rebalance_status'],'REVIEW_REQUIRED')
    async def test_missing_market_data_does_not_call_ai_or_trade(self):
        from main import run_daily_rebalance
        args=self.fixtures({'200TR':100});args[2].get_latest_data.return_value={}
        await run_daily_rebalance(*args)
        args[3].generate_rebalance_decision.assert_not_awaited();args[-1].execute_rebalancing.assert_not_awaited()
    async def test_async_market_fetch_complete(self):
        from data_provider import MarketDataProvider,validate_market_data
        import pandas as pd
        ticker=Mock();ticker.history.return_value=pd.DataFrame({'Close':[100.0,100.0]})
        with patch('data_provider.yf.Ticker',return_value=ticker):
            data=await MarketDataProvider().get_latest_data()
        validate_market_data(data);self.assertEqual(ticker.history.call_count,10)
    async def test_scheduler_1500(self):
        from main import build_scheduler
        scheduler=build_scheduler(*[Mock() for _ in range(7)])
        job=next(j for j in scheduler.get_jobs() if j.id=='daily_rebalance_task')
        when=job.trigger.get_next_fire_time(None,datetime(2026,10,13,0,0,tzinfo=ZoneInfo('Asia/Seoul')))
        self.assertEqual((when.hour,when.minute,when.second),(15,0,20));self.assertEqual(len(scheduler.get_jobs()),6)
    async def test_context_is_per_async_task_and_preserved_in_thread(self):
        directory=tempfile.TemporaryDirectory();self.addCleanup(directory.cleanup)
        client=Client()
        r=RebalanceRuntime(SimpleNamespace(),State(),client,Adapter(client),ExecutionStore(str(Path(directory.name)/'orders.db')),Clock())
        async def task(value):
            r.context=value
            await __import__('asyncio').sleep(0)
            return await __import__('asyncio').to_thread(lambda:r.context)
        results=await __import__('asyncio').gather(task('daily'),task('direct'))
        self.assertEqual(results,['daily','direct'])

if __name__=='__main__':
    from verification_offline_guard import block_external_network
    with block_external_network():unittest.main()
