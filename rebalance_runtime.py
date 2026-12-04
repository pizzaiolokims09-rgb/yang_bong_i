"""Persistent, confirmed execution boundary for the existing Yangbong strategy."""
from __future__ import annotations
import math
from contextvars import ContextVar
import os
from pathlib import Path
import threading
import time
from datetime import datetime
from zoneinfo import ZoneInfo

from migration_safety import require_order_permission, orders_enabled
from trader.broker import KISDomesticBroker
from trader.execution import ExecutionEngine, ExecutionStore
from trader.kis_client import KISClient
from trader.market_calendar import ExchangeClock
from trader.safety import OrderStatus, SafetyConfig, TradingMode

SEOUL=ZoneInfo('Asia/Seoul')

def number(value):
    result=float(value)
    if not math.isfinite(result):raise ValueError('Nonfinite account/price value')
    return result

def validate_weights(weights,managed):
    from config import ASSET_TICKERS
    if not isinstance(weights,dict) or not weights or not managed:raise ValueError('Empty weights')
    if set(weights)-set(managed):raise ValueError('AI introduced an unmanaged asset')
    clean={name:number(weights.get(name,0)) for name in managed}
    if any(v<0 or v>100 for v in clean.values()) or abs(sum(clean.values())-100)>0.001:
        raise ValueError('Weights must be finite, nonnegative and sum to 100')
    tickers=[ASSET_TICKERS.get(n) for n in clean]
    if None in tickers or len(tickers)!=len(set(tickers)):raise ValueError('Unmapped or duplicate ticker')
    return clean

def calculate_plan(broker,state,weights):
    from config import ASSET_TICKERS
    weights=validate_weights(weights,state.portfolio_config['assets'])
    balance=broker.get_balance()
    if not balance or not isinstance(balance.get('assets'),dict):raise ValueError('Invalid balance')
    seed=number(state.state.get('seed_amount',0))
    protected=number(state.state.get('protected_amount',0))
    exposure=number(state.state.get('max_exposure_pct',100))
    if seed<=0 or protected<0 or not 0<=exposure<=100:raise ValueError('Explicit valid capital allocation required')
    managed={ASSET_TICKERS[n] for n in weights}
    equity=sum(number(a['quantity'])*number(a['price']) for ticker,a in balance['assets'].items() if ticker in managed)+number(balance['cash'])
    investable=min(seed,max(equity-protected,0))*exposure/100
    orders,dust=[],[]
    # Obtain a complete price snapshot before producing any executable plan.
    prices={ticker:number(broker.get_price(ticker)) for ticker in managed}
    if any(p<=0 for p in prices.values()):raise ValueError('Incomplete price snapshot')
    for name,weight in weights.items():
        ticker=ASSET_TICKERS[name];price=prices[ticker]
        current=int(number(balance['assets'].get(ticker,{}).get('quantity',0)))
        target=int(investable*weight/100/price)
        delta=target-current
        if delta>0 and state.is_ticker_in_crisis(ticker) and not state.is_bottom_fishing_active():continue
        if delta:
            orders.append({'name':name,'ticker':ticker,'quantity':abs(delta),'side':'BUY' if delta>0 else 'SELL','type':'REGULAR'})
        elif weight>0 and target==0:
            dust.append({'name':name,'ticker':ticker,'price':price,'weight':weight,'diff_value':investable*weight/100,'is_held':current>0})
    # Holdings outside the managed universe are never liquidated implicitly.
    return orders,[],dust,[]

class RebalanceRuntime:
    def __init__(self,owner,state,client,adapter,store,clock=None,timeout=30,interval=3):
        self.owner=owner;self.state=state;self.client=client;self.adapter=adapter
        mode=TradingMode.LIVE if client.env=='real' else TradingMode.PAPER
        self.engine=ExecutionEngine(adapter,SafetyConfig(mode=mode,allow_new_entries=True,require_reconciliation=True),store)
        self.clock=clock or ExchangeClock();self.timeout=timeout;self.interval=interval
        self.lock=threading.RLock();self._context=ContextVar('yangbong_execution_context',default='direct')
        self._approved_capital=None
        self.client.request_guard=self.guard_send

    def capital(self):
        return tuple(number(self.state.state.get(k,0)) for k in ['seed_amount','protected_amount','max_exposure_pct'])

    def guard_send(self,method,url):
        if method!='POST' or '/trading/' not in url:return
        require_order_permission()
        if (self._approved_capital is None or self.capital()!=self._approved_capital
                or self.state.state.get('is_emergency_stop',True) or self.owner.is_emergency_stop
                or not self.state.state.get('is_auto_mode',False) or not self.is_open()):
            raise RuntimeError('Final trading permission changed; network submission blocked')

    @property
    def context(self):return self._context.get()
    @context.setter
    def context(self,value):self._context.set(value)

    def execute_plan(self,orders):
        results=[]
        with self.lock:
            plan_capital=self.capital()
            for order in sorted(orders,key=lambda o:0 if o['side']=='SELL' else 1):
                if self.capital()!=plan_capital:raise RuntimeError('Capital settings changed during plan execution')
                result=self.submit(order['ticker'],order['quantity'],order['side'])
                if result.get('rt_cd')!='0' or result.get('status')!='FILLED':
                    raise RuntimeError('Unconfirmed rebalance order; further submission stopped')
                results.append(result)
        return results

    def day(self):return datetime.now(SEOUL).date().isoformat()
    def is_open(self):return not self.clock.degraded and self.clock.is_open('KR')

    def quote(self,ticker):
        data=self.client.get_quote(ticker)
        price=int(number(data['current']))
        if price<=0:raise ValueError('Invalid current price')
        return price

    def balance(self):
        raw=self.client.get_balance(force_refresh=True)
        summary=raw['output2'][0];assets={}
        for row in raw['output1']:
            qty=int(number(row.get('hldg_qty',0)))
            if qty<0:raise ValueError('Negative holding')
            if qty:
                price=number(row['prpr'])
                if price<=0:raise ValueError('Invalid holding price')
                assets[str(row['pdno'])]={'name':str(row.get('prdt_name','')),'quantity':qty,'price':price,
                    'profit_rate':number(row.get('evlu_pfls_rt',0) or 0),'pnl_amount':number(row.get('evlu_pfls_amt',0) or 0)}
        equity=number(summary.get('nass_amt') or summary['tot_evlu_amt'])
        cash=number(summary['dnca_tot_amt'])
        if cash<0 or equity<0:raise ValueError('Invalid account amounts')
        return {'total_value':equity,'cash':cash,'assets':assets,
            'total_pnl':number(summary.get('evlu_pfls_smtl_amt',summary.get('tot_evlu_pfls_amt',0)) or 0),
            'total_pft_rt':number(summary.get('evlu_erng_rt',summary.get('tot_pft_rt',0)) or 0)}

    def open_orders(self):
        rows=self.client.get_unfilled_orders(force_refresh=True)
        if rows is None:raise RuntimeError('Open orders unknown')
        return [r for r in rows if number(r.get('rmn_qty',r.get('ord_qty',0)) or 0)>0]

    def recover(self):
        with self.lock:
            active=self.engine.store.active_orders()
            if active:
                self.engine.poll_fills(force_refresh=True)
                for row in self.engine.store.active_orders():
                    if row.get('broker_order_id'):
                        observed=self.adapter.get_order(row['broker_order_id'])
                        if observed and observed.status==OrderStatus.CANCELLED:
                            self.engine.store.update_order(row['client_order_id'],OrderStatus.CANCELLED,row['broker_order_id'],observed.raw)
            return self.engine.store.active_orders()

    def buying_power(self,ticker):
        tr='TTTC8908R' if self.client.env=='real' else 'VTTC8908R'
        raw=self.client._safe_request('GET',self.client.trade_base_url+'/uapi/domestic-stock/v1/trading/inquire-psbl-order',
            headers=self.client._headers(tr,env_type=self.client.env),
            params={'CANO':self.client.trade_account_no,'ACNT_PRDT_CD':self.client.account_pd,'PDNO':ticker,
                'ORD_UNPR':'0','ORD_DVSN':'01','CMA_EVLU_AMT_ICLD_YN':'N','OVRS_ICLD_YN':'N'},
            _request_class='critical',_bypass_cache=True)
        if not raw or str(raw.get('rt_cd',''))!='0' or not isinstance(raw.get('output'),dict):
            raise RuntimeError('Buying power unknown')
        out=raw['output']
        return number(out['ord_psbl_cash']),int(number(out['nrcvb_buy_qty']))

    def submit(self,ticker,quantity,side,order_type='01',price=0):
        require_order_permission()
        if (self.state.state.get('is_emergency_stop',True) or self.owner.is_emergency_stop
                or not self.state.state.get('is_auto_mode',False)):raise RuntimeError('Trading paused')
        if not self.is_open():raise RuntimeError('Verified exchange session required')
        from config import ASSET_TICKERS
        allowed={ASSET_TICKERS[n] for n in self.state.portfolio_config['assets']}
        if ticker not in allowed or side not in {'BUY','SELL'} or type(quantity) is not int or quantity<=0:
            raise ValueError('Invalid or unmanaged order')
        if order_type!='01' or price!=0:raise ValueError('Only bounded market orders supported')
        signal=f'{self.day()}:{self.context}:{ticker}:{side}:{quantity}'
        key=self.engine.idempotency_key('yangbong-confirmed-v1',signal,ticker,side)
        with self.lock:
            with self.engine.store._connect() as conn:
                prior=conn.execute('SELECT * FROM orders WHERE idempotency_key=?',(key,)).fetchone()
            if prior and prior['status']==OrderStatus.FILLED.value:
                if self.engine.store.filled_quantity(prior['broker_order_id'])<quantity:raise RuntimeError('Stored fill evidence incomplete')
                return {'rt_cd':'0','status':'FILLED','output':{'ODNO':prior['broker_order_id']},'filled_quantity':quantity,'idempotent_replay':True}
            if prior and prior['status'] in {OrderStatus.REJECTED.value,OrderStatus.CANCELLED.value}:
                raise RuntimeError('Previous intent terminated; review before a new plan')
            self.recover()
            active=self.engine.store.active_orders()
            if any(r['idempotency_key']!=key for r in active):raise RuntimeError('Unresolved prior order blocks new trading')
            own=next((r for r in active if r['idempotency_key']==key),None)
            if own and not own.get('broker_order_id'):raise RuntimeError('Unknown submission; manual reconciliation required')
            open_rows=self.open_orders()
            if any(str(r.get('odno',''))!=(own or {}).get('broker_order_id','') for r in open_rows):
                raise RuntimeError('Other open orders block new trading')
            balance=self.balance();held=int(balance['assets'].get(ticker,{}).get('quantity',0))
            quote=self.quote(ticker)
            if side=='SELL' and quantity>held:raise ValueError('Sell exceeds holdings')
            if side=='BUY':
                protected=number(self.state.state.get('protected_amount',0))
                seed=number(self.state.state.get('seed_amount',0))
                exposure=number(self.state.state.get('max_exposure_pct',100))
                if protected<0 or seed<=0 or not 0<=exposure<=100:raise ValueError('Invalid allocated capital')
                cash,qty=self.buying_power(ticker)
                cost=quote*quantity*1.01
                actual_available=max(min(balance['cash'],cash)-protected,0)
                invested=sum(a['quantity']*a['price'] for t,a in balance['assets'].items() if t in allowed)
                if quantity>qty or cost>actual_available or invested+cost>seed*exposure/100:
                    raise ValueError('Buy exceeds available cash or allocated capital')
            positions=self.adapter.list_positions(force_refresh=True)
            book={p.ticker:{'quantity':p.quantity,'entry_price':p.average_price} for p in positions}
            if not self.engine.reconcile(book,'yangbong-before-order')['matched']:raise RuntimeError('Position changed during preflight')
            ok,reason=self.state.check_and_update_rate_limit(quote*quantity)
            if not ok:raise RuntimeError('Daily order budget exceeded')
            self._approved_capital=(seed,protected,exposure) if side=='BUY' else self.capital()
            try:
                self.guard_send('POST',self.client.trade_base_url+'/trading/order-cash')
                order=self.engine.submit(strategy_version='yangbong-confirmed-v1',signal_id=signal,ticker=ticker,
                    side=side,quantity=quantity,reason='Authorized Yangbong rebalance')
            finally:
                self._approved_capital=None
            if order.status in {OrderStatus.UNKNOWN,OrderStatus.REJECTED} or not order.order_id:
                raise RuntimeError('Order outcome unknown or rejected; no automatic resend')
            deadline=time.monotonic()+self.timeout
            while True:
                self.engine.poll_fills(force_refresh=True)
                observed=self.adapter.get_order(order.order_id)
                if (observed and observed.status==OrderStatus.FILLED
                        and self.engine.store.filled_quantity(order.order_id)>=quantity):
                    return {'rt_cd':'0','status':'FILLED','output':{'ODNO':order.order_id},'filled_quantity':quantity}
                if observed and observed.status==OrderStatus.CANCELLED:
                    raise RuntimeError('Order cancelled; reconcile before a replacement')
                if time.monotonic()>=deadline:raise RuntimeError('Fill pending; no replacement order submitted')
                time.sleep(self.interval)

def make_runtime(owner,state):
    mode='demo' if owner.is_paper else 'real'
    settings={'KIS_TRADING_ENV':mode,'KIS_MARKET_ENV':mode,'KIS_ACCOUNT_PRODUCT_CODE':owner.account_no[8:],
        'TRADING_MODE':('paper' if mode=='demo' else 'live') if orders_enabled() else 'shadow',
        'ENABLE_LIVE_TRADING':'true' if mode=='real' and orders_enabled() else 'false',
        'ENABLE_KIS_US_ORDERS':'false','ALLOW_NEW_ENTRIES':'true' if orders_enabled() else 'false',
        'KIS_READ_RPS':'1','KIS_READ_BURST':'1','KIS_CRITICAL_RPS':'1'}
    if mode=='real':settings.update(KIS_APP_KEY=owner.api_key,KIS_APP_SECRET=owner.api_secret,KIS_ACCOUNT_NO=owner.account_no[:8])
    else:settings.update(KIS_PAPER_APP_KEY=owner.api_key,KIS_PAPER_APP_SECRET=owner.api_secret,KIS_PAPER_ACCOUNT_NO=owner.account_no[:8])
    if len(owner.account_no)!=10 or not owner.account_no.isdigit():raise ValueError('Invalid account format')
    os.environ.update(settings)
    directory=Path(__file__).resolve().parent/'data/confirmed_execution'
    client=KISClient(data_dir=directory,market_env=mode)
    runtime=RebalanceRuntime(owner,state,client,KISDomesticBroker(client),ExecutionStore(str(directory/'orders.db')))
    return runtime
