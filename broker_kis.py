from migration_safety import guard_request, require_order_permission
import requests
import json
import logging
import time
import asyncio
import pytz
import datetime

class KISAPIError(Exception):
    """KIS API 통신 에러 및 서버 점검 시 발생하는 커스텀 예외"""
    pass

class KISBroker:
    def __init__(self, api_key, api_secret, account_no, is_paper=True):
        self.api_key = api_key
        self.api_secret = api_secret
        self.account_no = account_no
        self.is_paper = is_paper
        self.base_url = "https://openapivts.koreainvestment.com:29443" if is_paper else "https://openapi.koreainvestment.com:9443"
        self.token = None
        self.token_exp = 0
        self.is_emergency_stop = False # 킬스위치 감지용
        self.state_manager = None # Rate Limiter 연동용
        self.bot = None # 긴급 텔레그램 연동용

    def _safe_request(self,method,url,**kwargs):
        guard_request(method,url)
        import requests,json
        result=self.execution_runtime.client._safe_request(method,url,**kwargs)
        if not result or str(result.get('rt_cd','0'))!='0':
            raise KISAPIError('KIS query failed; account state unknown')
        response=requests.Response();response.status_code=200
        response._content=json.dumps(result).encode('utf-8')
        response.headers['tr_cont']=result.get('_tr_cont','')
        return response


    def auth(self):
        if not hasattr(self,'execution_runtime'):
            raise KISAPIError('Execution runtime must be configured before authentication')
        self.token=self.execution_runtime.client._get_token(self.execution_runtime.client.env)
        self.token_exp=time.time()+600


    def _get_headers(self,tr_id):
        return self.execution_runtime.client._headers(tr_id,env_type=self.execution_runtime.client.env)


    def get_balance(self):
        return self.execution_runtime.balance()


    def place_order(self,ticker,quantity,side='BUY',order_type='01',price=0):
        require_order_permission()
        return self.execution_runtime.submit(ticker,quantity,side,order_type,price)


    def get_price(self,ticker):
        return self.execution_runtime.quote(ticker)


    def cancel_order(self,odno,org_no):
        raise KISAPIError('Automatic cancellation disabled; reconcile owned orders first')


    def get_unexecuted_orders(self):
        return self.execution_runtime.open_orders()


    def get_today_orders_stats(self):
        rows=self.execution_runtime.client.get_conclusions(force_refresh=True)
        unique={str(r.get('odno','')):r for r in rows if r.get('odno')}
        return len(unique),sum(float(r.get('tot_ccld_amt',0) or 0) for r in unique.values())

