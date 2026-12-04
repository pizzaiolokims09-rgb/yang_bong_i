from migration_safety import orders_enabled
import logging
import pytz
from config import ASSET_TICKERS

class Rebalancer:
    def __init__(self, broker, state_manager):
        self.broker = broker
        self.state_manager = state_manager

    async def boot_sequence_audit(self):
        import asyncio
        await asyncio.to_thread(self.broker.execution_runtime.recover)
        logging.info('Startup account/order reconciliation complete; no automatic cancellation')


    def calculate_orders(self,target_weights):
        from rebalance_runtime import calculate_plan
        return calculate_plan(self.broker,self.state_manager,target_weights)


    def calculate_minimum_required_seed(self, target_weights):
        """
        주어진 비중대로 모든 종목을 '최소 1주' 이상 동일 선상에 두기 위해 
        가장 비싼 주가/가장 적은 비중을 기준으로 이론적인 최소 포트폴리오(계좌) 규모를 구합니다.
        """
        required_minimum_eval = 0
        for asset_name, weight in target_weights.items():
            if weight <= 0: continue
            ticker = ASSET_TICKERS.get(asset_name)
            if not ticker: continue
            
            price = self.broker.get_price(ticker)
            if price == 0: continue
            
            # x * (weight/100) = price 
            asset_required_total = price / (weight / 100)
            
            if asset_required_total > required_minimum_eval:
                required_minimum_eval = asset_required_total
                
        return required_minimum_eval

    def calculate_emergency_orders(self, target_weights):
        """
        [긴급 매매 로직]
        실제 시장 폭락/급등 판명 시 호출됩니다.
        """
        logging.warning("🚨 [긴급 매매 모드] 자산 대피/재편성에 돌입합니다.")
        balance = self.broker.get_balance()
        total_eval = balance["total_value"]
        
        emergency_orders = []
        for asset_name, weight in target_weights.items():
            ticker = ASSET_TICKERS.get(asset_name)
            if not ticker: continue
            
            # [모듈 9] 위기 종목은 매수 금지
            if self.state_manager.is_ticker_in_crisis(ticker):
                logging.warning(f"🚫 [긴급-브레이크] {asset_name}({ticker}) 매수 시도 차단.")
                continue

            target_value = total_eval * (weight / 100)
            current_asset_info = balance["assets"].get(ticker, {"quantity": 0, "price": 0})
            current_value = current_asset_info.get("quantity", 0) * current_asset_info.get("price", 0)
            
            diff_value = target_value - current_value
            price = self.broker.get_price(ticker)
            if price == 0: continue
            
            quantity = int(diff_value / price)
            if quantity != 0:
                side = "BUY" if quantity > 0 else "SELL"
                # 위기 상태에서 실수로 매수가 생성되는 것 최종 방지
                if side == "BUY" and self.state_manager.is_ticker_in_crisis(ticker): continue
                
                emergency_orders.append({
                    "ticker": ticker,
                    "name": asset_name,
                    "quantity": abs(quantity),
                    "side": side,
                    "type": "EMERGENCY"
                })
        
        return emergency_orders

    async def execute_emergency_brake(self, ticker, asset_name):
        """
        [모듈 9] 변동성 브레이크: 보유 수량의 50% 즉시 시장가 매도
        """
        balance = self.broker.get_balance()
        asset_info = balance["assets"].get(ticker)
        
        if not asset_info or asset_info["quantity"] <= 0:
            logging.info(f"[브레이크] {asset_name}({ticker}) 보유 수량이 없어 매도를 생략합니다.")
            return

        sell_qty = max(1, asset_info["quantity"] // 2)
        logging.critical(f"🚨 [변동성 브레이크 집행] {asset_name}({ticker}) 보유량의 50%인 {sell_qty}주를 즉시 매도합니다.")
        
        res = self.broker.place_order(ticker, sell_qty, "SELL")
        
        msg = f"🚨 **[변동성 브레이크 발동]**\n\n{asset_name}({ticker}) 종목의 비정상적인 폭락(-7% 이상)이 확인되었습니다. 떨어지는 칼날을 피하기 위해 추가 매수를 전면 차단하고, 보유 물량의 절반({sell_qty}주)을 즉시 현금화하여 대피했습니다."
        if hasattr(self.broker, "bot") and self.broker.bot:
            await self.broker.bot.send_notification(msg)
            
        return res

    async def execute_rebalancing(self,orders,tlh_assets=None):
        import asyncio
        # Execute target allocation only; do not add sell-and-rebuy tax trades.
        if tlh_assets:logging.info('Additional TLH turnover suspended; executing target allocation only')
        return await asyncio.to_thread(self.broker.execution_runtime.execute_plan,orders)


    async def execute_tlh_sequence(self,*args,**kwargs):
        raise RuntimeError('Legacy TLH order sequence disabled pending independent validation')


