"""Managed Yangbong runtime; activation is explicit, restart preserves manual/panic state."""
import asyncio
import fcntl
import logging
from logging.handlers import RotatingFileHandler
import os
from pathlib import Path

ROOT=Path(__file__).resolve().parent
os.chdir(ROOT)
os.umask(0o077)
(ROOT/'logs').mkdir(exist_ok=True)
logging.basicConfig(level=logging.INFO,format='%(asctime)s %(levelname)s %(message)s',
    handlers=[logging.StreamHandler(),RotatingFileHandler(ROOT/'logs/yangbong.log',maxBytes=2000000,backupCount=3,encoding='utf-8')])
logging.info('Yangbong runtime start pid=%s',os.getpid())
for name in ['httpx','httpcore','telegram','google']:logging.getLogger(name).setLevel(logging.ERROR)

async def run():
    import config
    from broker_kis import KISBroker
    from state_manager import StateManager
    from rebalance_runtime import make_runtime,validate_weights
    from migration_safety import orders_enabled
    state=StateManager()
    validate_weights(state.portfolio_config['assets'],state.portfolio_config['assets'])
    if not (float(state.state.get('seed_amount',0))>0 and float(state.state.get('protected_amount',-1))>=0):
        raise RuntimeError('Explicit capital settings required')
    broker=KISBroker(config.KIS_API_KEY,config.KIS_API_SECRET,f'{config.KIS_CANO}{config.KIS_ACNT_PRDT_CD}',config.KIS_IS_PAPER)
    broker.state_manager=state
    runtime=make_runtime(broker,state);broker.execution_runtime=runtime
    balance=runtime.balance();runtime.open_orders();runtime.recover()
    if runtime.clock.degraded:raise RuntimeError('Verified exchange calendar required')
    # Never reset a user's panic/manual state on ordinary service restart.
    logging.info('Runtime account verified: positions=%d orders_enabled=%s auto_mode=%s panic=%s',
        len(balance['assets']),orders_enabled(),state.state.get('is_auto_mode'),state.state.get('is_emergency_stop'))
    from main import main
    await main()

if __name__=='__main__':
    with (ROOT/'migration.lock').open('a+') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        try:asyncio.run(run())
        except Exception as exc:
            logging.error('Yangbong startup stopped: %s',type(exc).__name__)
            raise SystemExit(2)
