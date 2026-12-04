import os
from urllib.parse import urlsplit

class ReadOnlyTradingBlocked(RuntimeError):
    pass

def orders_enabled():
    return (os.environ.get('YANGBONG_READ_ONLY', '1') == '0'
            and os.environ.get('YANGBONG_ALLOW_ORDERS', '0') == '1')

def require_order_permission():
    if not orders_enabled():
        raise ReadOnlyTradingBlocked('Migration read-only mode: order and cancellation blocked')

def guard_request(method, url):
    method = method.upper()
    if method == 'GET':
        return
    if method == 'POST' and urlsplit(url).path == '/oauth2/tokenP':
        return
    # Mutations must pass through the persistent execution adapter, never legacy POST retries.
    raise ReadOnlyTradingBlocked('Legacy mutation path disabled; use confirmed execution adapter')
