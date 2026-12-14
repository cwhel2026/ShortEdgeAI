"""Bitunix futures private write transport. No production wiring or activation."""
import secrets
import time
from decimal import Decimal

import httpx

from live_exchange_sign import auth_headers, body_string, sign

BASE = "https://fapi.bitunix.com"
PATH_PLACE = "/api/v1/futures/trade/place_order"
PATH_CANCEL = "/api/v1/futures/trade/cancel_orders"
PATH_FLASH_CLOSE = "/api/v1/futures/trade/flash_close_position"
PATH_ORDER_DETAIL = "/api/v1/futures/trade/get_order_detail"
PATH_TPSL_PLACE = "/api/v1/futures/tpsl/place_order"
PATH_TPSL_POSITION = "/api/v1/futures/tpsl/position/place_order"
PATH_TPSL_PENDING = "/api/v1/futures/tpsl/get_pending_orders"

# Doc rate limits: place/tpsl 20/s, cancel/detail/tpsl-pending 10/s per uid
RATE_INTERVALS = {"write": 0.05, "read": 0.1, "close": 0.2}

RETRYABLE_HTTP = {429, 502, 503, 504}
MAX_ATTEMPTS = 4
RETRY_BACKOFF = (0.25, 0.5, 1.0)


class BitunixPrivateWrite:
    """Authenticated private HTTP client for Bitunix futures order mutations."""

    def __init__(self, key, secret, *, transport=None, timeout=10.0, clock=None):
        if not key or not secret:
            raise ValueError("API credentials required")
        self.key = key
        self.secret = secret
        self.transport = transport
        self.timeout = timeout
        self.clock = clock or time.time
        self._next_slot = {k: 0.0 for k in RATE_INTERVALS}

    def _throttle(self, bucket):
        now = self.clock()
        wait = self._next_slot[bucket] - now
        if wait > 0:
            time.sleep(wait)
            now = self.clock()
        self._next_slot[bucket] = now + RATE_INTERVALS[bucket]

    def _nonce_ts(self):
        return secrets.token_hex(8), str(int(self.clock() * 1000))

    def _exchange_result(self, *, outcome, observed_ts, http_status=None, exchange_code=None, msg=None,
                         data=None, notes=()):
        return {
            "outcome": outcome,
            "observed_ts": observed_ts,
            "http_status": http_status,
            "exchange_code": exchange_code,
            "msg": msg,
            "data": data,
            "notes": list(notes),
        }

    def _request(self, method, path, *, params=None, body=None, bucket="read"):
        params = dict(params or {})
        observed = self.clock()
        last_error = None
        for attempt in range(MAX_ATTEMPTS):
            self._throttle(bucket)
            nonce, ts = self._nonce_ts()
            headers = auth_headers(self.key, self.secret, query_params=params if method == "GET" else None,
                                   body=body if method == "POST" else None, nonce=nonce, timestamp=ts)
            content = body_string(body) if method == "POST" and body is not None else None
            try:
                with httpx.Client(timeout=self.timeout, follow_redirects=False, trust_env=False,
                                  transport=self.transport) as client:
                    if method == "GET":
                        response = client.get(BASE + path, params=params, headers=headers)
                    else:
                        response = client.post(BASE + path, content=content, headers=headers)
            except (httpx.TimeoutException, httpx.ConnectError, httpx.ReadError) as exc:
                last_error = exc
                if method == "GET" and attempt + 1 < MAX_ATTEMPTS:
                    time.sleep(RETRY_BACKOFF[min(attempt, len(RETRY_BACKOFF) - 1)])
                    continue
                return self._exchange_result(
                    outcome="ambiguous",
                    observed_ts=observed,
                    notes=("transport_error", type(exc).__name__),
                )
            if response.status_code in RETRYABLE_HTTP:
                # A write can have reached the exchange even if the response
                # timed out or a gateway returned an error. Reconcile the
                # journal/client ID instead of sending the mutation again.
                if method == "POST":
                    return self._exchange_result(outcome="ambiguous",observed_ts=observed,
                        http_status=response.status_code,notes=("write_outcome_unknown_no_retry",))
                if attempt + 1 < MAX_ATTEMPTS:
                    time.sleep(RETRY_BACKOFF[min(attempt, len(RETRY_BACKOFF) - 1)])
                    continue
            try:
                payload = response.json()
            except ValueError:
                return self._exchange_result(
                    outcome="ambiguous",
                    observed_ts=observed,
                    http_status=response.status_code,
                    notes=("non_json_response",),
                )
            code = str(payload.get("code", ""))
            if response.status_code >= 400:
                return self._exchange_result(
                    outcome="rejected",
                    observed_ts=observed,
                    http_status=response.status_code,
                    exchange_code=code or None,
                    msg=payload.get("msg"),
                    data=payload.get("data"),
                )
            if code != "0":
                return self._exchange_result(
                    outcome="rejected",
                    observed_ts=observed,
                    http_status=response.status_code,
                    exchange_code=code,
                    msg=payload.get("msg"),
                    data=payload.get("data"),
                )
            return self._exchange_result(
                outcome="confirmed",
                observed_ts=observed,
                http_status=response.status_code,
                exchange_code=code,
                msg=payload.get("msg"),
                data=payload.get("data"),
            )
        return self._exchange_result(outcome="ambiguous", observed_ts=observed, notes=("exhausted_retries", str(last_error)))

    def place_order(self, order):
        """Place a futures order. See Bitunix place_order docs for field names."""
        _validate_place_order(order)
        return self._request("POST", PATH_PLACE, body=dict(order), bucket="write")

    def cancel_orders(self, symbol, order_list):
        if not symbol or not order_list:
            raise ValueError("symbol and order_list required")
        body = {"symbol": symbol, "orderList": [dict(item) for item in order_list]}
        result = self._request("POST", PATH_CANCEL, body=body, bucket="read")
        return _annotate_cancel_result(result)

    def cancel_order(self, symbol, *, order_id=None, client_id=None):
        if not order_id and not client_id:
            raise ValueError("order_id or client_id required")
        item = {}
        if order_id:
            item["orderId"] = str(order_id)
        if client_id:
            item["clientId"] = str(client_id)
        return self.cancel_orders(symbol, [item])

    def flash_close_position(self, position_id):
        """Close an explicitly identified position; never automatically retry."""
        if not isinstance(position_id,str) or not position_id.strip():
            raise ValueError("Explicit position ID required")
        return self._request("POST",PATH_FLASH_CLOSE,body={"positionId":position_id},bucket="close")

    def get_order(self, *, order_id=None, client_id=None):
        if not order_id and not client_id:
            raise ValueError("order_id or client_id required")
        params = {}
        if order_id:
            params["orderId"] = str(order_id)
        if client_id:
            params["clientId"] = str(client_id)
        return self._request("GET", PATH_ORDER_DETAIL, params=params, bucket="read")

    def place_tpsl(self, order):
        _validate_tpsl_order(order, position_scope=False)
        return self._request("POST", PATH_TPSL_PLACE, body=dict(order), bucket="write")

    def place_position_tpsl(self, order):
        _validate_tpsl_order(order, position_scope=True)
        return self._request("POST", PATH_TPSL_POSITION, body=dict(order), bucket="write")

    def get_pending_tpsl(self, **filters):
        params = {k: str(v) for k, v in filters.items() if v is not None}
        return self._request("GET", PATH_TPSL_PENDING, params=params, bucket="read")

    def verify_pending_tpsl(self, *, symbol, position_id, tp_price=None, sl_price=None, tp_qty=None, sl_qty=None):
        """Best-effort REST verification of pending TP/SL legs (poll; not websocket-final)."""
        result = self.get_pending_tpsl(symbol=symbol, positionId=position_id)
        if result["outcome"] != "confirmed":
            return {**result, "verified": False, "matched": {}}
        pending = result.get("data") or []
        if isinstance(pending, dict):
            pending = pending.get("orderList") or pending.get("list") or []
        matched = {}
        for row in pending:
            if str(row.get("positionId")) != str(position_id):
                continue
            if tp_price is not None and _decimal_eq(row.get("tpPrice"), tp_price):
                if tp_qty is None or _decimal_eq(row.get("tpQty"), tp_qty):
                    matched["tp"] = row.get("id") or row.get("orderId")
            if sl_price is not None and _decimal_eq(row.get("slPrice"), sl_price):
                if sl_qty is None or _decimal_eq(row.get("slQty"), sl_qty):
                    matched["sl"] = row.get("id") or row.get("orderId")
        want = {k for k, v in (("tp", tp_price), ("sl", sl_price)) if v is not None}
        verified = want.issubset(matched.keys()) and len(want) > 0
        notes = list(result.get("notes") or [])
        notes.append("rest_pending_only_not_ws_final")
        return {**result, "verified": verified, "matched": matched, "notes": notes}


def headers_for_test(key, secret, *, params=None, body=None, nonce, timestamp):
    """Expose signing for tests without transmitting credentials elsewhere."""
    return auth_headers(key, secret, query_params=params, body=body, nonce=nonce, timestamp=timestamp)


def sign_for_test(key, secret, *, params=None, body=None, nonce, timestamp):
    return sign(key, secret, query_params=params, body=body, nonce=nonce, timestamp=timestamp)


def _decimal_eq(left, right):
    try:
        return Decimal(str(left)) == Decimal(str(right))
    except (ArithmeticError, ValueError, TypeError):
        return False


def _validate_place_order(order):
    if not isinstance(order, dict):
        raise ValueError("order must be a dict")
    for field in ("symbol", "qty", "side", "orderType"):
        if not order.get(field):
            raise ValueError(f"{field} required")
    side = order["side"]
    if side not in ("BUY", "SELL"):
        raise ValueError("Invalid side")
    otype = order["orderType"]
    if otype not in ("LIMIT", "MARKET"):
        raise ValueError("Invalid orderType")
    if otype == "LIMIT" and not order.get("price"):
        raise ValueError("price required for LIMIT")
    if order.get("tradeSide") and order["tradeSide"] not in ("OPEN", "CLOSE"):
        raise ValueError("Invalid tradeSide")


def _validate_tpsl_order(order, *, position_scope):
    if not isinstance(order, dict):
        raise ValueError("order must be a dict")
    for field in ("symbol", "positionId"):
        if not order.get(field):
            raise ValueError(f"{field} required")
    if not order.get("tpPrice") and not order.get("slPrice"):
        raise ValueError("At least one of tpPrice or slPrice required")
    if not position_scope:
        if not order.get("tpQty") and not order.get("slQty"):
            raise ValueError("At least one of tpQty or slQty required for partial TP/SL")


def _annotate_cancel_result(result):
    if result["outcome"] != "confirmed":
        return result
    data = result.get("data") or {}
    success = data.get("successList") or []
    failure = data.get("failureList") or []
    notes = list(result.get("notes") or [])
    if failure:
        notes.append("cancel_http_success_may_not_reflect_final_state")
    if failure and success:
        outcome = "ambiguous"
    elif failure and not success:
        outcome = "rejected"
    else:
        outcome = "confirmed"
    return {**result, "outcome": outcome, "notes": notes}