"""Kalshi Perpetual Futures (margin) REST API client.

Implements the authenticated REST surface documented at
https://docs.kalshi.com/margin  (the `/margin/*` namespace under
`/trade-api/v2`).

Authentication (per https://docs.kalshi.com/getting_started/api_keys):
    Every request is signed with an RSA-PSS (SHA-256) signature over the
    concatenation  ``timestamp_ms + HTTP_METHOD + path_without_query`` where
    ``path`` is the FULL request path (e.g. ``/trade-api/v2/margin/orders``).
    Three headers are sent:
        KALSHI-ACCESS-KEY        -> the API key id
        KALSHI-ACCESS-SIGNATURE  -> base64 RSA-PSS signature
        KALSHI-ACCESS-TIMESTAMP  -> request timestamp in milliseconds

Pricing/quantity conventions (perps):
    * Prices are *decimal dollars* fixed-point strings (up to 6 dp). Perp
      markets tick in $0.0001 increments (see /margin/price-banding).
    * Quantities ("count") are fixed-point contract strings (2 dp).
    * Orders are limit orders only with time_in_force one of
      fill_or_kill | good_till_canceled | immediate_or_cancel. There is no
      native stop / take-profit order type, so those are managed in software
      (see kalshi_perp_manager.py).

This module is intentionally dependency-light: ``requests`` + ``cryptography``.
"""
from __future__ import annotations

import base64
import json
import logging
import threading
import time
from pathlib import Path
from typing import Any, Dict, List, Optional

import requests
from cryptography.hazmat.backends import default_backend
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import padding, rsa

logger = logging.getLogger(__name__)

# REST roots. The path we SIGN and SEND always begins with /trade-api/v2.
_HOSTS = {
    "demo": "https://external-api.demo.kalshi.co",
    "prod": "https://external-api.kalshi.com",
}
_API_PREFIX = "/trade-api/v2"


class KalshiError(RuntimeError):
    """Raised on a non-2xx Kalshi API response."""

    def __init__(self, status: int, body: Any, path: str):
        self.status = status
        self.body = body
        self.path = path
        msg = body
        if isinstance(body, dict):
            msg = body.get("message") or body.get("error") or json.dumps(body)
        super().__init__(f"Kalshi {status} on {path}: {msg}")


def load_private_key(path: str) -> rsa.RSAPrivateKey:
    with open(path, "rb") as f:
        return serialization.load_pem_private_key(
            f.read(), password=None, backend=default_backend()
        )


def load_api_key_id(path: str) -> str:
    """Read the API key id from apikey.txt.

    Accepts either a bare UUID on the first line or a ``key=value`` line
    (e.g. ``Kalshi_API_key=<uuid>``).
    """
    text = Path(path).read_text(encoding="utf-8").strip()
    first = text.splitlines()[0].strip() if text else ""
    if "=" in first:
        return first.split("=", 1)[1].strip()
    return first


class KalshiPerpsClient:
    """Thin, signed REST client for the Kalshi perps (margin) API."""

    def __init__(
        self,
        key_id: str,
        private_key: rsa.RSAPrivateKey,
        env: str = "demo",
        timeout: float = 10.0,
        subaccount: int = 0,
    ):
        if env not in _HOSTS:
            raise ValueError(f"env must be one of {list(_HOSTS)}, got {env!r}")
        self.env = env
        self.base = _HOSTS[env]
        self.key_id = key_id
        self.private_key = private_key
        self.timeout = timeout
        self.subaccount = subaccount
        self._session = requests.Session()
        self._sign_lock = threading.Lock()

    # ------------------------------------------------------------------
    # Construction helpers
    # ------------------------------------------------------------------
    @classmethod
    def from_files(
        cls,
        apikey_path: str,
        private_key_path: str,
        env: str = "demo",
        **kwargs: Any,
    ) -> "KalshiPerpsClient":
        return cls(
            key_id=load_api_key_id(apikey_path),
            private_key=load_private_key(private_key_path),
            env=env,
            **kwargs,
        )

    # ------------------------------------------------------------------
    # Signing
    # ------------------------------------------------------------------
    def _sign(self, ts_ms: str, method: str, path: str) -> str:
        # Sign the path WITHOUT query string (per Kalshi docs).
        path_no_query = path.split("?", 1)[0]
        message = (ts_ms + method.upper() + path_no_query).encode("utf-8")
        with self._sign_lock:
            sig = self.private_key.sign(
                message,
                padding.PSS(
                    mgf=padding.MGF1(hashes.SHA256()),
                    salt_length=padding.PSS.DIGEST_LENGTH,
                ),
                hashes.SHA256(),
            )
        return base64.b64encode(sig).decode("utf-8")

    def _headers(self, method: str, path: str) -> Dict[str, str]:
        ts_ms = str(int(time.time() * 1000))
        return {
            "KALSHI-ACCESS-KEY": self.key_id,
            "KALSHI-ACCESS-SIGNATURE": self._sign(ts_ms, method, path),
            "KALSHI-ACCESS-TIMESTAMP": ts_ms,
            "Content-Type": "application/json",
            "Accept": "application/json",
        }

    # ------------------------------------------------------------------
    # Core request
    # ------------------------------------------------------------------
    def _request(
        self,
        method: str,
        rel_path: str,
        params: Optional[Dict[str, Any]] = None,
        body: Optional[Dict[str, Any]] = None,
    ) -> Any:
        """Issue a signed request. `rel_path` is relative to /margin
        (e.g. "/orders") OR an absolute /trade-api path when it starts with '/'
        and contains 'trade-api'."""
        if rel_path.startswith("/trade-api"):
            full_path = rel_path
        else:
            full_path = f"{_API_PREFIX}/margin{rel_path}"
        url = self.base + full_path
        headers = self._headers(method, full_path)
        # Clean None params
        clean_params = (
            {k: v for k, v in params.items() if v is not None} if params else None
        )
        data = json.dumps(body) if body is not None else None
        try:
            resp = self._session.request(
                method.upper(),
                url,
                headers=headers,
                params=clean_params,
                data=data,
                timeout=self.timeout,
            )
        except requests.RequestException as e:
            raise KalshiError(0, {"message": f"network error: {e}"}, full_path) from e

        if resp.status_code >= 400:
            try:
                err_body: Any = resp.json()
            except ValueError:
                err_body = resp.text
            raise KalshiError(resp.status_code, err_body, full_path)
        if not resp.content:
            return {}
        try:
            return resp.json()
        except ValueError:
            return resp.text

    # ==================================================================
    # EXCHANGE / RISK / FEES
    # ==================================================================
    def is_enabled(self) -> Dict[str, Any]:
        """GET /margin/enabled — whether perps are enabled for this account."""
        return self._request("GET", "/enabled")

    def get_exchange_status(self) -> Dict[str, Any]:
        """GET /margin/exchange/status — trading/exchange availability."""
        return self._request("GET", "/exchange/status")

    def get_risk_parameters(self) -> Dict[str, Any]:
        """GET /margin/risk_parameters — liquidation thresholds + margin mult."""
        return self._request("GET", "/risk_parameters")

    def get_fee_tiers(self) -> Dict[str, Any]:
        """GET /margin/fee_tiers — margin fee schedule."""
        return self._request("GET", "/fee_tiers")

    # ==================================================================
    # MARKET DATA
    # ==================================================================
    def get_markets(
        self,
        limit: Optional[int] = None,
        cursor: Optional[str] = None,
        status: Optional[str] = None,
        tickers: Optional[str] = None,
    ) -> Dict[str, Any]:
        """GET /margin/markets — list margin markets."""
        return self._request(
            "GET",
            "/markets",
            params={
                "limit": limit,
                "cursor": cursor,
                "status": status,
                "tickers": tickers,
            },
        )

    def get_market(self, ticker: str) -> Dict[str, Any]:
        """GET /margin/markets/{ticker}."""
        return self._request("GET", f"/markets/{ticker}")

    def get_orderbook(self, ticker: str, depth: int = 0,
                      aggregation_tick_size: Optional[str] = None) -> Dict[str, Any]:
        """GET /margin/markets/{ticker}/orderbook."""
        return self._request(
            "GET",
            f"/markets/{ticker}/orderbook",
            params={"depth": depth or None,
                    "aggregation_tick_size": aggregation_tick_size},
        )

    def get_candlesticks(self, ticker: str, start_ts: Optional[int] = None,
                         end_ts: Optional[int] = None,
                         period_interval: Optional[int] = None) -> Dict[str, Any]:
        """GET /margin/markets/{ticker}/candlesticks."""
        return self._request(
            "GET",
            f"/markets/{ticker}/candlesticks",
            params={"start_ts": start_ts, "end_ts": end_ts,
                    "period_interval": period_interval},
        )

    def get_trades(self, ticker: Optional[str] = None, limit: Optional[int] = None,
                   cursor: Optional[str] = None) -> Dict[str, Any]:
        """GET /margin/markets/trades — recent public trades."""
        return self._request(
            "GET",
            "/markets/trades",
            params={"ticker": ticker, "limit": limit, "cursor": cursor},
        )

    # ==================================================================
    # ORDERS
    # ==================================================================
    def create_order(
        self,
        ticker: str,
        side: str,                 # "bid" (buy) | "ask" (sell)
        count: str,                # fixed-point contract count, e.g. "10.00"
        price: str,                # fixed-point dollars, e.g. "100123.0000"
        client_order_id: str,
        time_in_force: str = "immediate_or_cancel",
        self_trade_prevention_type: str = "taker_at_cross",
        post_only: bool = False,
        reduce_only: bool = False,
        cancel_order_on_pause: bool = False,
        expiration_time: Optional[int] = None,
        order_group_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        """POST /margin/orders — submit a (limit) order.

        For a marketable/"market-like" entry or exit, pass an aggressive limit
        ``price`` (through the touch but within the price band) together with
        ``time_in_force="immediate_or_cancel"`` (or "fill_or_kill").
        """
        body: Dict[str, Any] = {
            "ticker": ticker,
            "client_order_id": client_order_id,
            "side": side,
            "count": count,
            "price": price,
            "time_in_force": time_in_force,
            "self_trade_prevention_type": self_trade_prevention_type,
            "post_only": post_only,
            "reduce_only": reduce_only,
            "cancel_order_on_pause": cancel_order_on_pause,
            "subaccount": self.subaccount,
        }
        if expiration_time is not None:
            body["expiration_time"] = expiration_time
        if order_group_id is not None:
            body["order_group_id"] = order_group_id
        return self._request("POST", "/orders", body=body)

    def cancel_order(self, order_id: str) -> Dict[str, Any]:
        """DELETE /margin/orders/{order_id}."""
        return self._request(
            "DELETE", f"/orders/{order_id}", params={"subaccount": self.subaccount}
        )

    def decrease_order(self, order_id: str, reduce_by: Optional[str] = None,
                       reduce_to: Optional[str] = None) -> Dict[str, Any]:
        """POST /margin/orders/{order_id}/decrease."""
        body: Dict[str, Any] = {"subaccount": self.subaccount}
        if reduce_by is not None:
            body["reduce_by"] = reduce_by
        if reduce_to is not None:
            body["reduce_to"] = reduce_to
        return self._request("POST", f"/orders/{order_id}/decrease", body=body)

    def amend_order(self, order_id: str, price: Optional[str] = None,
                    count: Optional[str] = None,
                    client_order_id: Optional[str] = None) -> Dict[str, Any]:
        """POST /margin/orders/{order_id}/amend."""
        body: Dict[str, Any] = {"subaccount": self.subaccount}
        if price is not None:
            body["price"] = price
        if count is not None:
            body["count"] = count
        if client_order_id is not None:
            body["client_order_id"] = client_order_id
        return self._request("POST", f"/orders/{order_id}/amend", body=body)

    def get_orders(self, ticker: Optional[str] = None, status: Optional[str] = None,
                   limit: Optional[int] = None, cursor: Optional[str] = None) -> Dict[str, Any]:
        """GET /margin/orders — list resting/historical orders."""
        return self._request(
            "GET",
            "/orders",
            params={"ticker": ticker, "status": status, "limit": limit,
                    "cursor": cursor, "subaccount": self.subaccount},
        )

    def get_order(self, order_id: str) -> Dict[str, Any]:
        """GET /margin/orders/{order_id}."""
        return self._request("GET", f"/orders/{order_id}",
                             params={"subaccount": self.subaccount})

    # ==================================================================
    # ORDER GROUPS
    # ==================================================================
    def get_order_groups(self) -> Dict[str, Any]:
        """GET /margin/order_groups."""
        return self._request("GET", "/order_groups",
                             params={"subaccount": self.subaccount})

    # ==================================================================
    # PORTFOLIO
    # ==================================================================
    def get_positions(self, ticker: Optional[str] = None) -> Dict[str, Any]:
        """GET /margin/positions."""
        return self._request(
            "GET",
            "/positions",
            params={"ticker": ticker, "subaccount": self.subaccount},
        )

    def get_balance(self, compute_available_balance: bool = False) -> Dict[str, Any]:
        """GET /margin/balance."""
        return self._request(
            "GET",
            "/balance",
            params={"compute_available_balance": str(compute_available_balance).lower()},
        )

    def get_fills(self, ticker: Optional[str] = None, order_id: Optional[str] = None,
                  limit: Optional[int] = None, cursor: Optional[str] = None) -> Dict[str, Any]:
        """GET /margin/fills — executed fills for this account."""
        return self._request(
            "GET",
            "/fills",
            params={"ticker": ticker, "order_id": order_id, "limit": limit,
                    "cursor": cursor, "subaccount": self.subaccount},
        )

    # ==================================================================
    # FCM
    # ==================================================================
    def get_fcm_orders(self, **params: Any) -> Dict[str, Any]:
        """GET /margin/fcm/orders — FCM member orders."""
        return self._request("GET", "/fcm/orders", params=params)


# ----------------------------------------------------------------------
# Fixed-point helpers
# ----------------------------------------------------------------------
def fp_count(value: float) -> str:
    """Format a contract count as a 2-dp fixed-point string."""
    return f"{float(value):.2f}"


def fp_dollars(value: float, decimals: int = 4) -> str:
    """Format a dollar price as a fixed-point string (default 4 dp == perp tick)."""
    return f"{float(value):.{decimals}f}"


def parse_fp(value: Any) -> float:
    """Parse a fixed-point string (count or dollars) to float; tolerant of None."""
    if value is None or value == "":
        return 0.0
    try:
        return float(value)
    except (TypeError, ValueError):
        return 0.0
