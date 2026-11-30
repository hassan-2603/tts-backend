"""Trader Tracking System (TTS) — Modern Real-Time Trading Monitoring Server.

Features:
- High-performance asynchronous FastAPI & PostgreSQL architecture
- Up to 50+ concurrent linked Zebu trading accounts with independent streams & error boundaries
- Zebu / Noren real-time WebSocket ingestion & REST reconciliation (OrderBook, TradeBook, PositionBook)
- Decimal-accurate FIFO trade lifecycle, partial closure handling, and overnight position continuity
- End-of-Day (03:30 PM IST) reconciliation and immutable daily finalization
- Midnight (12:00 AM IST) trade cleanup, daily archiving, and startup recovery
- Automatic rule monitoring with persistent structured red flags & violation explanations
- Account-level authorization: Admin, Trader, Viewer
- Preserves 100% compatibility with existing static/index.html dashboard
- Live Dashboard WebSocket endpoint (/api/ws)
"""
import asyncio
import hashlib
import httpx
import json
import logging
import os
import re
import secrets
import time
from contextlib import asynccontextmanager
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from typing import Dict, List, Optional, Any, Tuple
from zoneinfo import ZoneInfo

from fastapi import Depends, FastAPI, HTTPException, Request, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse, RedirectResponse
from fastapi.staticfiles import StaticFiles
from sqlalchemy import and_, func, or_, select

from app.config import CFG, ROOT_DIR
from app.database import init_models, AsyncSessionLocal
from app.models import (
    User,
    Session as UserSession,
    LinkNonce,
    AuditLog,
    Trader,
    Account,
    BrokerSession,
    Group,
    Setting,
    Trade,
    Fill,
    Order,
    Position,
    TradingRule,
    RuleLog,
    Alert,
    SentFlag,
    AccountSyncState,
    DailySyncRecord,
    DailyAccountReport,
)
from app.security import hash_pw, check_pw, generate_session_token, generate_link_nonce, encrypt_token, decrypt_token
from app.store import Store
from app.zebu import ZebuClient, SessionExpired, ZebuError
from app.alerts import Alerter
from app.notifications import NotificationEngine, verify_whatsapp_signature
from app.connection_manager import ConnectionManager
from app.financial_summary import FinancialSummaryService, compute_mynt_position_row_pnl
from app.session_manager import BrokerSessionManager, BrokerSessionInfo
from app.scheduler import MarketScheduler, now_ist, IST
from app.metrics import METRICS
from app import engine

log = logging.getLogger("tts")
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")

# Global singletons
DB = Store(CFG.DB_PATH)
ZEBU = ZebuClient(CFG.ZEBU_BASE_URL, CFG.ZEBU_CLIENT_ID, CFG.ZEBU_SECRET_KEY, timeout=CFG.ZEBU_TIMEOUT)
ALERT = Alerter(dict(os.environ))
NOTIF = NotificationEngine()
CONN_MGR = ConnectionManager(ZEBU)
SESSION_MGR = BrokerSessionManager(db=DB, zebu=ZEBU, conn_mgr=CONN_MGR, now_ist_fn=now_ist)

DEFAULT_SETTINGS = {
    "dataSource": "live",
    "lotSize": 30,
    "strikeStep": 100,
    "testDays": 30,
    "extendDays": 15,
    "pass": {"ruleFollow": 95, "highFlags": 2, "maxDDpct": 10, "accuracy": 50, "rr": 1.5},
    "capitalSteps": "₹5 L → ₹15 L → ₹50 L",
    "alerts": {
        "telegram": "",
        "whatsapp": "",
        "email": "",
        "onHigh": True,
        "dailySummary": True,
        "summaryTime": "15:35",
        "emailEnabled": True,
        "whatsappEnabled": True,
    },
}


# ---------------- Spot Price & Order History Cache ----------------
_spot_cache = {}
_index_tokens = {}
_order_hist_cache: Dict[str, List[dict]] = {}


async def index_token_async(underlying: str) -> Optional[Tuple[str, str]]:
    if underlying in _index_tokens:
        return _index_tokens[underlying]

    name = {
        "BANKNIFTY": "NIFTY BANK",
        "NIFTY": "NIFTY 50",
        "FINNIFTY": "NIFTY FIN SERVICE",
        "MIDCPNIFTY": "NIFTY MID SELECT",
        "SENSEX": "SENSEX",
        "BANKEX": "BANKEX",
    }.get(underlying, underlying).upper()

    tok, uid = await any_token_async()
    if tok and uid:
        for exch in ("NSE", "BSE"):
            try:
                for v in await ZEBU.index_list_async(tok, uid, exch):
                    if str(v.get("idxname", "")).upper().replace("  ", " ") == name:
                        _index_tokens[underlying] = (exch, str(v["token"]))
                        return _index_tokens[underlying]
            except Exception as e:
                log.info(f"GetIndexList {exch}: {e}")

    for pair in CFG.INDEX_TOKENS.split(","):
        if "=" in pair:
            sym, fb = pair.split("=", 1)
            if sym.strip() == underlying and ":" in fb:
                exch, t = fb.strip().split(":")
                _index_tokens[underlying] = (exch, t)
                return _index_tokens[underlying]

    return None


# In-memory cache of broker-verified instrument metadata keyed strictly by (EXCH, TOKEN).
# Backed by the relational `instruments` table so expired contracts remain accurate historically.
_security_info_cache: Dict[Tuple[str, str], Dict[str, Any]] = {}


async def resolve_instruments_security_info_async(
    tok: str,
    uid: str,
    proxy_url: Optional[str],
    fills: List[dict],
    positions: List[dict],
) -> Dict[Tuple[str, str], Dict[str, Any]]:
    """Resolve exact broker expiry dates (`exd`) via Zebu GetSecurityInfo strictly by (exch, token).

    Resolution order:
    1. In-memory `_security_info_cache[(exch, token)]`
    2. Persisted DB `instruments` table lookup by `(exch, token)` (retains expired contracts)
    3. Live Zebu `POST /NorenWClientAPI/GetSecurityInfo` with bounded concurrency

    Handles missing tokens, expired contracts, unmatched instruments, and API failures safely
    without ever inventing or inferring an expiry date from calendar assumptions.
    """
    unique_keys: List[Tuple[str, str]] = []
    seen_keys = set()
    for row in list(fills or []) + list(positions or []):
        exch_u = str(row.get("exch") or "").strip().upper()
        tok_s = str(row.get("token") or "").strip()
        if not exch_u or not tok_s:
            continue
        k = (exch_u, tok_s)
        if k not in seen_keys:
            seen_keys.add(k)
            unique_keys.append(k)

    if not unique_keys:
        return {}

    resolved: Dict[Tuple[str, str], Dict[str, Any]] = {}
    missing_for_db: List[Tuple[str, str]] = []
    for k in unique_keys:
        if k in _security_info_cache:
            resolved[k] = _security_info_cache[k]
        else:
            missing_for_db.append(k)

    # Check persisted instruments table so already-resolved or expired contracts need no API call
    if missing_for_db:
        try:
            db_hits = await DB.get_instruments_by_exch_tokens_async(missing_for_db)
            for k, doc in db_hits.items():
                _security_info_cache[k] = doc
                resolved[k] = doc
        except Exception as e:
            log.debug(f"Instrument DB cache lookup error: {e}")

    missing_for_api = [k for k in unique_keys if k not in resolved]
    if not missing_for_api or not tok or not uid:
        return resolved

    sem = asyncio.Semaphore(5)

    async def _fetch_one(exch_u: str, tok_s: str):
        async with sem:
            try:
                res = await asyncio.wait_for(
                    ZEBU.security_info_async(tok, uid, exch_u, tok_s, proxy=proxy_url),
                    timeout=5.0,
                )
            except SessionExpired:
                raise
            except Exception as e:
                log.debug(f"GetSecurityInfo failed for {exch_u}|{tok_s}: {e}")
                return
            if not isinstance(res, dict) or str(res.get("stat", "")).strip().lower() != "ok":
                return
            exd_iso = engine.normalize_expiry_date(res.get("exd"))
            exp_type = ""
            if exd_iso:
                try:
                    exp_type = engine.expiry_type(date.fromisoformat(exd_iso))
                except ValueError:
                    exp_type = ""
            elif str(res.get("instname") or "").upper() == "EQ" or exch_u in ("NSE", "BSE"):
                exp_type = "Equity"

            doc = {
                "exch": exch_u,
                "token": tok_s,
                "tsym": res.get("tsym") or "",
                "underlying": res.get("symname") or res.get("cname") or res.get("tsym") or tok_s,
                "instrument_type": res.get("instname") or ("EQ" if exch_u in ("NSE", "BSE") else "UNKNOWN"),
                "strike": res.get("strprc"),
                "opt_type": res.get("optt") or "",
                "exd": exd_iso,
                "expiry_date": exd_iso,
                "expiry_type": exp_type,
                "lot_size": res.get("ls") or 1,
            }
            _security_info_cache[(exch_u, tok_s)] = doc
            resolved[(exch_u, tok_s)] = doc
            try:
                await DB.upsert_instrument_async(doc)
            except Exception as de:
                log.debug(f"Instrument DB persist skipped for {exch_u}|{tok_s}: {de}")

    results = await asyncio.gather(
        *[_fetch_one(exch_u, tok_s) for exch_u, tok_s in missing_for_api],
        return_exceptions=True,
    )
    for r in results:
        if isinstance(r, SessionExpired):
            log.warning(f"GetSecurityInfo encountered SessionExpired: {r}")
            break

    return resolved


async def spot_at_async(underlying: str, ts: datetime) -> Optional[float]:
    key = (underlying, ts.date())
    if key not in _spot_cache or (ts.date() == now_ist().date() and _spot_cache[key].get("_at", 0) < time.time() - 120):
        it = await index_token_async(underlying)
        tok, uid = await any_token_async()
        candles = {}
        if it and tok and uid:
            st = int(datetime.combine(ts.date(), datetime.min.time()).replace(hour=9, minute=15, tzinfo=IST).timestamp())
            et = int(datetime.combine(ts.date(), datetime.min.time()).replace(hour=15, minute=30, tzinfo=IST).timestamp())
            try:
                for c in await ZEBU.tp_series_async(tok, uid, it[0], it[1], st, et, "1"):
                    d = engine.parse_ts(c.get("time"))
                    if d:
                        candles[d.strftime("%H:%M")] = (float(c.get("into") or c.get("intc") or 0), float(c.get("intc") or 0))
            except Exception as e:
                log.warning(f"TPSeries {underlying}: {e}")
        candles["_at"] = time.time()
        _spot_cache[key] = candles

    c = _spot_cache[key]
    hm = ts.strftime("%H:%M")
    if hm in c:
        return c[hm][0]
    earlier = sorted(k for k in c if k != "_at" and k <= hm)
    return c[earlier[-1]][1] if earlier else None


# ---------------- Active Dashboard WebSockets ----------------
class DashboardWebSocketManager:
    def __init__(self):
        # Maps WebSocket -> authenticated user scope dict {user, role, trader_id, assigned_accounts}
        self.active_connections: Dict[WebSocket, Dict[str, Any]] = {}

    async def connect(self, websocket: WebSocket, user_scope: Dict[str, Any]):
        await websocket.accept()
        self.active_connections[websocket] = user_scope

    def disconnect(self, websocket: WebSocket):
        self.active_connections.pop(websocket, None)

    @staticmethod
    def _is_authorized_for_account(scope: Dict[str, Any], account_id: str, trader_id: Optional[str] = None) -> bool:
        role = scope.get("role")
        if role == "admin":
            return True
        if role == "trader":
            u_tid = scope.get("trader_id")
            if not u_tid:
                return False
            return (trader_id is not None and trader_id == u_tid) or (account_id == u_tid)
        if role == "viewer":
            allowed = scope.get("assigned_accounts") or []
            return account_id in allowed
        return False

    async def broadcast(self, message: dict):
        acc_id = message.get("account_id")
        tr_id = message.get("trader_id")
        for connection, scope in list(self.active_connections.items()):
            # Enforce strict per-account isolation for any account-scoped message
            if acc_id and not self._is_authorized_for_account(scope, str(acc_id), tr_id):
                continue
            try:
                await connection.send_json(message)
            except Exception:
                self.disconnect(connection)

    async def disconnect_user(self, username: str, reason: str = "Password changed"):
        """Force-logout every active WebSocket session for `username` across all devices/tabs."""
        for connection, scope in list(self.active_connections.items()):
            if scope.get("user") == username:
                try:
                    await connection.send_json({"type": "force_logout", "reason": reason})
                except Exception:
                    pass
                try:
                    await connection.close(code=4001, reason=reason)
                except Exception:
                    pass
                self.disconnect(connection)


WS_HUB = DashboardWebSocketManager()


async def _ensure_account_ws_stream(acc: dict, token: str, auth_mode: Optional[str] = None):
    """Ensures a single Zebu WebSocket stream is active for `acc` with OrderUpdate + Touchline MTM wiring."""
    aid = acc["id"]
    uid = (acc.get("zebu_uid") or "").strip().upper()
    actid = (acc.get("zebu_actid") or uid).strip().upper()
    if not uid or not token:
        return
    resolved_mode = ZEBU.get_token_mode(token, auth_mode)

    async def _on_fill(msg: dict, a=acc):
        # Forward live Zebu order/fill event directly to connected frontend WebSockets
        try:
            asyncio.create_task(WS_HUB.broadcast({
                "type": "zebu_order_update",
                "account_id": a["id"],
                "trader_id": a.get("trader"),
                "tsym": msg.get("tsym"),
                "exch": msg.get("exch"),
                "status": msg.get("status"),
                "reporttype": msg.get("reporttype") or msg.get("rpt"),
                "trantype": msg.get("trantype"),
                "flqty": msg.get("flqty") or msg.get("fillshares"),
                "flprc": msg.get("flprc") or msg.get("avgprc"),
                "ts": now_ist().isoformat(timespec="seconds"),
            }))
        except Exception:
            pass
        FIN_SUMMARY.schedule_reconcile(a, reason="order_update")
        await poll_account_async(a, now_ist())

    async def _on_touchline(msg: dict, account_id=aid):
        await FIN_SUMMARY.on_touchline_tick(account_id, msg)

    async def _on_status_change(new_status: str, _msg: str, account_id=aid, a=acc):
        await FIN_SUMMARY.on_ws_status_change(account_id, new_status, acc=a)
        # Push real-time Zebu WebSocket status directly to connected frontend clients
        try:
            asyncio.create_task(WS_HUB.broadcast({
                "type": "ws_status_updated",
                "account_id": account_id,
                "trader_id": a.get("trader"),
                "ws_status": new_status,
                "message": (_msg or "")[:180],
                "ts": now_ist().isoformat(timespec="seconds"),
            }))
        except Exception:
            pass

    async def _on_ws_auth_failure(account_id: str, failed_tok: str):
        # Verify via lightweight read-only ClientDetails first (0 QuickAuth if token is still valid);
        # only triggers 1 coordinated QuickAuth if broker confirms SessionExpired.
        hc = await SESSION_MGR.health_check_session(account_id, recover_if_expired=True)
        if hc in ("valid", "recovered"):
            sess = await SESSION_MGR.get_valid_session(account_id)
            if sess and sess.token:
                return (sess.token, sess.auth_mode)
        return None

    await CONN_MGR.register_account_stream(
        account_id=aid,
        uid=uid,
        actid=actid,
        token=token,
        on_fill=_on_fill,
        on_touchline=_on_touchline,
        on_status_change=_on_status_change,
        auth_mode=resolved_mode,
        on_auth_failure=_on_ws_auth_failure,
    )


SESSION_MGR.ws_sync_cb = _ensure_account_ws_stream


async def _user_allowed_scope_async(user: dict) -> Optional[Dict[str, set]]:
    """Returns None for admin (unrestricted access).
    For viewer / trader, returns fail-closed sets of authorized {accounts, traders, uids}."""
    role = user.get("role")
    if role == "admin":
        return None
    u = await DB.get_user_async(user.get("user", ""))
    all_acc = await DB.get_all_accounts_async()
    if role == "viewer":
        raw_allowed = set((u.get("assigned_accounts") if u else None) or [])
        matched = [a for a in all_acc if a.get("id") in raw_allowed]
        acc_ids = {a["id"] for a in matched}
        tr_ids = {a.get("trader") for a in matched if a.get("trader")} | acc_ids
        uids = {a.get("zebu_uid") for a in matched if a.get("zebu_uid")}
        return {"accounts": acc_ids, "traders": tr_ids, "uids": uids, "all_keys": acc_ids | tr_ids | uids}
    if role == "trader":
        tid = u.get("trader_id") if u else None
        if not tid:
            return {"accounts": set(), "traders": set(), "uids": set(), "all_keys": set()}
        matched = [a for a in all_acc if a.get("trader") == tid or a.get("id") == tid]
        acc_ids = {a["id"] for a in matched}
        tr_ids = {tid} | acc_ids
        uids = {a.get("zebu_uid") for a in matched if a.get("zebu_uid")}
        return {"accounts": acc_ids, "traders": tr_ids, "uids": uids, "all_keys": acc_ids | tr_ids | uids}
    return {"accounts": set(), "traders": set(), "uids": set(), "all_keys": set()}


async def _assert_user_can_access_account(user: dict, acc: dict):
    """Strictly enforces per-user account isolation (prevents cross-account parameter tampering)."""
    scope = await _user_allowed_scope_async(user)
    if scope is None:
        return
    if acc.get("id") not in scope["accounts"]:
        raise HTTPException(403, "Not authorized to access this account's financial data")


# ---------------- Polling & Synchronization ----------------
def is_algo_order(order: dict) -> bool:
    algo_sources = [s.strip().upper() for s in CFG.ALGO_ORDERSOURCES.split(",") if s.strip()]
    if order.get("ordersource", "").upper() in algo_sources:
        return True
    p = CFG.ALGO_REMARK_PREFIX
    return bool(p and str(order.get("remarks", "")).startswith(p))


def ensure_utc(dt: Optional[datetime]) -> Optional[datetime]:
    if dt is None:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt


async def token_for_account_async(acc_id: str) -> Optional[str]:
    """Returns valid access token for the account via centralized BrokerSessionManager
    without triggering unsolicited QuickAuth calls."""
    sess = await SESSION_MGR.get_valid_session(acc_id)
    return sess.token if sess else None


async def authenticate_zebu_quickauth_async(aid: str, force: bool = False) -> Dict[str, Any]:
    """Delegates to centralized BrokerSessionManager.authenticate_once() (single-flight per zebu_uid)."""
    return await SESSION_MGR.authenticate_once(aid, reason="manual", force=force)


async def reauth_account_quickauth_async(
    aid: str,
    failed_token: Optional[str] = None,
    reason: str = "session_expired",
) -> Optional[str]:
    """Best-effort coordinated recovery via BrokerSessionManager when a session genuinely expires."""
    rec = await SESSION_MGR.recover_expired_session(aid, failed_token=failed_token, reason=reason)
    return rec.token if rec else None


async def any_token_async() -> Tuple[Optional[str], Optional[str]]:
    async with AsyncSessionLocal() as session:
        stmt = select(Account, BrokerSession).join(BrokerSession, Account.id == BrokerSession.account_id)
        res = (await session.execute(stmt)).all()
        now_utc = datetime.now(timezone.utc)
        for acc, bs in res:
            if bs.access_token_enc and acc.zebu_uid and bs.status == "Linked":
                exp = ensure_utc(bs.expires_at)
                if not exp or exp >= now_utc:
                    tok_plain = decrypt_token(bs.access_token_enc)
                    if tok_plain:
                        ZEBU.register_token_mode(tok_plain, getattr(bs, "auth_mode", None) or "oauth")
                    return tok_plain, acc.zebu_uid
    return None, None


async def _is_day_locked_for_account_async(aid: str, now: datetime) -> bool:
    """Returns True if today's data for `aid` is locked after EOD finalization (or hard cutoff) until 00:00 IST midnight."""
    cutoff_hr = int(getattr(CFG, "POST_MARKET_HARD_CUTOFF_HOUR", 21) or 21)
    if now.hour >= cutoff_hr:
        return True
    # After market close (15:30 IST), once EOD finalization has locked today's report, automatic polls must not mutate today's data
    if (now.hour, now.minute) > (15, 30):
        today_str = now.date().isoformat()
        reps = await DB.get_daily_reports_async(account_id=aid)
        for r in reps:
            if r.get("account") == aid and r.get("date") == today_str and r.get("status") in ("FINALIZED", "ARCHIVED"):
                return True
    return False


async def _record_post_eod_versioned_reconciliation_async(acc: dict, now: datetime, positions: List[dict]):
    """Daily P&L Calendar immutability guard: once a day's DailyAccountReport is FINALIZED or ARCHIVED,
    its stored financial values (realized_pnl, unrealized_pnl, net_pnl, charges, trade_details) are
    NEVER modified or overwritten."""
    aid = acc["id"]
    today_str = now.date().isoformat()
    reps = await DB.get_daily_reports_async(account_id=aid)
    existing = next((r for r in reps if r.get("account") == aid and r.get("date") == today_str), None)
    if not existing or existing.get("status") not in ("FINALIZED", "ARCHIVED"):
        return
    # Strictly immutable: log audit notice without altering finalized Daily P&L Calendar figures
    log.info(
        "Daily P&L Calendar report %s|%s is %s and immutable — preserving finalized values unchanged.",
        aid, today_str, existing.get("status"),
    )


async def poll_account_async(acc: dict, now: datetime, reconcile_today: bool = False, force: bool = False, _auth_retried: bool = False) -> str:
    """Fetches OrderBook, TradeBook, and PositionBook for an account, reconciles open/closed trades, and evaluates rules."""
    aid = acc["id"]
    # Post-market hard lock for automatic background polls: once market closes & day is finalized (or after 9:00 PM IST),
    # never automatically fetch or modify P&L/trade data from Zebu until 12:00 AM IST midnight rule.
    if not force and await _is_day_locked_for_account_async(aid, now):
        return "locked · market closed (final data locked until 12:00 AM IST)"

    # Never unlock finalized trades after market close (15:30 IST) unless explicitly forced by user manual sync
    if not force and (now.hour, now.minute) > (15, 30):
        reconcile_today = False
    now_utc = datetime.now(timezone.utc)
    await DB.put_sync_state_async(aid, {"last_sync_start": now_utc})

    tok_doc = await DB.get_token_async(aid)
    sess = await SESSION_MGR.get_valid_session(aid)
    if not sess:
        status_str = (tok_doc or {}).get("status") or "Not linked"
        # One coordinated recovery attempt via SessionManager if session expired (never for manually disconnected)
        if not _auth_retried and status_str in ("Login expired", "REAUTH_REQUIRED", "RECONNECT_REQUIRED"):
            sess = await SESSION_MGR.recover_expired_session(aid, failed_token=None, reason="poll_precheck")
    if not sess:
        status_str = (tok_doc or {}).get("status") or "Not linked"
        if status_str in ("Login expired", "REAUTH_REQUIRED", "RECONNECT_REQUIRED", "AUTH_BLOCKED"):
            await DB.put_sync_state_async(aid, {
                "status": "AUTH_BLOCKED" if status_str == "AUTH_BLOCKED" else "REAUTH_REQUIRED",
                "is_stale": True,
                "last_error": "Session expired — reauthorization required",
            })
            return "expired"
        await DB.put_sync_state_async(aid, {"status": "DISCONNECTED", "is_stale": False})
        return "not_linked"

    tok = sess.token
    auth_mode = sess.auth_mode
    uid, actid = acc.get("zebu_uid"), acc.get("zebu_actid") or acc.get("zebu_uid")
    proxy_url = acc.get("proxy_url")

    try:
        # Fetch TradeBook, PositionBook, and OrderBook sequentially per account (with 3 accounts max in parallel)
        # to avoid triggering Zebu go.mynt.in gateway transient HTTP 401 throttling under high concurrent bursts.
        fills_res = await ZEBU.trade_book_async(tok, uid, actid, proxy=proxy_url, auth_mode=auth_mode)
        positions_res = await ZEBU.position_book_async(tok, uid, actid, proxy=proxy_url, auth_mode=auth_mode)
        try:
            orders_res = await ZEBU.order_book_async(tok, uid, proxy=proxy_url, auth_mode=auth_mode)
        except SessionExpired:
            raise
        except Exception as oe:
            orders_res = oe

        fills = fills_res if isinstance(fills_res, list) else []
        positions = positions_res if isinstance(positions_res, list) else []
        orders = orders_res if isinstance(orders_res, list) else []

    except SessionExpired as se:
        # Single coordinated recovery path via BrokerSessionManager (zero duplicate QuickAuth calls)
        if not _auth_retried:
            recovered = await SESSION_MGR.recover_expired_session(
                aid, failed_token=tok, reason="poll_session_expired"
            )
            if recovered and recovered.token:
                log.info(f"Recovered expired session for account {aid} via SessionManager; retrying sync")
                return await poll_account_async(acc, now, force=force, reconcile_today=reconcile_today, _auth_retried=True)

        log.warning(f"Zebu session expired for account {aid}: {se}")
        cur_sync_st = (await DB.get_sync_state_async(aid)) or {}
        # Never auto-disconnect QuickAuth accounts on transient/failed recovery; keep them Linked (STALE)
        # until recovered or manually disconnected. Only OAuth-only accounts (already marked REAUTH_REQUIRED) stay REAUTH_REQUIRED.
        if str(cur_sync_st.get("status") or "").upper() not in ("AUTH_BLOCKED", "STALE", "REAUTH_REQUIRED"):
            await DB.put_sync_state_async(aid, {
                "status": "STALE",
                "is_stale": True,
                "last_error": f"Session recovery pending: {str(se)[:240]}",
            })
        raise SessionExpired(str(se))

    except Exception as e:
        # Broker API temporarily unavailable: retain last data and mark as STALE (Req 1.9, 1.10, 1.11)
        log.error(f"Broker sync failure for account {aid}: {e}")
        cur_sync = (await DB.get_sync_state_async(aid)) or {}
        err_cnt = int(cur_sync.get("error_count") or 0) + 1
        consec = int(cur_sync.get("consecutive_failures") or 0) + 1
        await DB.put_sync_state_async(aid, {
            "status": "STALE",
            "is_stale": True,
            "last_error": str(e)[:300],
            "error_count": err_cnt,
            "consecutive_failures": consec,
        })
        await DB.put_token_async(aid, {
            "sync_message": f"STALE — sync error at {now.strftime('%H:%M:%S')} IST: {str(e)[:180]}",
        })
        raise

    today_str = now.date().isoformat()

    # Safety guard: outside market hours (before 09:15 or after 15:45 IST), if Zebu's nightly reset
    # returns empty TradeBook and empty PositionBook, NEVER overwrite or delete today's stored trades.
    in_market_window = (9, 15) <= (now.hour, now.minute) <= (15, 45)
    if not fills and not positions and not in_market_window:
        await DB.put_sync_state_async(aid, {
            "status": "LIVE",
            "is_stale": False,
            "last_sync_success": now_utc,
            "last_error": None,
            "consecutive_failures": 0,
            "circuit_open": False,
        })
        return "ok · after hours (retained existing trades)"

    # 1. Enrich orders with SingleOrdHist for modified/rejected/partially-filled orders & persist Orders
    if orders:
        hist_candidates = [
            o for o in orders
            if o.get("norenordno")
            and f"{aid}|{o.get('norenordno')}" not in _order_hist_cache
            and (
                str(o.get("status", "")).upper() in ("REJECTED", "CANCELED", "REJECT", "OPEN")
                or (float(o.get("fillshares") or 0) > 0 and float(o.get("fillshares") or 0) < float(o.get("qty") or 0))
            )
        ][:5]
        for ho in hist_candidates:
            ord_no = str(ho.get("norenordno"))
            cache_k = f"{aid}|{ord_no}"
            try:
                hist = await asyncio.wait_for(
                    ZEBU.single_order_history_async(tok, uid, ord_no, proxy=proxy_url),
                    timeout=3.0,
                )
                if isinstance(hist, list) and hist:
                    _order_hist_cache[cache_k] = hist
                    ho["order_history"] = hist
            except Exception as e:
                log.debug(f"SingleOrdHist lookup skipped for {ord_no}: {e}")
        for o in orders:
            ord_no = str(o.get("norenordno") or "")
            if ord_no and f"{aid}|{ord_no}" in _order_hist_cache and "order_history" not in o:
                o["order_history"] = _order_hist_cache[f"{aid}|{ord_no}"]
        await DB.put_many_orders_async(aid, orders)

    # 2. Atomically replace current PositionBook snapshot (handling valid empty responses during market hours)
    #    and subscribe open position tokens to real-time WebSocket Touchline feed.
    try:
        await DB.replace_account_positions_snapshot_async(
            account_id=aid,
            positions=positions,
            expected_uid=uid,
            expected_actid=actid,
            allow_empty=in_market_window,
            snapshot_time=now_utc,
        )
    except ValueError as pve:
        log.error(f"PositionBook snapshot validation failed for {aid} (retaining previous snapshot): {pve}")
        await DB.put_sync_state_async(aid, {"status": "STALE", "is_stale": True, "last_error": str(pve)[:300]})
    if positions:
        open_scrips = [
            f"{p.get('exch', 'NFO')}|{p.get('token')}"
            for p in positions
            if float(p.get("netqty") or 0) != 0 and p.get("token")
        ]
        if open_scrips:
            await CONN_MGR.subscribe_account_touchline(aid, open_scrips)

    # 3. Persist genuine TradeBook fills only (atomically replace today's fills when TradeBook is non-empty so duplicates can never accumulate)
    should_unlock = reconcile_today and bool(fills or positions)
    await DB.purge_synthetic_fills_and_pb_trades_async(aid, today_str, unlock_today=should_unlock)

    fill_items = []
    seen_fids = set()
    for f in fills:
        ord_no = str(f.get("norenordno") or "")
        fid = f"{aid}|{ord_no}|{f.get('flid') or f.get('fltm')}"
        if fid in seen_fids:
            continue
        seen_fids.add(fid)
        ft = engine.parse_ts(f.get("fltm"), f.get("exch_tm"), f.get("norentm"))
        f_day = ft.date().isoformat() if ft else today_str
        fill_items.append((fid, {**f, "_acc": aid, "_day": f_day}))

    if fill_items:
        today_fill_items = [it for it in fill_items if it[1].get("_day") == today_str]
        other_fill_items = [it for it in fill_items if it[1].get("_day") != today_str]
        if today_fill_items:
            await DB.replace_day_fills_async(aid, today_str, today_fill_items)
        if other_fill_items:
            await DB._put_many_fills(other_fill_items)

    # 4. Build trades from account fills while strictly preserving finalized historical trades
    ltp = {}
    for p in positions:
        if p.get("tsym") and p.get("lp") is not None and p.get("lp") != "":
            ltp[p["tsym"]] = p["lp"]

    cutoff = (now.date() - timedelta(days=CFG.REBUILD_LOOKBACK_DAYS)).isoformat()
    acc_fills = await DB._all_fills(account_id=aid)
    recent_fills = [f for f in acc_fills if f.get("_day", "") >= cutoff]

    current_trades = await DB._all_trades(from_date=now.date().isoformat(), account_id=aid)
    old_trades = {t["id"]: t for t in current_trades if t.get("account") == aid and t.get("origin") == "zebu"}
    finalized_ids = {tid for tid, t in old_trades.items() if t.get("is_finalized")}

    charges_cfg = {
        "brokerage_per_order": CFG.CHG_BROKERAGE_PER_ORDER,
        "stt_sell_pct": CFG.CHG_STT_SELL_PCT,
        "txn_pct": CFG.CHG_TXN_PCT,
        "stamp_buy_pct": CFG.CHG_STAMP_BUY_PCT,
    }
    # Resolve exact broker expiry dates strictly via (exch, token) using Zebu GetSecurityInfo + DB cache
    sec_info = await resolve_instruments_security_info_async(tok, uid, proxy_url, recent_fills, positions)

    # Reconcile open and active positions with PositionBook (authoritative broker LTP, rpnl, and urmtom)
    product_map = json.loads(CFG.PRODUCT_MAP)
    built = engine.build_trades(
        acc,
        recent_fills,
        charges_cfg,
        product_map,
        is_algo_order,
        now,
        ltp,
        positions=positions,
        security_info=sec_info,
    )

    for p in positions:
        tsym = p.get("tsym")
        if not tsym:
            continue
        day_buy_q = float(p.get("daybuyqty") or 0)
        day_sell_q = float(p.get("daysellqty") or 0)
        cf_buy_q = float(p.get("cfbuyqty") or 0)
        cf_sell_q = float(p.get("cfsellqty") or 0)
        rpnl = float(p.get("rpnl") or 0)
        urmtom_raw = p.get("urmtom")
        urmtom = float(urmtom_raw or 0)
        m2m = float(p.get("m2m") or 0)
        net_qty = float(p.get("netqty") or 0)
        lp_raw = p.get("lp")
        lp = float(lp_raw or 0) if (lp_raw is not None and lp_raw != "") else None
        net_pos_pnl = rpnl + urmtom
        if net_pos_pnl == 0 and m2m != 0:
            net_pos_pnl = m2m

        sym_trades_today = [
            t for t in built
            if t.get("tsym") == tsym and t["id"] not in finalized_ids and (t.get("open") or t.get("date") == today_str or t.get("exitDate") == today_str)
        ]

        if sym_trades_today:
            if net_qty != 0:
                open_trs = [t for t in sym_trades_today if t.get("open")]
                if open_trs:
                    # Keep TradeBook FIFO closed legs untouched; assign open position unrealized MTM
                    # directly from Zebu PositionBook urmtom so MTM is never mixed with realized P&L or double-counted.
                    has_broker_urmtom = (urmtom_raw is not None and urmtom_raw != "")
                    if has_broker_urmtom:
                        target_open_total = round(urmtom, 2)
                        tot_open_qty = sum(float(otr.get("qty") or (otr.get("lots", 1) * otr.get("lotSize", 1))) for otr in open_trs) or 1.0
                        assigned = 0.0
                        for idx_o, otr in enumerate(open_trs):
                            if idx_o == len(open_trs) - 1:
                                share = round(target_open_total - assigned, 2)
                            else:
                                oq = float(otr.get("qty") or (otr.get("lots", 1) * otr.get("lotSize", 1)))
                                share = round(target_open_total * (oq / tot_open_qty), 2)
                                assigned = round(assigned + share, 2)
                            otr["pnl"] = share
                            otr["unrealized_pnl"] = share
                            otr["net_pnl"] = round(share - float(otr.get("charges") or 0), 2)
                            otr["pnl_source"] = "broker_urmtom"
                            if lp is not None and lp > 0:
                                otr["exit"] = round(lp, 2)
                    elif lp is not None and lp > 0:
                        for otr in open_trs:
                            otr["exit"] = round(lp, 2)
                            t_dir = -1 if otr.get("side") == "SELL" else 1
                            t_qty = float(otr.get("qty") or (otr.get("lots", 1) * otr.get("lotSize", 1)))
                            calc_unrl = round((lp - float(otr["entry"])) * t_qty * t_dir, 2)
                            otr["pnl"] = calc_unrl
                            otr["unrealized_pnl"] = calc_unrl
                            otr["net_pnl"] = round(calc_unrl - float(otr.get("charges") or 0), 2)
                            otr["pnl_source"] = "broker_ltp"
            # Note: For closed legs (net_qty == 0 or partial closes), preserve genuine TradeBook FIFO execution P&L
            # on individual trade rows. Authoritative broker rpnl is exposed separately from PositionBook without
            # fabricating or arbitrarily redistributing differences onto individual trades.
        elif day_buy_q > 0 or day_sell_q > 0 or cf_buy_q > 0 or cf_sell_q > 0 or rpnl != 0 or net_qty != 0 or urmtom != 0 or m2m != 0:
            # Position exists in Zebu PositionBook (e.g. carry-forward position or position whose entry fill wasn't in local fills)
            is_pos_closed = (net_qty == 0)
            if is_pos_closed and (now.hour < 9 or (now.hour == 9 and now.minute < 15)):
                continue

            pos_tid = f"Z-POS-{aid}-{tsym}"
            if pos_tid in finalized_ids:
                continue

            parsed = engine.parse_instrument(tsym) or {}
            ls = int(float(p.get("ls") or 1)) or 1
            qty = abs(net_qty) if net_qty != 0 else max(day_buy_q, day_sell_q, cf_buy_q, cf_sell_q)
            if qty <= 0:
                continue
            lots = round(qty / ls, 2)
            is_open = (net_qty != 0)

            if is_open:
                is_buy = net_qty > 0
            elif (day_buy_q + cf_buy_q) != (day_sell_q + cf_sell_q):
                is_buy = (day_buy_q + cf_buy_q) >= (day_sell_q + cf_sell_q)
            else:
                is_buy = net_pos_pnl >= 0
            side_str = "BUY" if is_buy else "SELL"
            t_dir = 1 if is_buy else -1

            raw_entry = (
                p.get("netavgprc")
                or p.get("totbuyavgprc" if is_buy else "totsellavgprc")
                or p.get("daybuyavgprc" if is_buy else "daysellavgprc")
                or p.get("cfbuyavgprc" if is_buy else "cfsellavgprc")
                or p.get("openprc")
                or lp
            )
            if raw_entry is None or str(raw_entry).strip() == "" or float(raw_entry or 0) <= 0:
                continue
            entry_px = round(float(raw_entry), 2)
            if is_open and lp is not None and lp > 0:
                exit_px = round(lp, 2)
            else:
                exit_px = round(entry_px + (net_pos_pnl / qty) * t_dir, 2)

            prd_code = p.get("prd", "MIS")
            norm_prd = product_map.get(prd_code, prd_code or "MIS")
            norm_prd = "NRML" if norm_prd in ("NRML", "CNC") else "MIS"
            est_chg = round(CFG.CHG_BROKERAGE_PER_ORDER * (int((day_buy_q + cf_buy_q) > 0) + int((day_sell_q + cf_sell_q) > 0)), 2)
            pnl_val = round(urmtom if is_open else net_pos_pnl, 2)

            prev_pos = old_trades.get(pos_tid)
            entry_date_str = prev_pos["date"] if (prev_pos and prev_pos.get("date")) else today_str
            entry_time_str = prev_pos["time"] if (prev_pos and prev_pos.get("time")) else "09:15"

            pos_exch_u = str(p.get("exch") or "NFO").strip().upper()
            pos_tok_s = str(p.get("token") or "").strip()
            pos_sinfo = sec_info.get((pos_exch_u, pos_tok_s)) if pos_tok_s else None
            pos_exd = (
                engine.normalize_expiry_date(pos_sinfo.get("exd") if pos_sinfo else None)
                or engine.normalize_expiry_date(p.get("exd"))
                or (engine.normalize_expiry_date(prev_pos.get("expiry")) if prev_pos else None)
                or ""
            )
            pos_exp_type = ""
            if pos_exd:
                try:
                    pos_exp_type = engine.expiry_type(date.fromisoformat(pos_exd))
                except ValueError:
                    pos_exp_type = ""
            elif parsed.get("type") == "EQ":
                pos_exp_type = "Equity"

            built.append({
                "id": pos_tid,
                "parent_trade_id": pos_tid,
                "origin": "zebu",
                "date": entry_date_str,
                "time": entry_time_str,
                "trader": acc.get("trader") or acc.get("zebu_uid") or aid,
                "account": aid,
                "symbol": parsed.get("underlying") or tsym,
                "strike": parsed.get("strike") or 0,
                "opt": parsed.get("opt") or "",
                "expiry": pos_exd,
                "expiryType": pos_exp_type,
                "tsym": tsym,
                "exch": p.get("exch", "NFO"),
                "token": pos_tok_s or None,
                "side": side_str,
                "lots": lots,
                "lotSize": ls,
                "qty": qty,
                "entry": entry_px,
                "exit": exit_px,
                "pnl": pnl_val,
                "realized_pnl": 0.0 if is_open else pnl_val,
                "unrealized_pnl": pnl_val if is_open else 0.0,
                "net_pnl": round(pnl_val - est_chg, 2),
                "pnl_source": "broker_position_book",
                "open": is_open,
                "exitDate": None if is_open else today_str,
                "exitTime": "OPEN" if is_open else now.strftime("%H:%M"),
                "spot": prev_pos.get("spot") if prev_pos else None,
                "product": norm_prd,
                "source": "Manual",
                "charges": est_chg,
                "chargesEstimated": True,
                "hedged": False,
            })

    # Remove ghost open positions for contracts that have already expired (< today_str) or have netqty == 0 in PositionBook
    pos_net_by_sym = {}
    for p in positions:
        tsym_p = p.get("tsym")
        if tsym_p:
            pos_net_by_sym[tsym_p] = pos_net_by_sym.get(tsym_p, 0.0) + float(p.get("netqty") or 0)
    built = [
        t for t in built
        if not (
            t.get("open")
            and (
                (t.get("expiry") and str(t["expiry"]) < today_str)
                or (t.get("tsym") in pos_net_by_sym and pos_net_by_sym[t["tsym"]] == 0.0)
            )
        )
    ]

    # Preserve last known exit/LTP/P&L on open trades if broker PositionBook temporarily omits lp
    for t in built:
        if t.get("open") and t.get("pnl") is None:
            prev = old_trades.get(t["id"])
            if prev and prev.get("pnl") is not None:
                t["exit"] = prev.get("exit", t.get("exit"))
                t["pnl"] = prev.get("pnl")
                t["unrealized_pnl"] = prev.get("unrealized_pnl", prev.get("pnl"))
                t["net_pnl"] = prev.get("net_pnl")
                t["pnl_source"] = prev.get("pnl_source", "retained_ltp")

    # Resolve spot price at entry and preserve any previously stored expiry date if broker lookup failed
    for t in built:
        if t["id"] in finalized_ids:
            continue
        prev = old_trades.get(t["id"])
        if prev and not t.get("expiry") and prev.get("expiry"):
            t["expiry"] = prev["expiry"]
            if not t.get("expiryType") and prev.get("expiryType"):
                t["expiryType"] = prev["expiryType"]
        if prev and prev.get("spot"):
            t["spot"] = prev["spot"]
        else:
            ts_val = engine.parse_ts(t.get("_ts")) or now
            try:
                t["spot"] = await asyncio.wait_for(spot_at_async(t["symbol"], ts_val), timeout=2.5)
            except Exception:
                t["spot"] = None
        t.pop("_ts", None)

    # Delete only non-finalized trades from the current rebuild window that are no longer present in `built`
    built_ids = {t["id"] for t in built}
    for tid, t in old_trades.items():
        if tid in finalized_ids:
            continue
        if tid not in built_ids:
            if t.get("date", "") >= cutoff or t.get("open") or (t.get("exitDate") and t.get("exitDate") >= cutoff):
                await DB._delete_trade(tid)

    # Upsert only non-finalized trades
    to_save = [(t["id"], t) for t in built if t["id"] not in finalized_ids]
    if to_save:
        await DB._put_many_trades(to_save, allow_overwrite_finalized=False)

    # Update sync state & session timestamps (Req 1.9, 1.10, 1.11)
    today_fills_cnt = sum(1 for _, f in fill_items if f.get("_day") == today_str)
    today_trades_cnt = sum(1 for t in built if t.get("date") == today_str or t.get("exitDate") == today_str or t.get("open"))
    await DB.put_sync_state_async(aid, {
        "status": "LIVE",
        "is_stale": False,
        "last_sync_success": now_utc,
        "last_error": None,
        "consecutive_failures": 0,
        "circuit_open": False,
        "total_fills_today": today_fills_cnt,
        "total_trades_today": today_trades_cnt,
    })
    await DB.put_token_async(aid, {
        "status": "Linked",
        "last_sync_at": now_utc,
        "sync_message": f"ok · {today_fills_cnt} fills today · {len(built)} trades active/rebuilt",
    })

    # Continuous rule evaluation & persistent violation logging for this account (Req 7.5, 7.6)
    await evaluate_and_record_violations_async(now, account_id=aid)

    # Broadcast updates to dashboard websockets
    asyncio.create_task(WS_HUB.broadcast({
        "type": "trades_updated",
        "account": aid,
        "last_sync_at": now.isoformat(timespec="seconds"),
    }))

    return f"ok · {today_fills_cnt} fills today · {len(built)} trades rebuilt"


async def poll_all_async(reason: str = "schedule", force: bool = False) -> dict:
    """Executes asynchronous concurrent polling across all connected accounts using ConnectionManager."""
    now = now_ist()
    if not force and now.hour >= 21:
        return {"status": "locked · 9:00 PM IST cutoff (no Zebu fetch until 12:00 AM IST)"}
    accounts = await DB.get_all_accounts_async()
    results = {}

    async def _sync_one(acc_dict):
        async def _sync_single(a=acc_dict):
            return await poll_account_async(a, now, reconcile_today=(reason == "manual"), force=force)
        res = await CONN_MGR.sync_account_bounded(acc_dict, _sync_single)
        return acc_dict["id"], res

    tasks = [
        _sync_one(acc)
        for acc in accounts
        if acc.get("broker", "Zebu") == "Zebu" and acc.get("zebu_uid")
    ]
    if tasks:
        synced_results = await asyncio.gather(*tasks, return_exceptions=True)
        for item in synced_results:
            if isinstance(item, tuple):
                results[item[0]] = item[1]
            elif isinstance(item, Exception):
                log.error(f"Error during parallel poll: {item}")

    await DB._put_status("poll", {"last": now.isoformat(timespec="seconds"), "reason": reason, "results": results})
    await notify_expired_async(now, results)
    return results


# ---------------- End-of-Day Finalization & Midnight Archiving ----------------

async def finalize_eod_async(now: Optional[datetime] = None, target_date: Optional[str] = None) -> Dict[str, Any]:
    """Performs End-of-Day (after 03:30 PM IST) final synchronization, reconciliation, and permanent finalization.

    Idempotent: running multiple times never creates duplicate trades or duplicate P&L records,
    and never overwrites already finalized historical records.
    """
    now = now or now_ist()
    day_str = target_date or now.date().isoformat()
    now_utc = datetime.now(timezone.utc)
    accounts = await DB.get_all_accounts_async()
    finalized_count = 0
    pending_count = 0
    account_reports = {}

    for acc in accounts:
        aid = acc["id"]
        tid = acc.get("trader") or aid
        rep_id = f"{aid}|{day_str}"

        # Check if already finalized
        existing_reps = await DB.get_daily_reports_async(account_id=aid)
        existing_for_day = next((r for r in existing_reps if r["account"] == aid and r["date"] == day_str), None)
        if existing_for_day and existing_for_day.get("status") in ("FINALIZED", "ARCHIVED"):
            account_reports[aid] = existing_for_day["status"]
            finalized_count += 1
            continue

        # 1. Perform final synchronization if account is a linked Zebu account, target_date is today, and before 9:00 PM IST cutoff
        sync_ok = True
        sync_note = "verified_from_database"
        tok = await token_for_account_async(aid)
        if acc.get("broker", "Zebu") == "Zebu" and acc.get("zebu_uid") and tok and day_str == now.date().isoformat() and (now.hour < 23 or (now.hour == 23 and now.minute <= 59)):
            try:
                sync_res = await poll_account_async(acc, now)
                sync_note = f"zebu_eod_sync: {sync_res}"
            except Exception as e:
                sync_ok = False
                sync_note = f"EOD broker sync failed: {e}"
                log.warning(f"EOD finalization sync failed for {aid} on {day_str}: {e}")

        # 2. Check for incomplete or pending orders if syncing today
        orders = await DB.get_orders_async(account_id=aid)
        day_orders = [o for o in orders if (o.get("order_time") or "").startswith(day_str)]
        pending_orders = [o for o in day_orders if o.get("status") in ("OPEN", "TRIGGER PENDING", "PENDING")]

        if not sync_ok:
            # Req 2.9: If final broker data is unavailable, do not finalize incomplete information as accurate.
            # Mark report as PENDING_RECONCILIATION and retry safely.
            await DB.put_daily_report_async(rep_id, {
                "account": aid,
                "trader": tid,
                "date": day_str,
                "status": "PENDING_RECONCILIATION",
                "source_info": "zebu_eod_reconciliation",
                "reconciliation_notes": sync_note,
            })
            pending_count += 1
            account_reports[aid] = "PENDING_RECONCILIATION"
            continue

        # 3. Reconcile all trades for this account and trading date
        all_trades = await DB._all_trades()
        acc_trades = [t for t in all_trades if t.get("account") == aid]

        # Closed trades whose exitDate is day_str (or date == day_str if exitDate missing)
        closed_today = [
            t for t in acc_trades
            if not t.get("open") and ((t.get("exitDate") or t.get("date")) == day_str)
        ]
        # Open positions still open at EOD that were entered on or before day_str
        open_eod = [
            t for t in acc_trades
            if t.get("open") and (t.get("date") or "") <= day_str
        ]
        # Identify partially closed trades (closed legs that share parent_trade_id with an open leg or multiple exit legs)
        open_parents = {t.get("parent_trade_id") or t["id"] for t in open_eod}
        partial_closed = [t for t in closed_today if (t.get("parent_trade_id") in open_parents) or ("-X-" in t["id"])]

        # 4. Lock all closed trades for day_str as finalized (Req 2.6, 2.7)
        realized_dec = Decimal("0")
        charges_dec = Decimal("0")
        net_dec = Decimal("0")
        wins = 0
        losses = 0
        finalized_trade_details = []

        for ct in closed_today:
            g_val = engine._dec(engine.gross_pnl(ct), Decimal("0"))
            c_val = engine._dec(ct.get("charges"), Decimal("0"))
            n_val = engine._q2(g_val - c_val)
            realized_dec += g_val
            charges_dec += c_val
            net_dec += n_val
            if g_val > Decimal("0"):
                wins += 1
            else:
                losses += 1

            ct["realized_pnl"] = float(engine._q2(g_val))
            ct["pnl"] = float(engine._q2(g_val))
            ct["net_pnl"] = float(n_val)
            ct["is_finalized"] = True
            ct["finalized_at"] = now_utc
            await DB._put_trade(ct["id"], ct, allow_overwrite_finalized=True)

            finalized_trade_details.append({
                "id": ct["id"],
                "parent_trade_id": ct.get("parent_trade_id") or ct["id"],
                "account": aid,
                "trader": tid,
                "date": ct.get("date"),
                "time": ct.get("time"),
                "exitDate": ct.get("exitDate") or ct.get("date"),
                "exitTime": ct.get("exitTime"),
                "symbol": ct.get("symbol"),
                "tsym": ct.get("tsym"),
                "strike": ct.get("strike"),
                "opt": ct.get("opt"),
                "side": ct.get("side"),
                "lots": ct.get("lots"),
                "lotSize": ct.get("lotSize"),
                "qty": ct.get("qty"),
                "entry": ct.get("entry"),
                "exit": ct.get("exit"),
                "realized_pnl": float(engine._q2(g_val)),
                "charges": float(engine._q2(c_val)),
                "net_pnl": float(n_val),
                "product": ct.get("product"),
                "source": ct.get("source"),
            })

        unrealized_dec = sum(
            (engine._dec(t.get("pnl"), Decimal("0")) for t in open_eod if t.get("pnl") is not None),
            Decimal("0"),
        )

        notes = sync_note
        if pending_orders:
            notes += f" | {len(pending_orders)} pending orders noted at close"

        await DB.put_daily_report_async(
            rep_id,
            {
                "account": aid,
                "trader": tid,
                "date": day_str,
                "status": "FINALIZED",
                "realized_pnl": float(engine._q2(realized_dec)),
                "unrealized_pnl": float(engine._q2(unrealized_dec)),
                "charges": float(engine._q2(charges_dec)),
                "net_pnl": float(engine._q2(net_dec)),
                "total_trades": len(closed_today) + len(open_eod),
                "closed_trades": len(closed_today),
                "open_trades": len(open_eod),
                "partially_closed_trades": len(partial_closed),
                "winning_trades": wins,
                "losing_trades": losses,
                "finalized_at": now_utc,
                "source_info": "zebu_eod_reconciliation",
                "reconciliation_notes": notes,
                "trade_details": finalized_trade_details,
            },
            allow_overwrite_finalized=False,
        )
        finalized_count += 1
        account_reports[aid] = "FINALIZED"

    log.info(f"EOD Finalization complete for {day_str}: {finalized_count} finalized, {pending_count} pending reconciliation")
    return {
        "date": day_str,
        "finalized_accounts": finalized_count,
        "pending_accounts": pending_count,
        "accounts": account_reports,
    }


async def midnight_archive_async(now: Optional[datetime] = None) -> Dict[str, Any]:
    """At/after 12:00 AM IST:
    1. Identifies all closed trades belonging to previous trading days (< today_str).
    2. Finalizes any past trading day that missed EOD finalization (e.g. server slept/restarted).
    3. Marks previous days' closed trades as archived (`is_archived = True`) so they are removed from the active Today Trader Report while permanently preserved in the database and Daily P&L Calendar.
    4. Keeps overnight open positions (`is_open == True`) active and unarchived for the new trading day.
    """
    now = now or now_ist()
    today_str = now.date().isoformat()
    now_utc = datetime.now(timezone.utc)

    # Query ONLY unarchived closed past trades (avoids loading entire trades history into RAM on every startup)
    async with AsyncSessionLocal() as session:
        unarchived_stmt = select(Trade).where(
            Trade.is_open == False,  # noqa: E712
            or_(Trade.is_archived == False, Trade.is_archived.is_(None)),  # noqa: E712
            or_(
                Trade.exit_date < today_str,
                and_(Trade.exit_date.is_(None), Trade.trade_date < today_str),
            ),
        )
        unarchived_rows = (await session.execute(unarchived_stmt)).scalars().all()
        past_dates = sorted({
            (tr.exit_date or tr.trade_date)
            for tr in unarchived_rows
            if (tr.exit_date or tr.trade_date) and (tr.exit_date or tr.trade_date) < today_str
        })
        active_overnight_count = int(
            (await session.execute(select(func.count()).select_from(Trade).where(Trade.is_open == True))).scalar() or 0  # noqa: E712
        )

    # Ensure every past trading date with unarchived trades has a finalized daily report before archiving
    for d_str in past_dates:
        await finalize_eod_async(now=now, target_date=d_str)

    archived_trades_count = 0

    async with AsyncSessionLocal() as session:
        if past_dates:
            unarchived_stmt2 = select(Trade).where(
                Trade.is_open == False,  # noqa: E712
                or_(Trade.is_archived == False, Trade.is_archived.is_(None)),  # noqa: E712
                or_(
                    Trade.exit_date < today_str,
                    and_(Trade.exit_date.is_(None), Trade.trade_date < today_str),
                ),
            )
            rows = (await session.execute(unarchived_stmt2)).scalars().all()
            for tr in rows:
                if not getattr(tr, "is_finalized", False):
                    tr.is_finalized = True
                    tr.finalized_at = now_utc
                tr.is_archived = True
                tr.archived_at = now_utc
                archived_trades_count += 1

        # Transition finalized DailyAccountReport rows for dates < today_str to ARCHIVED
        rep_stmt = select(DailyAccountReport).where(
            DailyAccountReport.trade_date < today_str,
            DailyAccountReport.status == "FINALIZED",
        )
        rep_rows = (await session.execute(rep_stmt)).scalars().all()
        for rep in rep_rows:
            rep.status = "ARCHIVED"
            rep.archived_at = now_utc

        await session.commit()

    # Update historical rule violations from past days to HISTORICAL status
    async with AsyncSessionLocal() as session:
        alt_stmt = select(Alert).where(
            Alert.trade_date.isnot(None),
            Alert.trade_date < today_str,
            Alert.violation_status == "ACTIVE",
        )
        alt_rows = (await session.execute(alt_stmt)).scalars().all()
        for alt in alt_rows:
            alt.violation_status = "HISTORICAL"
        await session.commit()

    log.info(
        f"Midnight archiving completed for dates < {today_str}: "
        f"{archived_trades_count} closed trades archived, {active_overnight_count} overnight open positions retained active."
    )
    return {
        "today": today_str,
        "archived_trades": archived_trades_count,
        "active_overnight_positions": active_overnight_count,
        "processed_dates": past_dates,
    }


async def reconcile_daily_calendar_async(account_id: Optional[str] = None) -> Dict[str, Any]:
    """Audits and verifies that DailyAccountReport totals match underlying finalized closed trades (Req 6.10, 6.14)."""
    all_trades = await DB._all_trades()
    reports = await DB.get_daily_reports_async(account_id=account_id)
    mismatches = []
    verified_days = 0

    for rep in reports:
        if rep["status"] not in ("FINALIZED", "ARCHIVED"):
            continue
        aid = rep["account"]
        d_str = rep["date"]
        day_closed = [
            t for t in all_trades
            if t.get("account") == aid and not t.get("open") and (t.get("exitDate") or t.get("date")) == d_str
        ]
        calc_realized = float(engine._q2(sum((engine._dec(engine.gross_pnl(t)) for t in day_closed), Decimal("0"))))
        calc_charges = float(engine._q2(sum((engine._dec(t.get("charges")) for t in day_closed), Decimal("0"))))
        calc_net = float(engine._q2(Decimal(str(calc_realized)) - Decimal(str(calc_charges))))

        if abs(calc_realized - rep["realized_pnl"]) > 0.01 or abs(calc_net - rep["net_pnl"]) > 0.01 or len(day_closed) != rep["closed_trades"]:
            mismatches.append({
                "account": aid,
                "date": d_str,
                "report_realized_pnl": rep["realized_pnl"],
                "trades_realized_pnl": calc_realized,
                "report_net_pnl": rep["net_pnl"],
                "trades_net_pnl": calc_net,
                "report_closed_trades": rep["closed_trades"],
                "actual_closed_trades": len(day_closed),
            })
        else:
            verified_days += 1

    return {
        "ok": len(mismatches) == 0,
        "verified_days": verified_days,
        "mismatches": mismatches,
    }


# ---------------- Rule Evaluation & Alerting ----------------

async def all_flags_async() -> Dict[str, List[dict]]:
    rules_map = await get_rules_map_async()
    trades = await DB._all_trades()
    today_str = now_ist().date().isoformat()
    return engine.check_trades(trades, rules_map, today_str=today_str)


async def get_rules_map_async() -> Dict[str, dict]:
    all_rules = await DB._all_rules()
    res = {r["trader"]: {**engine.DEFAULT_RULES, **r["rules"]} for r in all_rules}
    for r in all_rules:
        if r.get("account") and r["account"] not in res:
            res[r["account"]] = {**engine.DEFAULT_RULES, **r["rules"]}
    accounts = await DB.get_all_accounts_async()
    for acc in accounts:
        aid = acc["id"]
        uid = acc.get("zebu_uid")
        tid = acc.get("trader")
        # If an account has no specific rule row yet, inherit from its assigned trader or DEFAULT_RULES
        base_r = res.get(aid) or (res.get(uid) if uid else None) or (res.get(tid) if tid else None) or engine.DEFAULT_RULES
        if aid not in res:
            res[aid] = {**engine.DEFAULT_RULES, **base_r}
        if uid and uid not in res:
            res[uid] = {**engine.DEFAULT_RULES, **base_r}
    return res


async def evaluate_and_record_violations_async(
    now: datetime,
    account_id: Optional[str] = None,
    include_historical: bool = False,
):
    """Evaluates rules across active trades (or full history on import), persists structured Red Flags in DB, and dispatches alerts."""
    t0 = time.perf_counter()
    today = now.date().isoformat()
    s = (await DB._get_setting("main")) or {}
    alerts_cfg = s.get("alerts") or DEFAULT_SETTINGS["alerts"]

    all_trades = await DB._all_trades(
        from_date=None if include_historical else today,
        account_id=account_id,
    )
    trades_by_id = {t["id"]: t for t in all_trades}

    all_traders = await DB._all_traders()
    traders_by_id = {t["id"]: t for t in all_traders}
    rules_map = await get_rules_map_async()

    flags_dict = await asyncio.to_thread(engine.check_trades, all_trades, rules_map, today_str=today)

    for tid, fl in flags_dict.items():
        t = trades_by_id.get(tid)
        if not t:
            continue
        for f in fl:
            dedup_key = f"VIOL|{t.get('account')}|{tid}|{f['rule']}"
            v_status = f.get("status") or ("HISTORICAL" if t["date"] < today and not t.get("open") else "ACTIVE")
            name = traders_by_id.get(t.get("trader"), {}).get("name") or t.get("account") or t.get("trader")
            explanation = f"{f['did']} (Rule condition: {f.get('condition', f['rule'])})"

            await DB.upsert_rule_violation_async(dedup_key, {
                "account_id": t.get("account"),
                "trader_id": t.get("trader"),
                "trade_id": tid,
                "order_id": t.get("entry_order_id"),
                "trade_date": t.get("date"),
                "trade_time": t.get("time"),
                "rule_name": f["rule"],
                "configured_condition": f.get("condition", f["rule"]),
                "observed_value": f.get("observed", f["did"]),
                "explanation": f["did"],
                "violation_status": v_status,
                "severity": f["level"],
                "title": f"🚩 {f['rule']} · {name}",
                "message": explanation,
            })

            # External notification (Telegram/SMTP + PostgreSQL Outbox for Resend Email & Meta WhatsApp) for today's High severity flags
            if alerts_cfg.get("onHigh") and t["date"] == today and f["level"] == "High":
                sent_key = f"{tid}|{f['rule']}"
                inst_label = f"{t.get('symbol') or ''} {t.get('strike') or ''} {t.get('opt') or ''}".strip()
                # Queue independent Resend Email + Meta WhatsApp jobs (strictly deduplicated by flag_key)
                await NOTIF.enqueue_high_flag_alert(
                    flag_key=f"{t.get('account')}|{tid}|{f['rule']}",
                    trading_date=today,
                    alerts_cfg=alerts_cfg,
                    payload={
                        "trader_name": name,
                        "trader_id": t.get("trader") or "",
                        "account_id": t.get("account") or "",
                        "instrument": inst_label or str(t.get("tsym") or "—"),
                        "severity": f["level"],
                        "rule_violated": f["rule"],
                        "detection_time": f"{t.get('date')} {t.get('time')} IST",
                        "observed_value": f.get("observed") or f["did"],
                        "allowed_value": f.get("condition") or f["rule"],
                        "explanation": f["did"],
                        "dashboard_url": f"{CFG.FRONTEND_URL.rstrip('/')}/#flags",
                    },
                )
                if not await DB._get_sent_flag(sent_key):
                    text_msg = (
                        f"🚩 Red flag · {name} · {t['time']}\nRule: {f['rule']}\nWhat he did: {f['did']}\n"
                        f"{t['symbol']} {t.get('strike') or 0:g} {t.get('opt') or ''} · {t['lots']:g} lots · {t['account']}"
                    )
                    await ALERT.send_async(
                        text=text_msg,
                        settings_alerts=alerts_cfg,
                        dedup_key=sent_key,
                        severity="High",
                        metadata={
                            "account_id": t["account"],
                            "trader_id": t["trader"],
                            "trade_id": tid,
                            "rule_name": f["rule"],
                        },
                    )

    METRICS.record_risk_latency((time.perf_counter() - t0) * 1000)


async def notify_expired_async(now: datetime, res: dict):
    today = now.date().isoformat()
    s = (await DB._get_setting("main")) or {}
    alerts_cfg = s.get("alerts") or DEFAULT_SETTINGS["alerts"]
    for acc_id, r in res.items():
        if r == "expired":
            key = f"expired|{acc_id}|{today}"
            if not await DB._get_sent_flag(key):
                await ALERT.send_async(
                    f"⚠️ Zebu login expired for {acc_id}. Open the dashboard → Trader profiles → Link Zebu login.\n{CFG.PUBLIC_URL}",
                    settings_alerts=alerts_cfg,
                    dedup_key=key,
                    severity="High",
                    metadata={"account_id": acc_id},
                )


async def build_daily_report_data_async(trading_date: str) -> Dict[str, Any]:
    """Assemble consolidated daily trading report from existing TTS DB & live read-only Zebu data.
    Never invents unavailable values; clearly marks PROVISIONAL if final broker sync is incomplete.
    """
    all_trades, all_traders, all_accounts, daily_reps, sync_states, positions = await asyncio.gather(
        DB._all_trades(),
        DB._all_traders(),
        DB.get_all_accounts_async(),
        DB.get_daily_reports_async(),
        DB.get_all_sync_states_async(),
        DB.get_positions_async(),
    )
    rules_map = await get_rules_map_async()
    flags_dict = engine.check_trades(all_trades, rules_map, today_str=trading_date)
    traders_by_id = {t["id"]: t for t in all_traders}
    accounts_by_id = {a["id"]: a for a in all_accounts}

    # Filter trades belonging to `trading_date` (exited on trading_date or entered on trading_date / currently open)
    day_trades = [
        t for t in all_trades
        if (not t.get("open") and (t.get("exitDate") or t.get("date")) == trading_date)
        or (t.get("open") and (t.get("date") or "") <= trading_date)
    ]

    # Check EOD finalization / sync completeness
    day_reps = [r for r in daily_reps if r.get("date") == trading_date]
    pending_reps = [r for r in day_reps if r.get("status") == "PENDING_RECONCILIATION"]
    stale_accs = [aid for aid, st in (sync_states or {}).items() if st.get("is_stale") or st.get("status") in ("REAUTH_REQUIRED", "ERROR")]
    zebu_accs = [a for a in all_accounts if (a.get("broker") or "Zebu") == "Zebu"]
    finalized_aids = {r.get("account") for r in day_reps if r.get("status") in ("FINALIZED", "ARCHIVED")}

    report_status = "FINAL"
    sync_notes: List[str] = []
    if pending_reps:
        report_status = "PROVISIONAL"
        sync_notes.append(f"{len(pending_reps)} account(s) pending EOD reconciliation")
    if stale_accs:
        report_status = "PROVISIONAL"
        sync_notes.append(f"Stale/incomplete sync on: {', '.join(stale_accs[:5])}")
    if zebu_accs and not finalized_aids:
        report_status = "PROVISIONAL"
        sync_notes.append("EOD finalization not yet completed for this trading date")

    # Fetch live funds summary (best-effort read-only; unavailable if no linked accounts or broker offline)
    funds_by_acc: Dict[str, Dict[str, Optional[float]]] = {}
    total_avail: Optional[float] = None
    total_util: Optional[float] = None
    funds_note = "Zebu Limits API"
    try:
        funds_res = await _fetch_overview_funds_summary_async(all_accounts, "daily_report")
        if funds_res.get("available_funds") is not None:
            total_avail = float(funds_res["available_funds"])
        if funds_res.get("utilized_funds") is not None:
            total_util = float(funds_res["utilized_funds"])
        if funds_res.get("status") != "LIVE":
            funds_note = f"Funds status: {funds_res.get('status')} ({funds_res.get('error') or 'partial/unavailable'})"
        for fa in (funds_res.get("accounts") or []):
            if fa.get("ok"):
                funds_by_acc[fa["account_id"]] = {
                    "available": float(fa["available_funds"]),
                    "utilized": float(fa["utilized_funds"]),
                }
    except Exception as e:
        funds_note = f"Limits unavailable: {str(e)[:120]}"

    # Per-account Realized P&L & Unrealized MTM (using finalized DailyAccountReport when present, else trades/positions)
    rep_by_acc = {r["account"]: r for r in day_reps if r.get("account")}
    acc_financials: List[Dict[str, Any]] = []
    tot_realized = Decimal("0")
    tot_unrealized = Decimal("0")

    for acc in all_accounts:
        aid = acc["id"]
        rep = rep_by_acc.get(aid)
        if rep and rep.get("status") in ("FINALIZED", "ARCHIVED"):
            rp_d = engine._dec(rep.get("realized_pnl"), Decimal("0"))
            ur_d = engine._dec(rep.get("unrealized_pnl"), Decimal("0"))
            acc_st = rep.get("status")
        else:
            acc_day_tr = [t for t in day_trades if t.get("account") == aid]
            rp_d = sum((engine._dec(engine.gross_pnl(t), Decimal("0")) for t in acc_day_tr if not t.get("open")), Decimal("0"))
            ur_d = sum((engine._dec(t.get("pnl"), Decimal("0")) for t in acc_day_tr if t.get("open") and t.get("pnl") is not None), Decimal("0"))
            acc_st = (sync_states.get(aid) or {}).get("status") or "LIVE"
        tot_realized += rp_d
        tot_unrealized += ur_d
        fa = funds_by_acc.get(aid) or {}
        acc_financials.append({
            "account_id": aid,
            "account_name": acc.get("name") or aid,
            "zebu_uid": acc.get("zebu_uid") or "—",
            "available_funds": fa.get("available"),
            "utilized_funds": fa.get("utilized"),
            "realized_pnl": float(engine._q2(rp_d)),
            "unrealized_mtm": float(engine._q2(ur_d)),
            "status": acc_st,
        })

    # Per-trader performance
    trader_perf: List[Dict[str, Any]] = []
    active_traders = 0
    for tr in all_traders:
        tid = tr["id"]
        tr_accs = [a["id"] for a in all_accounts if a.get("trader") == tid or a["id"] == tid]
        tr_day = [t for t in day_trades if t.get("trader") == tid or t.get("account") in tr_accs]
        if tr_day or tr_accs:
            active_traders += 1
        rp_t = sum((engine._dec(engine.gross_pnl(t), Decimal("0")) for t in tr_day if not t.get("open")), Decimal("0"))
        ur_t = sum((engine._dec(t.get("pnl"), Decimal("0")) for t in tr_day if t.get("open") and t.get("pnl") is not None), Decimal("0"))
        clean_t = sum(1 for t in tr_day if not flags_dict.get(t["id"]))
        rf_t = round(clean_t / len(tr_day) * 100.0, 1) if tr_day else None
        trader_perf.append({
            "trader_name": tr.get("name") or tid,
            "trader_id": tid,
            "broker_account": ", ".join(tr_accs) if tr_accs else "—",
            "realized_pnl": float(engine._q2(rp_t)),
            "unrealized_mtm": float(engine._q2(ur_t)),
            "total_pnl": float(engine._q2(rp_t + ur_t)),
            "trade_count": len(tr_day),
            "rule_follow_pct": rf_t,
        })

    # Trade details & Red flag details for trading_date
    trade_details: List[Dict[str, Any]] = []
    red_flags: List[Dict[str, Any]] = []
    day_trade_ids = {t["id"] for t in day_trades}
    clean_total = 0

    for t in day_trades:
        tid = t["id"]
        fl = flags_dict.get(tid) or []
        if not fl:
            clean_total += 1
        tr_name = traders_by_id.get(t.get("trader"), {}).get("name") or t.get("trader") or "—"
        inst_name = f"{t.get('symbol') or ''} {t.get('strike') or ''} {t.get('opt') or ''}".strip() or str(t.get("tsym") or "—")
        trade_details.append({
            **t,
            "trader_name": tr_name,
            "instrument_name": inst_name,
            "pnl": float(engine.gross_pnl(t)) if not t.get("open") else (float(t["pnl"]) if t.get("pnl") is not None else None),
        })
        for f in fl:
            red_flags.append({
                "trader": t.get("trader") or "—",
                "trader_name": tr_name,
                "account": t.get("account") or "—",
                "rule": f.get("rule") or "—",
                "severity": f.get("level") or "Medium",
                "instrument": inst_name,
                "detection_time": f"{t.get('date')} {t.get('time')} IST",
                "observed_value": f.get("observed") or f.get("did") or "—",
                "allowed_value": f.get("condition") or f.get("rule") or "—",
                "status": f.get("status") or "ACTIVE",
            })

    high_n = sum(1 for x in red_flags if x["severity"] == "High")
    med_n = sum(1 for x in red_flags if x["severity"] == "Medium")
    low_n = sum(1 for x in red_flags if x["severity"] == "Low")
    flagged_traders_n = len({x["trader"] for x in red_flags if x.get("trader")})
    overall_rf = round(clean_total / len(day_trades) * 100.0, 1) if day_trades else None

    return {
        "trading_date": trading_date,
        "report_status": report_status,
        "generated_ist": now_ist().strftime("%d %b %Y, %H:%M:%S IST"),
        "sync_note": "; ".join(sync_notes),
        "summary": {
            "realized_pnl": float(engine._q2(tot_realized)),
            "unrealized_mtm": float(engine._q2(tot_unrealized)),
            "overall_pnl": float(engine._q2(tot_realized + tot_unrealized)),
            "available_funds": total_avail,
            "utilized_funds": total_util,
            "funds_note": funds_note,
            "total_trades": len(day_trades),
            "active_traders": active_traders,
            "high_flags": high_n,
            "medium_flags": med_n,
            "low_flags": low_n,
            "total_flags": len(red_flags),
            "traders_with_flags": flagged_traders_n,
            "rule_follow_pct": overall_rf,
        },
        "trader_performance": trader_perf,
        "account_financials": acc_financials,
        "trade_details": trade_details,
        "red_flags": red_flags,
    }


NOTIF.set_report_data_builder(build_daily_report_data_async)


async def daily_summary_async(now: datetime):
    s = (await DB._get_setting("main")) or {}
    alerts_cfg = {**DEFAULT_SETTINGS["alerts"], **(s.get("alerts") or {})}
    today = now.date().isoformat()

    # 1. Queue Resend Email (with 6-sheet Excel report) + individual Meta WhatsApp summaries
    try:
        report_data = await build_daily_report_data_async(today)
        await NOTIF.enqueue_daily_report(
            trading_date=today,
            alerts_cfg=alerts_cfg,
            report_data=report_data,
            client_id="main",
            force=False,
        )
    except Exception as e:
        log.error("Failed to enqueue automated daily report for %s: %s", today, e, exc_info=True)

    # 2. Preserve existing Telegram / legacy summary notification intact
    flags = await all_flags_async()
    lines = [f"📊 Daily summary · {today}"]
    all_trades = await DB._all_trades()
    trades = [t for t in all_trades if (t.get("exitDate") or t.get("date")) == today and not t.get("open")]

    all_traders = await DB._all_traders()
    for tr in all_traders:
        mine = [t for t in trades if t.get("trader") == tr["id"] or t.get("account") == tr["id"]]
        if not mine:
            continue
        pnl = sum(engine.net_pnl(t) for t in mine)
        nf = sum(len(flags.get(t["id"], [])) for t in mine)
        clean = sum(1 for t in mine if not flags.get(t["id"]))
        lines.append(f"{tr['name']}: {len(mine)} trades · Net P&L ₹{pnl:,.2f} · {nf} flags · rule-follow {clean / len(mine) * 100:.0f}%")

    total = sum(engine.net_pnl(t) for t in trades)
    lines.append(f"Total: ₹{total:,.2f} · {len(trades)} trades")
    await ALERT.send_async("\n".join(lines), alerts_cfg, severity="Medium")


async def get_settings_dict() -> dict:
    s = (await DB._get_setting("main")) or {}
    merged = {**DEFAULT_SETTINGS, **s}
    merged["pass"] = {**DEFAULT_SETTINGS["pass"], **(s.get("pass") or {})}
    merged["alerts"] = {**DEFAULT_SETTINGS["alerts"], **(s.get("alerts") or {})}
    return merged


_RECONNECT_ALL_LOCK = asyncio.Lock()
_RECONNECT_ALL_STATUS: Dict[str, Any] = {"running": False, "processed": 0, "total": 0, "connected": 0, "skipped": 0, "failed": 0}


async def reconnect_all_zebu_accounts_async(reason: str = "manual", now: Optional[datetime] = None) -> Dict[str, Any]:
    """Reconnect every Zebu account one by one using saved QuickAuth credentials.
    Skips any account with missing/changed/invalid credentials without stopping the rest.
    """
    now = now or now_ist()
    today_str = now.date().isoformat()
    if reason == "scheduled_0845":
        prev_st = (await DB._get_status("morning_reconnect")) or {}
        if prev_st.get("date") == today_str:
            log.info(f"08:45 AM reconnect already completed for {today_str}; skipping duplicate run.")
            return {"ok": True, "reason": reason, "already_ran": True, "date": today_str}

    async with _RECONNECT_ALL_LOCK:
        all_accs = await DB.get_all_accounts_async()
        zebu_accs = [a for a in all_accs if (a.get("broker") or "") == "Zebu"]
        all_tok_list = await DB._all_tokens()
        tok_by_acc: Dict[str, dict] = {t["account"]: t for t in all_tok_list if t.get("account")}
        connected = 0
        skipped = 0
        failed = 0
        already_linked = 0
        results: List[Dict[str, Any]] = []
        _RECONNECT_ALL_STATUS.update({
            "running": True,
            "reason": reason,
            "processed": 0,
            "total": len(zebu_accs),
            "connected": 0,
            "synced": 0,
            "skipped": 0,
            "failed": 0,
            "already_linked": 0,
            "current": "",
        })

        synced = 0
        processed_cnt = 0
        # Pace bulk reconnect/health checks (max 3 concurrent) to avoid Zebu IP burst rate limits
        reconn_sem = asyncio.Semaphore(3)

        async def _reconnect_one(acc: dict):
            nonlocal connected, synced, skipped, failed, already_linked, processed_cnt
            aid = acc["id"]
            name = acc.get("name") or aid

            td_cur = tok_by_acc.get(aid) or {}
            cur_st_doc = (await DB.get_sync_state_async(aid)) or {}
            cur_st_val = str(cur_st_doc.get("status") or "").upper()
            cur_err_low = str(cur_st_doc.get("last_error") or "").lower()
            cur_is_stale = bool(cur_st_doc.get("is_stale", False))

            # In automatic keepalive, protect AUTH_BLOCKED accounts; in manual Reconnect All,
            # only skip accounts whose actual broker error indicates a Zebu user lockout ("blocked").
            is_zebu_locked = "blocked" in cur_err_low or "blocked" in str(td_cur.get("sync_message") or "").lower()
            if (reason != "manual" and (cur_st_val == "AUTH_BLOCKED" or td_cur.get("status") == "AUTH_BLOCKED")) or (reason == "manual" and is_zebu_locked):
                skipped += 1
                processed_cnt += 1
                results.append({"account_id": aid, "name": name, "status": "skipped_auth_blocked"})
                return

            # In automatic keepalive / morning health check, never touch manually disconnected or locked/wrong-password accounts
            if reason != "manual":
                if (
                    td_cur.get("status") == "Disconnected"
                    or (not td_cur and cur_st_val == "DISCONNECTED")
                    or any(w in cur_err_low for w in ("blocked", "invalid password", "wrong password", "invalid app key"))
                ):
                    skipped += 1
                    processed_cnt += 1
                    results.append({"account_id": aid, "name": name, "status": "skipped_protected"})
                    return

            l_state = _link_state_from_doc(td_cur)
            ws_st = CONN_MGR.get_account_state(aid).status

            # In manual Reconnect All, skip ONLY truly healthy live accounts (Linked + REAL-TIME WS + not STALE)
            # In automatic 08:45 / 5-min health check, ALWAYS verify via lightweight ClientDetails (never blindly skip overnight stale tokens!)
            if reason == "manual" and l_state == "Linked" and ws_st == "REAL-TIME" and not cur_is_stale:
                already_linked += 1
                processed_cnt += 1
                results.append({"account_id": aid, "name": name, "status": "already_linked"})
                _RECONNECT_ALL_STATUS.update({
                    "processed": processed_cnt,
                    "connected": connected,
                    "synced": synced,
                    "skipped": skipped + failed,
                    "failed": failed,
                    "already_linked": already_linked,
                })
                return

            async with reconn_sem:
                _RECONNECT_ALL_STATUS["current"] = aid
                try:
                    # 1. Automatic 08:45 AM morning check & 5-min keepalive:
                    # Always validate existing tokens with read-only ClientDetails first;
                    # NEVER calls QuickAuth if valid; recovers expired overnight tokens cleanly!
                    if reason != "manual":
                        hc = await SESSION_MGR.health_check_session(aid, recover_if_expired=True)
                        if hc == "valid":
                            already_linked += 1
                            results.append({"account_id": aid, "name": name, "status": "already_linked"})
                        elif hc == "recovered":
                            connected += 1
                            results.append({"account_id": aid, "name": name, "status": "connected", "sync": "recovered"})
                            await asyncio.sleep(0.3)
                        else:
                            skipped += 1
                            results.append({"account_id": aid, "name": name, "status": "skipped", "reason": hc})
                        return

                    # 2. Manual "Reconnect all accounts":
                    # If DB still says Linked (e.g. showing STALE or DEGRADED), validate with ClientDetails first!
                    # - If token is valid -> clears STALE & restarts WS to REAL-TIME with 0 QuickAuth calls.
                    # - If token expired -> recovers via QuickAuth (bypassing old cooldowns since user clicked Reconnect All).
                    if l_state == "Linked":
                        hc = await SESSION_MGR.health_check_session(aid, recover_if_expired=True)
                        if hc == "valid":
                            connected += 1
                            results.append({"account_id": aid, "name": name, "status": "connected", "sync": "healed_valid_session"})
                            return
                        if hc == "recovered":
                            connected += 1
                            fresh_acc = await DB.get_account_async(aid) or acc
                            sync_note = "recovered"
                            try:
                                sync_res = await asyncio.wait_for(poll_account_async(fresh_acc, now_ist(), force=True), timeout=15.0)
                                synced += 1
                                sync_note = str(sync_res)[:120]
                            except Exception as se:
                                log.warning(f"Post-reconnect sync notice for {aid}: {se}")
                            results.append({"account_id": aid, "name": name, "status": "connected", "sync": sync_note})
                            await asyncio.sleep(0.3)
                            return

                    # Force fresh QuickAuth for unlinked/expired accounts (or if health_check was blocked by prior cooldown)
                    auth_res = await SESSION_MGR.authenticate_once(aid, reason="manual", force=True)
                    if not auth_res or not auth_res.get("ok"):
                        failed += 1
                        results.append({"account_id": aid, "name": name, "status": "skipped", "reason": "Auth returned not ok"})
                        return

                    connected += 1
                    fresh_acc = await DB.get_account_async(aid) or acc
                    sync_note = "connected"
                    try:
                        sync_res = await asyncio.wait_for(poll_account_async(fresh_acc, now_ist(), force=True), timeout=15.0)
                        synced += 1
                        sync_note = str(sync_res)[:120]
                    except Exception as se:
                        log.warning(f"Post-reconnect sync notice for {aid}: {se}")
                    results.append({"account_id": aid, "name": name, "status": "connected", "sync": sync_note})
                    await asyncio.sleep(0.3)
                except Exception as e:
                    failed += 1
                    err_msg = str(e)[:180]
                    log.warning(f"Reconnect-all skipped {aid} ({name}): {err_msg}")
                    results.append({"account_id": aid, "name": name, "status": "skipped", "reason": err_msg})
                finally:
                    processed_cnt += 1
                    _RECONNECT_ALL_STATUS.update({
                        "processed": processed_cnt,
                        "connected": connected,
                        "synced": synced,
                        "skipped": skipped + failed,
                        "failed": failed,
                        "already_linked": already_linked,
                    })

        await asyncio.gather(*[_reconnect_one(a) for a in zebu_accs])

        summary = {
            "ok": True,
            "running": False,
            "reason": reason,
            "date": today_str,
            "at": now.strftime("%Y-%m-%d %H:%M:%S IST"),
            "processed": len(zebu_accs),
            "total": len(zebu_accs),
            "connected": connected,
            "synced": synced,
            "already_linked": already_linked,
            "skipped": skipped + failed,
            "failed": failed,
            "results": results,
        }
        _RECONNECT_ALL_STATUS.update(summary)
        if reason == "scheduled_0845":
            await DB._put_status("morning_reconnect", {"date": today_str, "at": summary["at"], "connected": connected, "skipped": skipped + failed, "total": len(zebu_accs)})

        # Invalidate & refresh Overview funds cache in background
        _FUNDS_CACHE.clear()
        _FUNDS_CACHE_MONO.clear()
        try:
            asyncio.create_task(_fetch_overview_funds_summary_async(all_accs, "admin"))
        except Exception:
            pass
        asyncio.create_task(WS_HUB.broadcast({"type": "state_updated", "entity": "accounts"}))
        log.info(f"Reconnect-all ({reason}) finished: {connected}/{len(zebu_accs)} connected, {skipped + failed} skipped.")
        return summary


SCHEDULER = MarketScheduler(
    poll_fn=lambda: poll_all_async("schedule"),
    summary_fn=daily_summary_async,
    get_settings_fn=get_settings_dict,
    finalize_eod_fn=finalize_eod_async,
    midnight_archive_fn=midnight_archive_async,
    morning_reconnect_fn=lambda dt: reconnect_all_zebu_accounts_async(reason="keepalive", now=dt),
)


# ---------------- Lifespan & App Setup ----------------
@asynccontextmanager
async def lifespan(app: FastAPI):
    # 1. Initialize DB tables and schema migrations (bounded timeout so Uvicorn always binds $PORT)
    async def _init_db_bootstrap():
        await init_models()
        admin_u = CFG.ADMIN_USER
        admin_existing = await DB.get_user_async(admin_u)
        if not admin_existing:
            await DB.put_user_async(admin_u, {"user": admin_u, "role": "admin", "pw": hash_pw(CFG.ADMIN_PASSWORD)})
        settings_existing = await DB._get_setting("main")
        if not settings_existing:
            await DB._put_setting("main", DEFAULT_SETTINGS)

    try:
        await asyncio.wait_for(_init_db_bootstrap(), timeout=25.0)
    except Exception as e:
        log.error(f"DB bootstrap warning during startup (continuing so server binds port): {e}")

    # 3. Schedule heavy startup recovery, WS streams, scheduler & notification worker in background
    # so Uvicorn becomes ready immediately and never triggers Render 502 startup timeouts.
    async def _post_startup_init():
        try:
            now_init = now_ist()
            await midnight_archive_async(now_init)
            SCHEDULER.last_midnight_check_date = now_init.date().isoformat()
        except Exception as e:
            log.error(f"Startup recovery notice in lifespan: {e}")

        if CFG.RUN_WORKER_IN_PROCESS:
            try:
                await CONN_MGR.start()
                all_accounts = await DB.get_all_accounts_async()
                await SESSION_MGR.restore_sessions_on_startup(all_accounts)
                now_s = now_ist()
                if (9, 15) <= (now_s.hour, now_s.minute) <= (15, 45):
                    asyncio.create_task(poll_all_async("startup"))
                # Pre-warm Overview Total Available / Utilized Funds cache in background so Overview loads instantly
                asyncio.create_task(_fetch_overview_funds_summary_async(all_accounts, "admin"))
            except Exception as e:
                log.error(f"Startup worker init error: {e}")

        if CFG.RUN_SCHEDULER_IN_PROCESS and not CFG.DISABLE_SCHEDULER:
            try:
                await SCHEDULER.start()
            except Exception as e:
                log.error(f"Scheduler start error: {e}")

        if CFG.RUN_NOTIFICATION_WORKER_IN_PROCESS:
            try:
                await NOTIF.start_worker()
            except Exception as e:
                log.error(f"Notification worker start error: {e}")

    bg_init_task = asyncio.create_task(_post_startup_init())

    log.info("Trader Tracking System startup complete (background workers initializing).")
    yield

    # Shutdown
    if not bg_init_task.done():
        bg_init_task.cancel()
    if CFG.RUN_NOTIFICATION_WORKER_IN_PROCESS:
        await NOTIF.stop_worker()
    if CFG.RUN_SCHEDULER_IN_PROCESS and not CFG.DISABLE_SCHEDULER:
        await SCHEDULER.stop()
    if CFG.RUN_WORKER_IN_PROCESS:
        await CONN_MGR.stop()
    await ZEBU.aclose()
    await ALERT.aclose()
    await NOTIF.aclose()
    log.info("Trader Tracking System shutdown complete.")


app = FastAPI(title="Trader Tracking System (TTS)", lifespan=lifespan)

# CORS
app.add_middleware(
    CORSMiddleware,
    allow_origins=CFG.get_cors_origins(),
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.middleware("http")
async def add_security_headers(request: Request, call_next):
    response = await call_next(request)
    response.headers["X-Content-Type-Options"] = "nosniff"
    response.headers["X-Frame-Options"] = "SAMEORIGIN"
    response.headers["X-XSS-Protection"] = "1; mode=block"
    if CFG.PUBLIC_URL.startswith("https"):
        response.headers["Strict-Transport-Security"] = "max-age=31536000; includeSubDomains"
    return response


# Rate limiter for login attempts
_login_rate_limits: Dict[str, List[float]] = {}


def check_login_rate_limit(client_ip: str):
    now = time.time()
    attempts = _login_rate_limits.setdefault(client_ip, [])
    _login_rate_limits[client_ip] = [t for t in attempts if t > now - 60]
    if len(_login_rate_limits[client_ip]) >= CFG.RATE_LIMIT_LOGIN_PER_MINUTE:
        raise HTTPException(429, "Too many login attempts. Please try again in 1 minute.")
    _login_rate_limits[client_ip].append(now)


# ---------------- Auth Dependencies ----------------
async def current_user(request: Request):
    h = request.headers.get("authorization", "")
    tok = h[7:] if h.lower().startswith("bearer ") else ""
    s = (await DB.get_session_async(tok)) if tok else None
    if not s or s.get("exp", 0) < time.time():
        raise HTTPException(401, "Please sign in")
    return s


def admin_only(user=Depends(current_user)):
    if user["role"] != "admin":
        raise HTTPException(403, "Admin only")
    return user


def _link_state_from_doc(t: Optional[dict]) -> str:
    if not t or not t.get("access_token"):
        return "Not linked"
    st = t.get("status") or "Linked"
    if st in ("Login expired", "REAUTH_REQUIRED", "Not linked", "Disconnected"):
        return st
    if t.get("expires_at") and float(t["expires_at"]) < time.time():
        return "Login expired"
    return "Linked"


async def link_state(acc: dict) -> str:
    """Returns true connection status without masking expired or disconnected sessions (Req 8.6, 8.7, 8.8)."""
    t = await DB.get_token_async(acc["id"])
    return _link_state_from_doc(t)


FIN_SUMMARY = FinancialSummaryService(
    zebu=ZEBU,
    conn_mgr=CONN_MGR,
    ws_hub=WS_HUB,
    token_resolver=token_for_account_async,
    link_state_resolver=link_state,
    position_persister=DB.replace_account_positions_snapshot_async,
    reauth_resolver=SESSION_MGR.recover_expired_session,
    session_resolver=SESSION_MGR.get_valid_session,
)


@app.get("/api/overview/financial-summary")
async def get_overview_financial_summary(
    account_id: str,
    force: int = 0,
    user=Depends(current_user),
):
    """Strictly read-only endpoint returning verified Realized P&L (rpnl) and Unrealized MTM (urmtom)
    for the exact selected account from official Zebu PositionBook + live WebSocket Touchline feed.
    """
    aid = (account_id or "").strip()
    if not aid:
        raise HTTPException(400, "account_id is required")

    acc = await DB.get_account_async(aid)
    if not acc:
        raise HTTPException(404, f"Account '{aid}' not found")

    await _assert_user_can_access_account(user, acc)
    return await FIN_SUMMARY.get_summary(
        acc=acc,
        user_id=user.get("user", "unknown"),
        force=bool(force),
        ensure_ws_cb=_ensure_account_ws_stream if CFG.RUN_WORKER_IN_PROCESS else None,
    )


@app.get("/api/overview/financial-summary/diagnostics")
async def get_overview_financial_summary_diagnostics(_=Depends(admin_only)):
    """Secure server-side diagnostics for financial summary latency, cache hit/miss, and WS status."""
    return FIN_SUMMARY.get_diagnostics()


_NOREN_OPT_RE = re.compile(
    r"^(?P<u>[A-Z0-9&]+?)(?P<d>\d{2})(?P<m>JAN|FEB|MAR|APR|MAY|JUN|JUL|AUG|SEP|OCT|NOV|DEC)(?P<y>\d{2})(?P<o>[CP])(?P<k>\d+(?:\.\d+)?)$"
)
_NOREN_FUT_RE = re.compile(
    r"^(?P<u>[A-Z0-9&]+?)(?P<d>\d{2})(?P<m>JAN|FEB|MAR|APR|MAY|JUN|JUL|AUG|SEP|OCT|NOV|DEC)(?P<y>\d{2})(?:F|FUT)$"
)


def _fmt_strike_clean(val: Any) -> str:
    if val is None or val == "":
        return ""
    try:
        f = float(val)
        if f <= 0:
            return ""
        return str(int(f)) if f == int(f) else f"{f:g}"
    except Exception:
        return str(val).strip()


def _parse_pos_instrument_and_expiry(
    tsym: str,
    exch: str,
    row_exd: Any,
    sec_info: Optional[dict],
) -> Tuple[str, Optional[str]]:
    """Resolve clean instrument label and exact YYYY-MM-DD expiry date for a PositionBook row."""
    t_up = (tsym or "").strip().upper()
    exch_u = (exch or "").strip().upper()

    # 1. Exact expiry priority: GetSecurityInfo DB/API -> PositionBook exd -> explicit DDMMMYY in Noren tsym
    exd_iso = (
        engine.normalize_expiry_date((sec_info or {}).get("exd") or (sec_info or {}).get("expiry_date"))
        or engine.normalize_expiry_date(row_exd)
    )

    m_opt = _NOREN_OPT_RE.match(t_up)
    m_fut = _NOREN_FUT_RE.match(t_up) if not m_opt else None

    if not exd_iso and (m_opt or m_fut):
        g = (m_opt or m_fut).groupdict()
        mm = engine.MONTHS.get(g["m"])
        if mm:
            try:
                exd_iso = date(2000 + int(g["y"]), mm, int(g["d"])).isoformat()
            except ValueError:
                exd_iso = None

    # 2. Clean instrument label (e.g. "NIFTY 24850 PE", "NIFTY FUT", "RELIANCE EQ")
    if m_opt:
        g = m_opt.groupdict()
        opt = "CE" if g["o"] == "C" else "PE"
        sk = _fmt_strike_clean(g["k"])
        inst_label = f"{g['u']} {sk} {opt}".strip()
    elif m_fut:
        g = m_fut.groupdict()
        inst_label = f"{g['u']} FUT"
    else:
        parsed = engine.parse_instrument(t_up) or {}
        ptype = parsed.get("type") or ""
        und = (sec_info or {}).get("underlying") or parsed.get("underlying") or t_up
        if ptype == "OPT":
            sk = _fmt_strike_clean(parsed.get("strike"))
            inst_label = f"{und} {sk} {parsed.get('opt') or ''}".strip()
        elif ptype == "FUT":
            inst_label = f"{und} FUT"
        elif ptype == "EQ" or exch_u in ("NSE", "BSE"):
            inst_label = f"{und} EQ"
        else:
            s_opt = str((sec_info or {}).get("opt_type") or "").upper()
            s_sk = _fmt_strike_clean((sec_info or {}).get("strike"))
            s_it = str((sec_info or {}).get("instrument_type") or "").upper()
            if s_opt in ("CE", "PE") and s_sk:
                inst_label = f"{und} {s_sk} {s_opt}"
            elif "FUT" in s_it:
                inst_label = f"{und} FUT"
            elif s_it == "EQ":
                inst_label = f"{und} EQ"
            else:
                inst_label = und or t_up

    return inst_label, exd_iso


def _to_dec_opt(val: Any) -> Optional[Decimal]:
    if val is None or val == "":
        return None
    try:
        d = Decimal(str(val).strip())
        return d if d.is_finite() else None
    except Exception:
        return None


def _build_position_breakdown_item(
    row: dict,
    kind: str,
    acc_id: str,
    acc_name: str,
    sec_info_map: Dict[Tuple[str, str], Dict[str, Any]],
) -> dict:
    """Build a single normalized position row for the Overview Realized P&L / Unrealized MTM modal."""
    exch = str(row.get("exch") or "NFO").strip().upper()
    token = str(row.get("token") or "").strip()
    tsym = str(row.get("tsym") or "").strip()
    prd = str(row.get("prd") or row.get("product") or "").strip().upper()

    sec_info = sec_info_map.get((exch, token)) if token else None
    inst_label, exd_iso = _parse_pos_instrument_and_expiry(tsym, exch, row.get("exd"), sec_info)

    netqty = _to_dec_opt(row.get("netqty")) or Decimal("0")
    daybuyqty = _to_dec_opt(row.get("daybuyqty")) or Decimal("0")
    daysellqty = _to_dec_opt(row.get("daysellqty")) or Decimal("0")
    cfbuyqty = _to_dec_opt(row.get("cfbuyqty")) or Decimal("0")
    cfsellqty = _to_dec_opt(row.get("cfsellqty")) or Decimal("0")
    tot_buy_q = cfbuyqty + daybuyqty
    tot_sell_q = cfsellqty + daysellqty
    booked_qty = min(tot_buy_q, tot_sell_q)

    netavgprc = _to_dec_opt(row.get("netavgprc"))
    netupldprc = _to_dec_opt(row.get("netupldprc"))
    upldprc = _to_dec_opt(row.get("upldprc"))
    buy_avg = (
        _to_dec_opt(row.get("totbuyavgprc"))
        or _to_dec_opt(row.get("daybuyavgprc"))
        or _to_dec_opt(row.get("cfbuyavgprc"))
        or (upldprc if cfbuyqty > Decimal("0") else None)
    )
    sell_avg = (
        _to_dec_opt(row.get("totsellavgprc"))
        or _to_dec_opt(row.get("daysellavgprc"))
        or _to_dec_opt(row.get("cfsellavgprc"))
        or (upldprc if cfsellqty > Decimal("0") else None)
    )

    if netqty != Decimal("0"):
        act_avg = netavgprc if (netavgprc is not None and netavgprc != Decimal("0")) else (
            netupldprc or upldprc or (buy_avg if netqty > 0 else sell_avg) or Decimal("0")
        )
    else:
        act_avg = (
            netavgprc if (netavgprc is not None and netavgprc != Decimal("0"))
            else (buy_avg or sell_avg or upldprc or Decimal("0"))
        )

    lp = _to_dec_opt(row.get("lp"))
    booked_pnl = _to_dec_opt(row.get("booked_pnl"))
    open_mtm = _to_dec_opt(row.get("open_mtm"))
    if booked_pnl is None or open_mtm is None:
        r_bk, r_om = compute_mynt_position_row_pnl(row)
        if booked_pnl is None:
            booked_pnl = r_bk if r_bk is not None else (_to_dec_opt(row.get("rpnl")) or Decimal("0"))
        if open_mtm is None:
            open_mtm = r_om if r_om is not None else (_to_dec_opt(row.get("urmtom")) or Decimal("0"))

    qty_display = netqty if kind == "unrealized" else (booked_qty if booked_qty > 0 else netqty)
    pnl_val = open_mtm if kind == "unrealized" else booked_pnl

    # Points = (sell - buy) ONLY for closed positions (netqty == 0) when both sell & buy averages are known
    points_dec: Optional[Decimal] = None
    if (
        netqty == Decimal("0")
        and sell_avg is not None
        and buy_avg is not None
        and sell_avg > Decimal("0")
        and buy_avg > Decimal("0")
    ):
        points_dec = engine._q2(sell_avg - buy_avg)

    return {
        "account_id": acc_id,
        "account_name": acc_name,
        "position_name": tsym,
        "exch": exch,
        "prd": prd,
        "token": token,
        "instrument": inst_label,
        "expiry": exd_iso,
        "qty": float(qty_display),
        "netqty": float(netqty),
        "booked_qty": float(booked_qty),
        "act_avg": float(engine._q2(act_avg)) if act_avg is not None else 0.0,
        "buy_avg": float(engine._q2(buy_avg)) if buy_avg is not None else None,
        "sell_avg": float(engine._q2(sell_avg)) if sell_avg is not None else None,
        "points": float(points_dec) if points_dec is not None else None,
        "lp": float(engine._q2(lp)) if lp is not None else None,
        "pnl": float(engine._q2(pnl_val)),
        "booked_pnl": float(engine._q2(booked_pnl)),
        "open_mtm": float(engine._q2(open_mtm)),
        "live_feed": bool(row.get("live_feed", False)),
    }


@app.get("/api/overview/positions-breakdown")
async def get_overview_positions_breakdown(
    account_id: str,
    kind: str = "realized",
    date_str: Optional[str] = None,
    user=Depends(current_user),
):
    """Strictly read-only endpoint returning the exact positions contributing to
    Overview's Realized P&L or Unrealized MTM box for the chosen account (or __ALL__)."""
    aid = (account_id or "").strip()
    if not aid:
        raise HTTPException(400, "account_id is required")
    kind_norm = (kind or "realized").strip().lower()
    if kind_norm not in ("realized", "unrealized"):
        raise HTTPException(400, "kind must be 'realized' or 'unrealized'")

    today_ist_str = now_ist().date().isoformat()
    target_date = (date_str or today_ist_str).strip()

    # Historical date: return trades recorded on that date for the chosen account(s)
    if target_date != today_ist_str:
        all_acc = await DB.get_all_accounts_async()
        scope = await _user_allowed_scope_async(user)
        if scope is not None:
            all_acc = [a for a in all_acc if a.get("id") in scope["accounts"]]
        if aid != "__ALL__":
            acc = next((a for a in all_acc if a.get("id") == aid), None)
            if not acc:
                raise HTTPException(404, f"Account '{aid}' not found")
            target_accs = [acc]
            acc_name = acc.get("name") or aid
        else:
            target_accs = all_acc
            acc_name = "All accounts (combined)"
        allowed_ids = {a["id"] for a in target_accs}
        acc_name_map = {a["id"]: (a.get("name") or a["id"]) for a in target_accs}
        trades = await DB._all_trades(from_date=target_date, limit=5000)
        rows_out = []
        tot_pnl = Decimal("0")
        for t in trades:
            if t.get("account") not in allowed_ids:
                continue
            t_dt = t.get("exitDate") or t.get("date") or ""
            if t_dt != target_date and t.get("date") != target_date:
                continue
            is_open = bool(t.get("open"))
            if kind_norm == "unrealized" and not is_open:
                continue
            if kind_norm == "realized" and is_open:
                continue
            p_val = _to_dec_opt(t.get("pnl")) or Decimal("0")
            tot_pnl += p_val
            tsym = str(t.get("tsym") or t.get("symbol") or "").strip()
            exch = str(t.get("exch") or "NFO").strip().upper()
            inst_label, exd_iso = _parse_pos_instrument_and_expiry(tsym, exch, t.get("expiry"), None)
            qty_v = float(t.get("qty") or (float(t.get("lots") or 0) * float(t.get("lotSize") or 1)))
            if str(t.get("side") or "").upper() == "SELL" and kind_norm == "unrealized":
                qty_v = -abs(qty_v)
            h_entry = _to_dec_opt(t.get("entry"))
            h_exit = _to_dec_opt(t.get("exit"))
            h_side = str(t.get("side") or "BUY").upper()
            h_buy = h_entry if h_side == "BUY" else h_exit
            h_sell = h_exit if h_side == "BUY" else h_entry
            h_pts = (
                engine._q2(h_sell - h_buy)
                if (not is_open and h_buy is not None and h_sell is not None and h_buy > Decimal("0") and h_sell > Decimal("0"))
                else None
            )
            rows_out.append({
                "account_id": t.get("account") or "",
                "account_name": acc_name_map.get(t.get("account") or "", t.get("account") or ""),
                "position_name": tsym,
                "exch": exch,
                "prd": str(t.get("product") or "").upper(),
                "token": str(t.get("token") or ""),
                "instrument": inst_label,
                "expiry": exd_iso or engine.normalize_expiry_date(t.get("expiry")),
                "qty": qty_v,
                "netqty": qty_v if is_open else 0.0,
                "booked_qty": 0.0 if is_open else qty_v,
                "act_avg": float(t.get("entry") or 0.0),
                "buy_avg": float(engine._q2(h_buy)) if h_buy is not None else None,
                "sell_avg": float(engine._q2(h_sell)) if h_sell is not None else None,
                "points": float(h_pts) if h_pts is not None else None,
                "lp": float(t.get("exit") or 0.0),
                "pnl": float(engine._q2(p_val)),
                "booked_pnl": 0.0 if is_open else float(engine._q2(p_val)),
                "open_mtm": float(engine._q2(p_val)) if is_open else 0.0,
                "live_feed": False,
            })
        rows_out.sort(key=lambda r: abs(r["pnl"]), reverse=True)
        return {
            "account_id": aid,
            "account_name": acc_name,
            "kind": kind_norm,
            "date": target_date,
            "status": "HISTORICAL",
            "last_updated_ist": None,
            "total_pnl": float(engine._q2(tot_pnl)),
            "positions": rows_out,
        }

    # TODAY — Single Account: use exact live FIN_SUMMARY rows (matching Overview card to the paisa)
    if aid != "__ALL__":
        acc = await DB.get_account_async(aid)
        if not acc:
            raise HTTPException(404, f"Account '{aid}' not found")
        await _assert_user_can_access_account(user, acc)

        bd = await FIN_SUMMARY.get_positions_breakdown(
            acc=acc,
            user_id=user.get("user", "unknown"),
            force=False,
            ensure_ws_cb=_ensure_account_ws_stream if CFG.RUN_WORKER_IN_PROCESS else None,
        )
        summary = bd["summary"]
        raw_rows = bd["rows"]

        # Resolve exact broker expiry dates via fast in-memory/DB cache (+ GetSecurityInfo fallback)
        tok, uid = None, None
        try:
            tok = await token_for_account_async(aid)
            uid = (acc.get("zebu_uid") or "").strip().upper() or aid
        except Exception:
            pass
        sec_info_map = await resolve_instruments_security_info_async(
            tok, uid, acc.get("proxy_url") or None, [], raw_rows
        )

        acc_name = acc.get("name") or aid
        filtered: List[dict] = []
        tot_pnl = Decimal("0")
        for r in raw_rows:
            item = _build_position_breakdown_item(r, kind_norm, aid, acc_name, sec_info_map)
            if kind_norm == "unrealized":
                if item["netqty"] == 0 and item["open_mtm"] == 0:
                    continue
            else:
                has_activity = (
                    item["booked_pnl"] != 0
                    or (item["netqty"] == 0 and item["booked_qty"] > 0)
                )
                if not has_activity:
                    continue
            tot_pnl += Decimal(str(item["pnl"]))
            filtered.append(item)

        filtered.sort(key=lambda x: abs(x["pnl"]), reverse=True)
        return {
            "account_id": aid,
            "account_name": acc_name,
            "kind": kind_norm,
            "date": target_date,
            "status": summary.get("status") or "LIVE",
            "last_updated_ist": summary.get("last_feed_ist") if (kind_norm == "unrealized" and summary.get("mtm", {}).get("live_feed")) else summary.get("last_updated_ist"),
            "live_feed": bool(kind_norm == "unrealized" and summary.get("mtm", {}).get("live_feed")),
            "total_pnl": float(engine._q2(tot_pnl)),
            "positions": filtered,
        }

    # TODAY — All Accounts (combined): use exact same latest_batch + UID dedup as Overview All-Accounts card
    all_acc = await DB.get_all_accounts_async()
    scope = await _user_allowed_scope_async(user)
    if scope is not None:
        all_acc = [a for a in all_acc if a.get("id") in scope["accounts"]]

    all_positions = await DB.get_positions_async()
    today_ist_date = now_ist().date()
    today_pos_by_acc: Dict[str, List[Tuple[datetime, dict]]] = {}
    for pos in all_positions:
        p_aid = pos.get("account")
        upd_raw = pos.get("updated_at")
        if not p_aid or not upd_raw:
            continue
        try:
            upd_dt = datetime.fromisoformat(str(upd_raw).replace("Z", "+00:00"))
            if upd_dt.tzinfo is None:
                upd_dt = upd_dt.replace(tzinfo=timezone.utc)
            if upd_dt.astimezone(IST).date().isoformat() != today_ist_str:
                continue
        except Exception:
            continue
        parsed_inst = engine.parse_instrument(str(pos.get("tsym") or ""))
        if parsed_inst and parsed_inst.get("expiry") and parsed_inst["expiry"] < today_ist_date:
            continue
        today_pos_by_acc.setdefault(p_aid, []).append((upd_dt, pos))

    seen_uid_keys: set[str] = set()
    collected_rows: List[Tuple[dict, str, str]] = []
    latest_upd_dt: Optional[datetime] = None

    for a in all_acc:
        dkey = (a.get("zebu_uid") or a.get("id") or "").strip().upper()
        if dkey in seen_uid_keys:
            continue
        seen_uid_keys.add(dkey)
        p_aid = a["id"]
        items = today_pos_by_acc.get(p_aid)
        if not items:
            continue
        max_upd = max(dt for dt, _ in items)
        if latest_upd_dt is None or max_upd > latest_upd_dt:
            latest_upd_dt = max_upd
        latest_batch = [(dt, pos) for dt, pos in items if (max_upd - dt).total_seconds() <= 5.0]
        seen_pos_keys: set[str] = set()
        for dt, pos in latest_batch:
            ckey = f"{str(pos.get('exch') or 'NFO').upper()}|{str(pos.get('tsym') or '').strip()}|{str(pos.get('product') or 'MIS').upper()}"
            if ckey in seen_pos_keys:
                continue
            seen_pos_keys.add(ckey)
            raw_p = pos.get("raw_payload") if isinstance(pos.get("raw_payload"), dict) else {}
            merged = dict(raw_p)
            merged.setdefault("exch", pos.get("exch") or "NFO")
            merged.setdefault("tsym", pos.get("tsym") or "")
            merged.setdefault("prd", pos.get("product") or "")
            merged.setdefault("netqty", pos.get("net_qty") or 0)
            merged.setdefault("lp", pos.get("ltp") if pos.get("ltp") is not None else raw_p.get("lp"))
            if "rpnl" not in merged:
                merged["rpnl"] = pos.get("realized_pnl") or 0
            if "urmtom" not in merged:
                merged["urmtom"] = pos.get("unrealized_pnl") or 0
            collected_rows.append((merged, p_aid, a.get("name") or p_aid))

    sec_info_map = await resolve_instruments_security_info_async(
        None, None, None, [], [r for r, _, _ in collected_rows]
    )

    filtered_all: List[dict] = []
    tot_pnl_all = Decimal("0")
    for raw_r, p_aid, p_aname in collected_rows:
        item = _build_position_breakdown_item(raw_r, kind_norm, p_aid, p_aname, sec_info_map)
        if kind_norm == "unrealized":
            if item["netqty"] == 0 and item["open_mtm"] == 0:
                continue
        else:
            has_activity = (
                item["booked_pnl"] != 0
                or (item["netqty"] == 0 and item["booked_qty"] > 0)
            )
            if not has_activity:
                continue
        tot_pnl_all += Decimal(str(item["pnl"]))
        filtered_all.append(item)

    filtered_all.sort(key=lambda x: abs(x["pnl"]), reverse=True)
    return {
        "account_id": "__ALL__",
        "account_name": "All accounts (combined)",
        "kind": kind_norm,
        "date": target_date,
        "status": "LIVE",
        "last_updated_ist": latest_upd_dt.astimezone(IST).strftime("%d %b %Y, %H:%M:%S IST") if latest_upd_dt else None,
        "live_feed": False,
        "total_pnl": float(engine._q2(tot_pnl_all)),
        "positions": filtered_all,
    }


_FUNDS_CACHE: Dict[str, Dict[str, Any]] = {}
_FUNDS_CACHE_MONO: Dict[str, float] = {}
_FUNDS_LAST_VERIFIED: Dict[str, Dict[str, Any]] = {}
_FUNDS_INFLIGHT: Dict[str, asyncio.Task] = {}
_FUNDS_CACHE_TTL = 60.0


def _parse_limits_decimal(val: Any, required: bool = False) -> Tuple[Optional[Decimal], bool]:
    """Strictly parses a Zebu Limits numeric string into Decimal. Returns (value, is_valid)."""
    if val is None or (isinstance(val, str) and not val.strip()):
        return (None, False) if required else (Decimal("0"), True)
    if isinstance(val, bool):
        return (None, False)
    try:
        d = Decimal(str(val).strip())
        if not d.is_finite():
            return (None, False)
        return (d, True)
    except Exception:
        return (None, False)


def _compute_account_funds_from_limits(limits: Any) -> Dict[str, Any]:
    """Computes Available Funds and Utilized Funds from official Zebu Limits API response.

    Official Zebu / Noren Limits fields:
      - cash:       baseline cash margin available in ledger (required)
      - brkcollamt: pre-valued collateral margin (optional, 0 if omitted)
      - payin:      same-day pay-in credited (optional, 0 if omitted)
      - payout:     same-day payout requested (optional, 0 if omitted)
      - marginused: total margin / funds currently utilized (optional -> 0 if omitted on OK response)

    Formulas (exact Decimal):
      utilized_funds  = marginused
      available_funds = cash + brkcollamt + payin - payout - marginused
    """
    if not isinstance(limits, dict) or str(limits.get("stat", "")).strip().lower() != "ok":
        return {"ok": False, "error": "Invalid Limits response (stat != Ok)"}

    cash, ok_cash = _parse_limits_decimal(limits.get("cash"), required=True)
    brkcollamt, ok_coll = _parse_limits_decimal(limits.get("brkcollamt"), required=False)
    payin, ok_payin = _parse_limits_decimal(limits.get("payin"), required=False)
    payout, ok_payout = _parse_limits_decimal(limits.get("payout"), required=False)
    marginused, ok_mu = _parse_limits_decimal(limits.get("marginused"), required=False)

    if not (ok_cash and ok_coll and ok_payin and ok_payout and ok_mu) or cash is None:
        return {"ok": False, "error": "Missing or invalid numeric fields in Zebu Limits response"}

    utilized = engine._q2(marginused)
    available = engine._q2(cash + brkcollamt + payin - payout - marginused)
    return {
        "ok": True,
        "available_funds": available,
        "utilized_funds": utilized,
        "fields": {
            "cash": str(engine._q2(cash)),
            "brkcollamt": str(engine._q2(brkcollamt)),
            "payin": str(engine._q2(payin)),
            "payout": str(engine._q2(payout)),
            "marginused": str(utilized),
        },
    }


async def _fetch_overview_funds_summary_async(accounts: List[dict], scope_key: str) -> Dict[str, Any]:
    t0 = time.perf_counter()
    # Deduplicate by unique broker account (uid, actid) so shared accounts are fetched & counted exactly once
    unique_accounts: Dict[str, dict] = {}
    for a in accounts:
        if (a.get("broker") or "Zebu") != "Zebu" or not a.get("zebu_uid"):
            continue
        u = ZEBU._clean_uid(a.get("zebu_uid"))
        act = ZEBU._clean_uid(a.get("zebu_actid") or u)
        key = f"{u}|{act}"
        if key not in unique_accounts:
            unique_accounts[key] = a

    # Resolve tokens from 1 single batch DB query (avoids 47 concurrent DB sessions & fixes list-vs-dict bug)
    all_tok_list = await DB._all_tokens()
    tok_by_acc: Dict[str, dict] = {t["account"]: t for t in all_tok_list if t.get("account")}
    now_ts = time.time()

    linked: List[Tuple[str, dict, str, str]] = []
    reauth_candidates: List[Tuple[str, dict]] = []
    for key, a in unique_accounts.items():
        aid = a["id"]
        uid = (a.get("zebu_uid") or "").strip().upper()
        td = tok_by_acc.get(aid) or (tok_by_acc.get(uid) if uid else None)
        tok = None
        mode = "oauth"
        if td and td.get("access_token"):
            st = td.get("status") or "Linked"
            exp = td.get("expires_at")
            if st not in ("Not linked", "Disconnected", "Login expired", "REAUTH_REQUIRED", "RECONNECT_REQUIRED", "AUTH_BLOCKED") and (not exp or float(exp) >= now_ts):
                tok = td["access_token"]
                mode = (td.get("auth_mode") or "oauth").strip().lower()
                ZEBU.register_token_mode(tok, mode)
        if tok:
            linked.append((key, a, tok, mode))
        elif td and td.get("status") in ("Login expired", "REAUTH_REQUIRED", "RECONNECT_REQUIRED"):
            reauth_candidates.append((key, a))

    if reauth_candidates:
        reauth_sem = asyncio.Semaphore(5)

        async def _try_reauth(key: str, a: dict):
            async with reauth_sem:
                try:
                    rec = await asyncio.wait_for(
                        SESSION_MGR.recover_expired_session(a["id"], failed_token=None, reason="overview_funds"),
                        timeout=15.0,
                    )
                    return (key, a, rec.token, rec.auth_mode) if (rec and rec.token) else None
                except Exception:
                    return None

        reauth_res = await asyncio.gather(*[_try_reauth(k, a) for k, a in reauth_candidates])
        for item in reauth_res:
            if item is not None:
                linked.append(item)

    funds_sem = asyncio.Semaphore(20)

    async def _fetch_one(key: str, acc: dict, tok: str, mode: str):
        u = ZEBU._clean_uid(acc.get("zebu_uid"))
        act = ZEBU._clean_uid(acc.get("zebu_actid") or u)
        async with funds_sem:
            try:
                raw = await asyncio.wait_for(ZEBU.limits_async(tok, u, act, proxy=acc.get("proxy_url"), auth_mode=mode), timeout=12.0)
                parsed = _compute_account_funds_from_limits(raw)
                return key, acc, parsed
            except SessionExpired as se:
                rec = await SESSION_MGR.recover_expired_session(acc["id"], failed_token=tok, reason="overview_funds")
                if rec and rec.token:
                    try:
                        raw2 = await asyncio.wait_for(
                            ZEBU.limits_async(rec.token, u, act, proxy=acc.get("proxy_url"), auth_mode=rec.auth_mode),
                            timeout=12.0,
                        )
                        return key, acc, _compute_account_funds_from_limits(raw2)
                    except Exception as e2:
                        return key, acc, {"ok": False, "error": str(e2)[:200], "error_type": "BROKER_ERROR"}
                return key, acc, {"ok": False, "error": f"Session expired: {se}", "error_type": "SESSION_EXPIRED"}
            except Exception as e:
                return key, acc, {"ok": False, "error": str(e)[:200], "error_type": "BROKER_ERROR"}

    results = await asyncio.gather(*[_fetch_one(k, a, t, m) for k, a, t, m in linked])

    total_avail = Decimal("0")
    total_util = Decimal("0")
    succeeded = 0
    failed_accounts = []
    per_account = []

    for key, acc, res in results:
        if res.get("ok"):
            succeeded += 1
            total_avail += res["available_funds"]
            total_util += res["utilized_funds"]
            per_account.append({
                "account_id": acc["id"],
                "account_name": acc.get("name") or acc["id"],
                "broker_account": key,
                "ok": True,
                "available_funds": str(res["available_funds"]),
                "utilized_funds": str(res["utilized_funds"]),
                "fields": res.get("fields"),
            })
        else:
            err_msg = res.get("error") or "Failed to fetch Limits"
            failed_accounts.append(f"{acc.get('name') or acc['id']} ({err_msg})")
            per_account.append({
                "account_id": acc["id"],
                "account_name": acc.get("name") or acc["id"],
                "broker_account": key,
                "ok": False,
                "error": err_msg,
            })

    now_utc = datetime.now(timezone.utc)
    now_ist_str = now_utc.astimezone(IST).strftime("%d %b %Y, %H:%M:%S IST")
    base = {
        "accounts_linked": len(linked),
        "accounts_succeeded": succeeded,
        "accounts_failed": len(failed_accounts),
        "accounts": per_account,
        "last_updated_at": now_utc.isoformat(),
        "last_updated_ist": now_ist_str,
        "latency_ms": round((time.perf_counter() - t0) * 1000.0, 2),
        "read_only": True,
    }

    if not linked:
        return {**base, "status": "UNAVAILABLE", "available_funds": None, "utilized_funds": None, "error": "No linked Zebu accounts"}

    if succeeded == 0:
        prev = _FUNDS_LAST_VERIFIED.get(scope_key)
        err_summary = "All linked accounts failed: " + "; ".join(failed_accounts[:4])
        if prev:
            return {
                **base,
                "status": "STALE",
                "available_funds": prev["available_funds"],
                "utilized_funds": prev["utilized_funds"],
                "last_updated_at": prev["last_updated_at"],
                "last_updated_ist": prev["last_updated_ist"],
                "error": err_summary,
            }
        return {**base, "status": "UNAVAILABLE", "available_funds": None, "utilized_funds": None, "error": err_summary}

    avail_str = str(engine._q2(total_avail))
    util_str = str(engine._q2(total_util))
    if len(failed_accounts) == 0 or scope_key not in _FUNDS_LAST_VERIFIED:
        _FUNDS_LAST_VERIFIED[scope_key] = {
            "available_funds": avail_str,
            "utilized_funds": util_str,
            "last_updated_at": base["last_updated_at"],
            "last_updated_ist": now_ist_str,
        }
    if len(failed_accounts) == 0:
        out = {**base, "status": "LIVE", "available_funds": avail_str, "utilized_funds": util_str, "error": None}
    else:
        out = {
            **base,
            "status": "PARTIAL",
            "available_funds": avail_str,
            "utilized_funds": util_str,
            "error": f"{len(failed_accounts)} of {len(linked)} account(s) failed: " + "; ".join(failed_accounts[:4]),
        }
    _FUNDS_CACHE[scope_key] = out
    _FUNDS_CACHE_MONO[scope_key] = time.monotonic()
    return out


@app.get("/api/overview/funds-summary")
async def get_overview_funds_summary(force: int = 0, user=Depends(current_user)):
    """READ-ONLY: Aggregates Total Available Funds and Total Utilized Funds from Zebu Limits API
    across every unique linked broker account authorized for the current user."""
    all_acc = await DB.get_all_accounts_async()
    scope = await _user_allowed_scope_async(user)
    if scope is None:
        allowed = all_acc
    else:
        allowed = [a for a in all_acc if a.get("id") in scope["accounts"]]

    scope_key = "admin" if user.get("role") == "admin" else f"user:{user.get('user')}"
    now_m = time.monotonic()
    cached = _FUNDS_CACHE.get(scope_key)
    age = now_m - _FUNDS_CACHE_MONO.get(scope_key, 0.0)

    if not force and cached and cached.get("available_funds") is not None:
        if age < _FUNDS_CACHE_TTL:
            return {**cached, "cache_hit": True}
        # Stale-while-revalidate: return last verified funds immediately (<5ms) & refresh in background
        existing_task = _FUNDS_INFLIGHT.get(scope_key)
        if existing_task is None or existing_task.done():
            _FUNDS_INFLIGHT[scope_key] = asyncio.create_task(_fetch_overview_funds_summary_async(allowed, scope_key))
        return {**cached, "cache_hit": True}

    task = _FUNDS_INFLIGHT.get(scope_key)
    if task is None or task.done():
        task = asyncio.create_task(_fetch_overview_funds_summary_async(allowed, scope_key))
        _FUNDS_INFLIGHT[scope_key] = task
    try:
        # Keep wait strictly under Vercel's ~10s rewrite proxy timeout so Chrome never gets "Failed to fetch"
        res = await asyncio.wait_for(asyncio.shield(task), timeout=6.5)
    except asyncio.TimeoutError:
        prev = cached or _FUNDS_LAST_VERIFIED.get(scope_key)
        if prev and prev.get("available_funds") is not None:
            return {**prev, "status": "STALE", "cache_hit": True}
        return {
            "status": "LOADING",
            "available_funds": None,
            "utilized_funds": None,
            "accounts_linked": len(allowed),
            "accounts_succeeded": 0,
            "accounts_failed": 0,
            "accounts": [],
            "error": "Fetching Zebu Limits…",
            "cache_hit": False,
        }
    finally:
        if _FUNDS_INFLIGHT.get(scope_key) is task and task.done():
            _FUNDS_INFLIGHT.pop(scope_key, None)

    _FUNDS_CACHE[scope_key] = res
    _FUNDS_CACHE_MONO[scope_key] = time.monotonic()
    return {**res, "cache_hit": False}


# ---------------- Health & Metrics Endpoints ----------------
@app.get("/health")
async def health():
    return {"status": "ok", "time": datetime.now(timezone.utc).isoformat()}


@app.get("/ready")
async def ready():
    m = await METRICS.get_system_metrics()
    if not m["database"]["healthy"]:
        raise HTTPException(503, "Database unavailable")
    return {"status": "ready", "metrics": m}


@app.get("/api/metrics")
async def get_metrics(user=Depends(admin_only)):
    return await METRICS.get_system_metrics()


@app.get("/api/health")
async def api_health():
    return {"ok": True, "mode": "live", "zebu_configured": bool(CFG.ZEBU_CLIENT_ID and CFG.ZEBU_SECRET_KEY)}


# ---------------- Live Dashboard WebSocket ----------------
@app.websocket("/api/ws")
async def websocket_endpoint(websocket: WebSocket):
    # Authenticate WebSocket via TTS user session token (?token=... or Authorization header)
    tok = (websocket.query_params.get("token") or "").strip()
    if not tok:
        auth_hdr = websocket.headers.get("authorization", "")
        if auth_hdr.lower().startswith("bearer "):
            tok = auth_hdr[7:].strip()
    sess = (await DB.get_session_async(tok)) if tok else None
    if not sess or sess.get("exp", 0) < time.time():
        await websocket.close(code=1008, reason="Unauthorized WebSocket session")
        return

    u_doc = await DB.get_user_async(sess.get("user", ""))
    user_scope = {
        "user": sess.get("user"),
        "role": sess.get("role"),
        "trader_id": (u_doc or {}).get("trader_id"),
        "assigned_accounts": (u_doc or {}).get("assigned_accounts") or [],
    }
    await WS_HUB.connect(websocket, user_scope)
    # Immediately send live per-account Zebu WebSocket status snapshot to the newly connected frontend
    try:
        all_accs = await DB.get_all_accounts_async()
        snap = {}
        for a in all_accs:
            aid = a.get("id")
            if aid and WS_HUB._is_authorized_for_account(user_scope, str(aid), a.get("trader")):
                snap[aid] = CONN_MGR.get_account_state(aid).status
        await websocket.send_json({
            "type": "ws_snapshot",
            "accounts": snap,
            "ts": now_ist().isoformat(timespec="seconds"),
        })
    except Exception:
        pass
    try:
        while True:
            data = await websocket.receive_text()
            if data == "ping":
                await websocket.send_text("pong")
    except WebSocketDisconnect:
        WS_HUB.disconnect(websocket)


@app.get("/api/test-proxy")
async def test_proxy(proxy: str = ""):
    t0 = time.time()
    tcp_results = {}
    http_res = None
    try:
        p = ZEBU._clean_proxy(proxy)
        async with httpx.AsyncClient(proxy=p, timeout=12.0) as cl:
            r = await cl.get("https://api.ipify.org?format=json")
            http_res = {"ok": True, "ip": r.json().get("ip"), "via_proxy": bool(p)}
    except Exception as e:
        http_res = {"ok": False, "error": str(e), "type": type(e).__name__}

    sec_preview = (CFG.ZEBU_SECRET_KEY[:4] + "..." + CFG.ZEBU_SECRET_KEY[-4:]) if len(CFG.ZEBU_SECRET_KEY) >= 8 else "NOT_SET"
    cid_cfg = CFG.ZEBU_CLIENT_ID or "NOT_SET"

    return {
        "tcp": tcp_results,
        "http_client": http_res,
        "server_cfg": {"client_id": cid_cfg, "secret_key": sec_preview},
        "duration": round(time.time() - t0, 2),
    }


@app.get("/api/account-pnl/{aid}")
async def get_raw_account_pnl(aid: str, user=Depends(current_user)):
    acc = await DB.get_account_async(aid)
    if not acc:
        all_acc = await DB.get_all_accounts_async()
        for a in all_acc:
            if a.get("zebu_uid") == aid or a.get("trader") == aid:
                acc = a
                break
    if not acc:
        raise HTTPException(404, f"Account {aid} not found")
    await _assert_user_can_access_account(user, acc)

    tok = await token_for_account_async(acc["id"])
    uid = acc.get("zebu_uid")
    actid = acc.get("zebu_actid") or uid
    proxy_url = acc.get("proxy_url")

    token_info = {"present": bool(tok), "uid": uid, "actid": actid, "link": await link_state(acc)}
    zebu_data = {}
    poll_result = None
    now_cur = now_ist()
    if await _is_day_locked_for_account_async(acc["id"], now_cur):
        zebu_data = {"ok": True, "locked": True, "message": "Market closed — final data locked until 12:00 AM IST"}
        poll_result = "locked · market closed (final data locked until 12:00 AM IST)"
    elif tok and uid:
        try:
            positions = await ZEBU.position_book_async(tok, uid, actid, proxy=proxy_url)
            total_rpnl = sum(float(p.get("rpnl") or 0) for p in positions)
            total_urmtom = sum(float(p.get("urmtom") or 0) for p in positions)
            total_m2m = sum(float(p.get("m2m") or 0) for p in positions)
            total_pnl = total_rpnl + total_urmtom
            if total_pnl == 0 and total_m2m != 0:
                total_pnl = total_m2m
            zebu_data = {
                "ok": True,
                "total_pnl": round(total_pnl, 2),
                "rpnl": round(total_rpnl, 2),
                "urmtom": round(total_urmtom, 2),
                "positions_count": len(positions),
                "positions": positions,
            }
            poll_result = await poll_account_async(acc, now_ist(), reconcile_today=True)
        except Exception as e:
            zebu_data = {"ok": False, "error": str(e), "error_type": type(e).__name__}
            poll_result = f"error: {e}"

    today_str = now_ist().date().isoformat()
    all_tr = await DB._all_trades()
    today_trades = [
        t for t in all_tr
        if t.get("account") == acc["id"]
        and (t.get("open") or (t.get("exitDate") or t.get("date")) == today_str)
    ]
    sync_state = await DB.get_sync_state_async(acc["id"])
    return {
        "account": acc["id"],
        "zebu_uid": uid,
        "token": token_info,
        "sync_state": sync_state,
        "zebu": zebu_data,
        "poll_result": poll_result,
        "stored_today_trades_count": len(today_trades),
        "stored_today_trades_pnl": round(sum(float(t.get("pnl") or 0) for t in today_trades), 2),
        "stored_today_trades": today_trades,
    }


# ---------------- API Endpoints (Preserving 100% contracts) ----------------
@app.post("/api/login")
async def login(request: Request):
    xff = (request.headers.get("x-forwarded-for") or "").split(",")[0].strip()
    client_ip = xff or (request.client.host if request.client else "127.0.0.1")
    check_login_rate_limit(client_ip)
    t0 = time.perf_counter()
    d = await request.json()
    raw_user = str(d.get("user", "")).strip()
    u = await DB.get_user_async(raw_user)
    if not u and raw_user:
        # Case-insensitive username lookup fallback so minor capitalization differences don't block login
        all_u = await DB.get_all_users_async()
        low = raw_user.lower()
        u = next((cand for cand in all_u if str(cand.get("user") or "").strip().lower() == low), None)
    if not u or not check_pw(str(d.get("password", "")), u["pw"]):
        raise HTTPException(401, "Wrong user or password")

    tok = generate_session_token()
    await DB.put_session_async(tok, {"user": u["user"], "role": u["role"], "exp": time.time() + 12 * 3600})
    METRICS.record_api_latency((time.perf_counter() - t0) * 1000)
    return {"token": tok, "user": u["user"], "role": u["role"]}


@app.get("/api/me")
async def me(user=Depends(current_user)):
    return {"user": user["user"], "role": user["role"]}


@app.get("/api/users")
async def get_users(_=Depends(admin_only)):
    users = await DB.get_all_users_async()
    return [
        {
            "user": u["user"],
            "role": u["role"],
            "assigned_accounts": u.get("assigned_accounts") or [],
        }
        for u in users
    ]


@app.put("/api/users/{name}")
async def put_user(name: str, request: Request, _=Depends(admin_only)):
    d = await request.json()
    old = (await DB.get_user_async(name)) or {}
    role = str(d.get("role", old.get("role", "viewer"))).strip().lower()
    if role not in ("admin", "viewer"):
        raise HTTPException(400, "Role must be 'admin' or 'viewer'")
    new_pw_raw = d.get("password")
    password_changed = bool(new_pw_raw and str(new_pw_raw).strip())
    raw_assigned = d.get("assigned_accounts", old.get("assigned_accounts", []))
    assigned_accounts = [] if role == "admin" else [str(x).strip() for x in (raw_assigned or []) if str(x).strip()]
    doc = {
        "user": name,
        "role": role,
        "pw": hash_pw(str(new_pw_raw)) if password_changed else old.get("pw"),
        "trader_id": d.get("trader_id", old.get("trader_id")),
        "assigned_accounts": assigned_accounts,
    }
    if not doc["pw"]:
        raise HTTPException(400, "Password needed")
    await DB.put_user_async(name, doc)

    # Clear cached funds for this user so updated account permissions take effect immediately
    _FUNDS_CACHE.pop(f"user:{name}", None)
    _FUNDS_CACHE_MONO.pop(f"user:{name}", None)
    _FUNDS_LAST_VERIFIED.pop(f"user:{name}", None)

    revoked = 0
    if password_changed and old:
        # Password changed -> immediately log this user out of everywhere (all sessions + live WebSockets)
        revoked = await DB.delete_user_sessions_async(name)
        await WS_HUB.disconnect_user(name, reason="Password changed")
    elif old and (old.get("role") != role or (old.get("assigned_accounts") or []) != assigned_accounts):
        await WS_HUB.disconnect_user(name, reason="Account permissions updated")

    return {"ok": True, "sessions_revoked": revoked}


@app.delete("/api/users/{name}")
async def delete_user(name: str, user=Depends(admin_only)):
    if name == user.get("user"):
        raise HTTPException(400, "You cannot delete your own logged-in admin account")
    await WS_HUB.disconnect_user(name, reason="User removed")
    await DB.delete_user_async(name)
    _FUNDS_CACHE.pop(f"user:{name}", None)
    _FUNDS_CACHE_MONO.pop(f"user:{name}", None)
    return {"ok": True}


def _resolve_token_doc_fast(acc: dict, tokens_by_id: Dict[str, dict], tokens_by_uid: Dict[str, dict]) -> dict:
    aid = acc["id"]
    t = tokens_by_id.get(aid)
    if t and t.get("access_token"):
        return t
    uid = (acc.get("zebu_uid") or "").strip().upper()
    if uid and uid in tokens_by_uid:
        return tokens_by_uid[uid]
    return t or {}


@app.get("/api/traders")
async def get_traders(user=Depends(current_user)):
    all_traders = await DB._all_traders()
    scope = await _user_allowed_scope_async(user)
    if scope is None:
        return all_traders
    return [t for t in all_traders if t.get("id") in scope["traders"]]


@app.put("/api/traders/{tid}")
async def put_trader(tid: str, request: Request, _=Depends(admin_only)):
    d = await request.json()
    d["id"] = tid
    await DB._put_trader(tid, d)
    if not await DB._get_rule(tid):
        await DB._put_rule(tid, {"trader": tid, "rules": engine.DEFAULT_RULES})
    asyncio.create_task(WS_HUB.broadcast({"type": "state_updated", "entity": "traders"}))
    return d


@app.delete("/api/traders/{tid}")
async def delete_trader(tid: str, _=Depends(admin_only)):
    await CONN_MGR.unregister_account(tid)
    await DB.delete_trader_permanent_async(tid)
    asyncio.create_task(WS_HUB.broadcast({"type": "state_updated", "entity": "traders"}))
    return {"ok": True}


@app.post("/api/traders/delete-bulk")
async def delete_traders_bulk(request: Request, _=Depends(admin_only)):
    d = await request.json()
    ids = d.get("ids", [])
    count = 0
    for tid in ids:
        await CONN_MGR.unregister_account(tid)
        await DB.delete_trader_permanent_async(tid)
        count += 1
    asyncio.create_task(WS_HUB.broadcast({"type": "state_updated", "entity": "traders"}))
    return {"ok": True, "deleted": count}


@app.get("/api/accounts")
async def get_accounts(user=Depends(current_user)):
    out = []
    today_ist_date = now_ist().date()
    today_ist_str = today_ist_date.isoformat()
    # Filter Position rows to today only in SQL (IST midnight -> UTC minus 1h safety buffer)
    today_utc_start = datetime(today_ist_date.year, today_ist_date.month, today_ist_date.day, tzinfo=IST).astimezone(timezone.utc) - timedelta(hours=1)
    all_acc, tokens_list, sync_states_map, all_positions = await asyncio.gather(
        DB.get_all_accounts_async(),
        DB._all_tokens(),
        DB.get_all_sync_states_async(),
        DB.get_positions_async(since=today_utc_start),
    )
    # Group today's positions per account and select ONLY the latest snapshot batch (within 5s of max updated_at)
    # while excluding expired contracts (expiry < today_ist_date) so stale rows can NEVER leak into today's P&L.
    today_pos_by_acc: Dict[str, List[Tuple[datetime, dict]]] = {}
    for pos in all_positions:
        p_aid = pos.get("account")
        if not p_aid:
            continue
        upd_raw = pos.get("updated_at")
        if not upd_raw:
            continue
        try:
            upd_dt = datetime.fromisoformat(str(upd_raw).replace("Z", "+00:00"))
            if upd_dt.tzinfo is None:
                upd_dt = upd_dt.replace(tzinfo=timezone.utc)
            if upd_dt.astimezone(IST).date().isoformat() != today_ist_str:
                continue
        except Exception:
            continue
        # Exclude expired contracts from prior trading days
        parsed_inst = engine.parse_instrument(str(pos.get("tsym") or ""))
        if parsed_inst and parsed_inst.get("expiry") and parsed_inst["expiry"] < today_ist_date:
            continue
        today_pos_by_acc.setdefault(p_aid, []).append((upd_dt, pos))

    broker_pnl_by_acc: Dict[str, Dict[str, Any]] = {}
    for p_aid, items in today_pos_by_acc.items():
        max_upd = max(dt for dt, _ in items)
        latest_batch = [
            (dt, pos) for dt, pos in items
            if (max_upd - dt).total_seconds() <= 5.0
        ]
        seen_keys: set[str] = set()
        rpnl_sum = Decimal("0")
        urmtom_sum = Decimal("0")
        pos_pnl_sum = Decimal("0")
        tot_mtm_sum = Decimal("0")
        row_cnt = 0
        for dt, pos in latest_batch:
            ckey = f"{str(pos.get('exch') or 'NFO').upper()}|{str(pos.get('tsym') or '').strip()}|{str(pos.get('product') or 'MIS').upper()}"
            if ckey in seen_keys:
                continue
            seen_keys.add(ckey)
            r_val = Decimal(str(pos.get("realized_pnl") or 0))
            u_val = Decimal(str(pos.get("unrealized_pnl") or 0))
            rpnl_sum += r_val
            urmtom_sum += u_val
            raw_p = pos.get("raw_payload")
            row_booked_pnl, row_open_mtm = compute_mynt_position_row_pnl(raw_p) if isinstance(raw_p, dict) else (None, None)
            pos_pnl_sum += row_booked_pnl if row_booked_pnl is not None else r_val
            tot_mtm_sum += row_open_mtm if row_open_mtm is not None else u_val
            row_cnt += 1
        broker_pnl_by_acc[p_aid] = {
            "rpnl": rpnl_sum,
            "urmtom": urmtom_sum,
            "position_pnl": pos_pnl_sum,
            "total_mtm": tot_mtm_sum,
            "count": row_cnt,
            "updated_at": max_upd.isoformat(),
        }
    tokens_by_id = {t["account"]: t for t in tokens_list}
    uid_by_aid = {a["id"]: (a.get("zebu_uid") or "").strip().upper() for a in all_acc}
    tokens_by_uid = {}
    for t in tokens_list:
        if t.get("access_token"):
            u = uid_by_aid.get(t["account"]) or t["account"].upper()
            if u:
                tokens_by_uid[u] = t

    scope = await _user_allowed_scope_async(user)
    if scope is not None:
        all_acc = [a for a in all_acc if a.get("id") in scope["accounts"]]

    for a in all_acc:
        t = _resolve_token_doc_fast(a, tokens_by_id, tokens_by_uid)
        sync_st = sync_states_map.get(a["id"]) or {}
        conn_state = CONN_MGR.get_account_state(a["id"])
        l_state = _link_state_from_doc(t)
        # Never expose sensitive secret keys, PAN/DOB, or passwords to frontend (Req 8.10)
        _SECRET_KEYS = {"zebu_secret_key", "zebu_factor2", "zebu_password", "zebu_factor2_enc", "zebu_password_enc"}
        safe_acc = {k: v for k, v in a.items() if k not in _SECRET_KEYS}
        has_sec = bool(a.get("has_zebu_secret_key") or a.get("zebu_secret_key"))
        has_f2 = bool(a.get("has_zebu_factor2"))
        has_pw = bool(a.get("has_zebu_password"))
        safe_acc["has_secret_key"] = has_sec
        safe_acc["has_zebu_secret_key"] = has_sec
        safe_acc["has_zebu_factor2"] = has_f2
        safe_acc["has_zebu_password"] = has_pw
        safe_acc["has_zebu_credentials"] = bool(
            a.get("zebu_uid") and a.get("zebu_vc") and has_f2 and has_pw and (has_sec or CFG.ZEBU_SECRET_KEY)
        )
        ws_st = conn_state.status if l_state == "Linked" else ("REAUTH_REQUIRED" if l_state == "Login expired" else "DISCONNECTED")
        b_agg = broker_pnl_by_acc.get(a["id"])
        out.append({
            **safe_acc,
            "link": l_state,
            "auth_mode": t.get("auth_mode") or ("quickauth" if safe_acc["has_zebu_credentials"] else "oauth"),
            "linkedAt": t.get("linked_at"),
            "cliname": t.get("cliname"),
            "ws_status": ws_st,
            "circuit_open": conn_state.circuit_open,
            "is_stale": bool(sync_st.get("is_stale", False)),
            "sync_status": sync_st.get("status", "IDLE"),
            "last_sync_at": sync_st.get("last_sync_success") or t.get("last_sync_at"),
            "sync_error": sync_st.get("last_error"),
            "sync_message": t.get("sync_message"),
            "broker_rpnl": float(b_agg["rpnl"]) if b_agg else None,
            "broker_urmtom": float(b_agg["urmtom"]) if b_agg else None,
            "broker_total_pnl": float(b_agg["rpnl"] + b_agg["urmtom"]) if b_agg else None,
            "broker_position_pnl": float(b_agg["position_pnl"]) if b_agg else None,
            "broker_total_mtm": float(b_agg["total_mtm"]) if b_agg else None,
            "broker_positions_count": b_agg["count"] if b_agg else 0,
            "broker_pos_updated_at": b_agg["updated_at"] if b_agg else None,
        })
    return out


@app.post("/api/accounts/reconnect-all")
async def reconnect_all_accounts_endpoint(_=Depends(admin_only)):
    """Master reconnect: starts reconnecting every Zebu account one by one in the background
    (returns immediately so proxy timeouts never occur even with 50+ accounts)."""
    if not _RECONNECT_ALL_STATUS.get("running"):
        all_accs = await DB.get_all_accounts_async()
        zebu_cnt = sum(1 for a in all_accs if (a.get("broker") or "") == "Zebu")
        _RECONNECT_ALL_STATUS.update({
            "running": True,
            "processed": 0,
            "total": zebu_cnt,
            "connected": 0,
            "skipped": 0,
            "failed": 0,
        })
        asyncio.create_task(reconnect_all_zebu_accounts_async(reason="manual"))
    return {"ok": True, "started": True, **_RECONNECT_ALL_STATUS}


@app.get("/api/accounts/reconnect-all/status")
async def reconnect_all_accounts_status(_=Depends(admin_only)):
    return {"ok": True, **_RECONNECT_ALL_STATUS}


@app.put("/api/accounts/{aid}")
async def put_account(aid: str, request: Request, _=Depends(admin_only)):
    d = await request.json()
    doc = {
        k: d.get(k)
        for k in (
            "name",
            "broker",
            "trader",
            "zebu_uid",
            "zebu_actid",
            "zebu_client_id",
            "zebu_secret_key",
            "zebu_vc",
            "zebu_factor2",
            "zebu_password",
            "proxy_url",
        )
    }
    doc["id"] = aid
    raw_uid = (doc.get("zebu_uid") or "").strip().upper()
    doc["zebu_uid"] = raw_uid[:-2] if raw_uid.endswith("_U") else raw_uid
    raw_actid = (doc.get("zebu_actid") or doc["zebu_uid"]).strip().upper()
    doc["zebu_actid"] = raw_actid[:-2] if raw_actid.endswith("_U") else raw_actid
    raw_cid = (doc.get("zebu_client_id") or doc["zebu_uid"]).strip()
    doc["zebu_client_id"] = raw_cid
    if doc.get("zebu_vc") is not None:
        doc["zebu_vc"] = str(doc["zebu_vc"]).strip()
    if doc.get("zebu_secret_key"):
        doc["zebu_secret_key"] = doc["zebu_secret_key"].strip()
    if doc.get("zebu_factor2"):
        doc["zebu_factor2"] = str(doc["zebu_factor2"]).strip()
    if doc.get("zebu_password"):
        doc["zebu_password"] = str(doc["zebu_password"])
    if doc.get("proxy_url"):
        doc["proxy_url"] = doc["proxy_url"].strip()
    await DB.put_account_async(aid, doc)
    if not await DB._get_rule(aid):
        base_rule = (await DB._get_rule(doc.get("trader") or "")) if doc.get("trader") else None
        await DB._put_rule(aid, {"trader": aid, "account": aid, "rules": (base_rule or {}).get("rules") or engine.DEFAULT_RULES})
    asyncio.create_task(WS_HUB.broadcast({"type": "state_updated", "entity": "accounts"}))
    _SECRET_KEYS = {"zebu_secret_key", "zebu_factor2", "zebu_password"}
    safe_ret = {k: v for k, v in doc.items() if k not in _SECRET_KEYS}
    return safe_ret


def _extract_zebu_config_patch(acc: dict, data: dict) -> dict:
    raw_uid = str(data.get("zebu_uid") if data.get("zebu_uid") is not None else (data.get("uid") or acc.get("zebu_uid") or "")).strip().upper()
    uid_clean = raw_uid[:-2] if raw_uid.endswith("_U") else raw_uid
    vc_raw = data.get("zebu_vc") if data.get("zebu_vc") is not None else data.get("vc")
    vc_clean = str(vc_raw).strip() if vc_raw is not None else (acc.get("zebu_vc") or "")
    factor2_raw = data.get("zebu_factor2") if data.get("zebu_factor2") is not None else data.get("factor2")
    secret_raw = data.get("zebu_secret_key") if data.get("zebu_secret_key") is not None else (data.get("secret_key") if data.get("secret_key") is not None else data.get("app_key"))
    password_raw = data.get("zebu_password") if data.get("zebu_password") is not None else data.get("password")

    patch = {
        "id": acc["id"],
        "name": acc.get("name"),
        "broker": acc.get("broker") or "Zebu",
        "trader": acc.get("trader"),
        "zebu_uid": uid_clean,
        "zebu_actid": acc.get("zebu_actid") or uid_clean,
        "zebu_client_id": uid_clean,
        "zebu_vc": vc_clean,
        "zebu_secret_key": str(secret_raw).strip() if (secret_raw is not None and str(secret_raw).strip()) else "",
        "zebu_factor2": str(factor2_raw).strip() if (factor2_raw is not None and str(factor2_raw).strip()) else "",
        "zebu_password": str(password_raw) if (password_raw is not None and str(password_raw)) else "",
        "proxy_url": acc.get("proxy_url"),
    }
    return patch


@app.post("/api/accounts/{aid}/zebu-config")
async def save_zebu_config(aid: str, request: Request, _=Depends(admin_only)):
    """Save simplified 5-field Zebu QuickAuth credentials securely server-side.
    Blank password / PAN-DOB / secret key fields retain previously saved encrypted values.
    """
    acc = await DB.get_account_async(aid)
    if not acc:
        raise HTTPException(404, "No such account")
    data = await request.json()
    patch = _extract_zebu_config_patch(acc, data or {})
    if not patch["zebu_uid"]:
        raise HTTPException(400, "Zebu User ID (UID) is required")
    if not patch["zebu_vc"]:
        raise HTTPException(400, "Vendor Code (VC) is required")
    await DB.put_account_async(aid, patch)
    updated = await DB.get_account_async(aid)
    asyncio.create_task(WS_HUB.broadcast({"type": "state_updated", "entity": "accounts"}))
    return {
        "ok": True,
        "account": aid,
        "zebu_uid": (updated or {}).get("zebu_uid"),
        "zebu_vc": (updated or {}).get("zebu_vc"),
        "has_zebu_secret_key": bool((updated or {}).get("has_zebu_secret_key")),
        "has_zebu_factor2": bool((updated or {}).get("has_zebu_factor2")),
        "has_zebu_password": bool((updated or {}).get("has_zebu_password")),
    }


@app.post("/api/accounts/{aid}/zebu-connect")
async def connect_zebu_quickauth(aid: str, request: Request, _=Depends(admin_only)):
    """Authenticate account via official Zebu QuickAuth (/NorenWClientTP/QuickAuth),
    persist session securely, start live WS stream, and immediately sync all broker data.
    """
    acc = await DB.get_account_async(aid)
    if not acc:
        raise HTTPException(404, "No such account")

    try:
        data = await request.json()
    except Exception:
        data = {}

    if isinstance(data, dict) and any(
        data.get(k) for k in ("zebu_uid", "uid", "zebu_vc", "vc", "zebu_factor2", "factor2", "zebu_secret_key", "secret_key", "app_key", "zebu_password", "password")
    ):
        patch = _extract_zebu_config_patch(acc, data)
        await DB.put_account_async(aid, patch)
        acc = (await DB.get_account_async(aid)) or acc

    try:
        auth_res = await authenticate_zebu_quickauth_async(aid, force=True)
    except ValueError as ve:
        raise HTTPException(400, str(ve))
    except ZebuError as ze:
        raise HTTPException(400, f"Zebu QuickAuth failed: {ze}")
    except Exception as e:
        log.exception(f"Unexpected QuickAuth error for {aid}: {e}")
        raise HTTPException(502, f"Zebu QuickAuth connection error: {str(e)[:200]}")

    # Clear cached financial/funds snapshots so UI immediately gets fresh live broker data
    FIN_SUMMARY.clear_account(aid)
    _FUNDS_CACHE.clear()
    _FUNDS_CACHE_MONO.clear()

    sync_result = None
    sync_task = asyncio.create_task(poll_account_async(acc, now_ist(), reconcile_today=True, force=True))
    try:
        sync_result = await asyncio.wait_for(asyncio.shield(sync_task), timeout=10.0)
    except asyncio.TimeoutError:
        sync_result = "syncing_in_background"
        log.info(f"Initial sync for {aid} continuing in background after 10s so connect responds promptly")
    except Exception as e:
        sync_result = f"error: {str(e)[:200]}"
        log.warning(f"Post-QuickAuth initial sync warning for {aid}: {e}")

    asyncio.create_task(WS_HUB.broadcast({"type": "state_updated", "entity": "accounts"}))
    return {
        "ok": True,
        "account": aid,
        "cliname": auth_res.get("cliname") or "",
        "auth_mode": "quickauth",
        "status": "Linked",
        "sync_result": sync_result,
    }


@app.delete("/api/accounts/{aid}")
async def delete_account(aid: str, _=Depends(admin_only)):
    await CONN_MGR.unregister_account(aid)
    await DB.delete_account_permanent_async(aid)
    asyncio.create_task(WS_HUB.broadcast({"type": "state_updated", "entity": "accounts"}))
    return {"ok": True}


@app.post("/api/accounts/delete-bulk")
async def delete_accounts_bulk(request: Request, _=Depends(admin_only)):
    d = await request.json()
    ids = d.get("ids", [])
    count = 0
    for aid in ids:
        await CONN_MGR.unregister_account(aid)
        await DB.delete_account_permanent_async(aid)
        count += 1
    asyncio.create_task(WS_HUB.broadcast({"type": "state_updated", "entity": "accounts"}))
    return {"ok": True, "deleted": count}


LINK_NONCE_MAP: Dict[str, Dict[str, Any]] = {}


@app.post("/api/accounts/{aid}/link")
async def link_account(aid: str, request: Request, _=Depends(admin_only)):
    acc = await DB.get_account_async(aid)
    if not acc:
        raise HTTPException(404, "No such account")

    fe_url = None
    try:
        data = await request.json()
        fe_url = data.get("frontend_url")
    except Exception:
        pass

    if not fe_url:
        fe_url = request.headers.get("origin") or request.headers.get("referer") or CFG.FRONTEND_URL
    fe_url = str(fe_url).split("?")[0].rstrip("/")

    n = generate_link_nonce()
    client_id = acc.get("zebu_client_id") or acc.get("zebu_uid") or CFG.ZEBU_CLIENT_ID
    secret_key = acc.get("zebu_secret_key") or CFG.ZEBU_SECRET_KEY
    proxy_url = acc.get("proxy_url")
    nonce_doc = {
        "account": aid,
        "client_id": client_id,
        "secret_key": secret_key,
        "proxy_url": proxy_url,
        "uid": acc.get("zebu_uid") or "",
        "exp": time.time() + 900,
        "frontend_url": fe_url,
    }
    LINK_NONCE_MAP[n] = nonce_doc
    await DB._put_link_nonce(n, nonce_doc)
    return {"ok": True, "nonce": n, "url": f"/auth/zebu/start?n={n}"}


@app.post("/api/accounts/{aid}/unlink")
async def unlink_account(aid: str, _=Depends(admin_only)):
    await DB.delete_token_async(aid)
    await CONN_MGR.unregister_account(aid)
    FIN_SUMMARY.clear_account(aid)
    await DB.put_sync_state_async(aid, {
        "status": "DISCONNECTED",
        "is_stale": False,
        "last_error": None,
    })
    return {"ok": True}


@app.post("/api/accounts/{aid}/token")
async def save_manual_token(aid: str, request: Request, _=Depends(admin_only)):
    acc = await DB.get_account_async(aid)
    if not acc:
        raise HTTPException(404, "No such account")
    data = await request.json()
    token_str = (data.get("token") or "").strip()
    if not token_str:
        raise HTTPException(400, "Token or code is required")

    uid = (acc.get("zebu_uid") or acc.get("zebu_actid") or "").strip().upper()

    is_code = "code=" in token_str or "?" in token_str or "&" in token_str or "http" in token_str
    if is_code:
        import urllib.parse
        parsed = urllib.parse.urlparse(token_str)
        qs = urllib.parse.parse_qs(parsed.query or (token_str if "?" not in token_str else token_str.split("?", 1)[1]))
        if "code" in qs:
            token_str = qs["code"][0]

    final_token = token_str
    refresh_token = None
    exp_in = 86400 * 3650  # Persistent authorization until broker token expires or user disconnects

    if is_code or len(token_str) < 50:
        try:
            client_id = acc.get("zebu_client_id") or uid or CFG.ZEBU_CLIENT_ID
            secret_key = acc.get("zebu_secret_key") or CFG.ZEBU_SECRET_KEY
            proxy_url = acc.get("proxy_url")
            exchanged = await ZEBU.exchange_code_async(token_str, uid=uid, client_id=client_id, secret_key=secret_key, proxy=proxy_url)
            tok = (exchanged.get("access_token") or exchanged.get("susertoken")) if isinstance(exchanged, dict) else None
            if tok:
                final_token = tok
                refresh_token = exchanged.get("refresh_token")
                log.info(f"Successfully exchanged code for access token for account {aid} ({uid})")
        except Exception as e:
            log.warning(f"Failed to exchange code: {e}")

    cliname = None
    clean_uid = (uid or "").strip().upper()
    if clean_uid.endswith("_U"):
        clean_uid = clean_uid[:-2]
    clean_actid = (acc.get("zebu_actid") or clean_uid).strip().upper()
    if clean_actid.endswith("_U"):
        clean_actid = clean_actid[:-2]
    try:
        cd = await ZEBU.client_details_async(final_token, clean_uid, clean_actid, proxy=acc.get("proxy_url"))
        if isinstance(cd, dict) and cd.get("stat") != "Not_Ok":
            cliname = cd.get("cliname")
            returned_actid = (cd.get("actid") or cd.get("uid") or "").strip().upper()
            c_ret = returned_actid[:-2] if returned_actid.endswith("_U") else returned_actid
            if c_ret and clean_uid and c_ret != clean_uid:
                raise ZebuError(f"Session belongs to client '{returned_actid}', but this account is configured for '{clean_uid}'. Please log in as '{clean_uid}'.")
    except ZebuError:
        raise
    except Exception as e:
        log.warning(f"Token validation note for {aid}: {e}")

    info = await SESSION_MGR.register_session(
        account_id=aid,
        token=final_token,
        auth_mode="oauth",
        uid=clean_uid,
        actid=clean_actid,
        cliname=cliname,
        refresh_token=refresh_token,
        expires_at=None,
        sync_message="Connected to Zebu",
        sync_ws=True,
    )
    acc = (await DB.get_account_async(aid)) or acc
    asyncio.create_task(poll_account_async(acc, now_ist()))
    return {"ok": True, "cliname": info.cliname}


@app.get("/auth/zebu/start")
async def zebu_start(request: Request, n: str = "", account: str = "", fe: str = ""):
    fe_param = fe or request.query_params.get("fe") or ""
    acc = None
    if account:
        acc = await DB.get_account_async(account)

    if acc and not n:
        n = generate_link_nonce()
        frontend_target = fe_param or request.headers.get("referer") or request.headers.get("origin") or CFG.FRONTEND_URL
        frontend_target = str(frontend_target).split("?")[0].rstrip("/")
        if not frontend_target or "api.arthnetra.in" in frontend_target or "onrender.com" in frontend_target or "up.railway.app" in frontend_target or "trycloudflare.com" in frontend_target or "localhost:8000" in frontend_target or "/auth" in frontend_target:
            frontend_target = CFG.FRONTEND_URL.rstrip("/")
        client_id = acc.get("zebu_client_id") or acc.get("zebu_uid") or CFG.ZEBU_CLIENT_ID
        clean_cid = client_id.strip() if client_id else ""
        if clean_cid and not clean_cid.endswith("_U") and "_" not in clean_cid:
            clean_cid = f"{clean_cid}_U"
        secret_key = acc.get("zebu_secret_key") or CFG.ZEBU_SECRET_KEY
        proxy_url = acc.get("proxy_url")
        nonce_uid = (acc.get("zebu_uid") or "").strip().upper()
        if nonce_uid.endswith("_U"):
            nonce_uid = nonce_uid[:-2]
        nonce_doc = {
            "account": account,
            "client_id": clean_cid,
            "secret_key": secret_key,
            "proxy_url": proxy_url,
            "uid": nonce_uid,
            "exp": time.time() + 900,
            "frontend_url": frontend_target,
        }
        LINK_NONCE_MAP[n] = nonce_doc
        await DB._put_link_nonce(n, nonce_doc)

    d = LINK_NONCE_MAP.get(n) or await DB._get_link_nonce(n)
    if not d or d.get("exp", 0) < time.time():
        return HTMLResponse("<h3>Link expired. Go back to the dashboard and click Connect Zebu again.</h3>", 400)

    cb_url = "https://api.arthnetra.in/auth/zebu/callback"
    if CFG.PUBLIC_URL and "localhost" not in CFG.PUBLIC_URL and "127.0.0.1" not in CFG.PUBLIC_URL:
        cb_url = f"{CFG.PUBLIC_URL.rstrip('/')}/auth/zebu/callback"
    elif "localhost" in str(request.base_url) or "127.0.0.1" in str(request.base_url):
        cb_url = f"{CFG.PUBLIC_URL.rstrip('/')}/auth/zebu/callback"
    client_id = d.get("client_id") or CFG.ZEBU_CLIENT_ID
    clean_cid = client_id.strip() if client_id else ""
    if clean_cid and not clean_cid.endswith("_U") and "_" not in clean_cid:
        clean_cid = f"{clean_cid}_U"
    r = RedirectResponse(ZEBU.authorize_url(client_id=clean_cid, state=n, redirect_uri=cb_url))
    ref = d.get("frontend_url") or fe_param or request.headers.get("referer") or request.headers.get("origin") or CFG.FRONTEND_URL
    if ref:
        r.set_cookie("tts_fe_url", str(ref).split("?")[0].rstrip("/"), max_age=900, httponly=True, samesite="lax", secure=True)
    r.set_cookie("tts_link", n, max_age=900, httponly=True, samesite="lax", secure=True)
    return r


@app.get("/auth/zebu/callback")
async def zebu_callback(request: Request, code: str = "", state: str = ""):
    n = state or request.cookies.get("tts_link", "")
    fe_url = request.cookies.get("tts_fe_url", "")
    d = LINK_NONCE_MAP.get(n) or ((await DB._get_link_nonce(n)) if n else None)
    if not d or d.get("exp", 0) < time.time():
        async with AsyncSessionLocal() as session:
            stmt = select(LinkNonce).where(LinkNonce.exp > datetime.now(timezone.utc)).order_by(LinkNonce.created_at.desc())
            latest_nonce = (await session.execute(stmt)).scalars().first()
            if latest_nonce:
                exp_ts = latest_nonce.exp.timestamp() if latest_nonce.exp else time.time() + 900
                d = LINK_NONCE_MAP.get(latest_nonce.nonce) or {"account": latest_nonce.account_id, "exp": exp_ts}
                n = latest_nonce.nonce

    if not d or not d.get("account") or d.get("exp", 0) < time.time():
        target_frontend = (d.get("frontend_url") if d else "") or fe_url or CFG.FRONTEND_URL
        target_url = f"{target_frontend.rstrip('/')}/?linked=false#traders"
        return HTMLResponse(
            f"<h3>Link session expired or invalid state nonce. Refusing to link without verified account state. "
            f"<a href='{target_url}'>Return to dashboard</a></h3>",
            400,
        )

    target_frontend = (d.get("frontend_url") if d else "") or fe_url or CFG.FRONTEND_URL
    if not target_frontend or "api.arthnetra.in" in target_frontend or "onrender.com" in target_frontend or "up.railway.app" in target_frontend or "trycloudflare.com" in target_frontend or "localhost:8000" in target_frontend or "127.0.0.1:8000" in target_frontend or "/auth" in target_frontend:
        target_frontend = CFG.FRONTEND_URL
    target_url = f"{target_frontend.rstrip('/')}/?linked=true#traders"

    if not code:
        return HTMLResponse(f"<h3>Zebu did not return a code. <a href='{target_url}'>Click here to return to dashboard</a></h3>", 400)

    acc = await DB.get_account_async(d["account"])
    if not acc:
        return HTMLResponse(f"<h3>Account '{d['account']}' not found. <a href='{target_url}'>Return to dashboard</a></h3>", 404)
    uid = (acc.get("zebu_uid") if acc else "") or (acc.get("zebu_actid") if acc else "")
    uid = uid.strip().upper()
    client_id = d.get("client_id") or acc.get("zebu_client_id") or uid or CFG.ZEBU_CLIENT_ID
    secret_key = d.get("secret_key") or acc.get("zebu_secret_key") or CFG.ZEBU_SECRET_KEY
    proxy_url = d.get("proxy_url") or (acc.get("proxy_url") if acc else None)
    try:
        tok = await ZEBU.exchange_code_async(code, uid=uid, client_id=client_id, secret_key=secret_key, proxy=proxy_url)
    except Exception as e:
        server_ip_str = ""
        try:
            async with httpx.AsyncClient(timeout=5, proxy=proxy_url) as cl:
                res = await cl.get("https://api.ipify.org?format=json")
                server_ip_str = res.json().get("ip", "")
        except Exception:
            pass

        ip_hint = f"""<div style='background:#1e293b;border:1px solid #f59e0b;border-radius:8px;padding:14px;margin:16px auto;max-width:440px;text-align:left;'>
            <div style='color:#f59e0b;font-weight:600;font-size:13px;'>⚠️ Zebu IP Whitelist Notice</div>
            <div style='color:#cbd5e1;font-size:12px;margin-top:6px;'>
                Outbound IP reaching Zebu: <code style='background:#0f172a;color:#38bdf8;padding:2px 6px;border-radius:4px;font-weight:700;'>{server_ip_str or 'unknown'}</code>
            </div>
        </div>""" if "INVALID_IP" in str(e) else ""

        return HTMLResponse(
            f"""<!DOCTYPE html>
<html>
<head><title>Zebu Login Failed</title></head>
<body style='font-family:sans-serif;padding:40px;text-align:center;background:#0f172a;color:#f8fafc;'>
    <div style='max-width:480px;margin:40px auto;background:#1e293b;border-radius:12px;border:1px solid #ef4444;padding:24px;'>
        <h2 style='color:#ef4444;margin-top:0;'>❌ Zebu Login Failed</h2>
        <p style='color:#f8fafc;font-size:14px;'>{e}</p>
        <p style='color:#94a3b8;font-size:13px;'>Attempted to link account <b>{acc.get('name', '')}</b> with client ID <code>{uid}</code>.</p>
        {ip_hint}
        <p style='margin-top:20px;'><a href='{target_url}' style='color:#38bdf8;text-decoration:none;font-weight:600;'>← Return to Dashboard</a></p>
    </div>
</body>
</html>""", 400
        )

    access_token = tok["access_token"]
    cliname = None
    clean_uid = (tok.get("uid") or uid).strip().upper()
    if clean_uid.endswith("_U"):
        clean_uid = clean_uid[:-2]
    clean_actid = (tok.get("actid") or acc.get("zebu_actid") or clean_uid).strip().upper()
    if clean_actid.endswith("_U"):
        clean_actid = clean_actid[:-2]

    try:
        cd = await ZEBU.client_details_async(access_token, clean_uid, clean_actid, proxy=proxy_url)
        if isinstance(cd, dict) and cd.get("stat") != "Not_Ok":
            cliname = cd.get("cliname")
            returned_actid = (cd.get("actid") or cd.get("uid") or "").strip().upper()
            c_ret = returned_actid[:-2] if returned_actid.endswith("_U") else returned_actid
            if c_ret:
                clean_uid = c_ret
                clean_actid = c_ret
    except Exception as ex:
        log.warning(f"Zebu callback ClientDetails note for {acc['id']}: {ex}")

    await SESSION_MGR.register_session(
        account_id=d["account"],
        token=tok["access_token"],
        auth_mode="oauth",
        uid=clean_uid,
        actid=clean_actid,
        cliname=cliname,
        refresh_token=tok.get("refresh_token"),
        expires_at=None,
        sync_message="Connected to Zebu (OAuth)",
        sync_ws=True,
    )
    await DB._delete_link_nonce(n)
    LINK_NONCE_MAP.pop(n, None)

    asyncio.create_task(poll_all_async("linked"))

    return HTMLResponse(
        f"""<!DOCTYPE html>
<html>
<head>
    <title>Zebu Account Linked</title>
</head>
<body style="font-family:sans-serif;display:flex;align-items:center;justify-content:center;height:100vh;margin:0;background:#0f172a;color:#f8fafc;">
    <div style="text-align:center;padding:24px;background:#1e293b;border-radius:12px;border:1px solid #334155;max-width:440px;">
        <h2 style="color:#22c55e;margin-top:0;">✅ {acc['name']} linked to Zebu!</h2>
        <p style="color:#94a3b8;font-size:14px;">Your Zebu account is connected and live streaming is active.</p>
        <p style="color:#64748b;font-size:13px;">Returning to your dashboard in 2 seconds...</p>
        <p style="margin-top:16px;"><a href="{target_url}" style="color:#38bdf8;text-decoration:none;font-weight:600;">← Back to Dashboard</a></p>
    </div>
    <script>
        try {{
            const bc = new BroadcastChannel('tts_auth');
            bc.postMessage({{ type: 'zebu_linked', account: '{acc['id']}' }});
        }} catch(e) {{}}

        try {{
            if (window.opener && !window.opener.closed) {{
                try {{ window.opener.location.reload(); }} catch(e) {{}}
                setTimeout(function() {{ window.close(); }}, 1500);
            }} else {{
                setTimeout(function() {{ window.location.href = "{target_url}"; }}, 1500);
            }}
        }} catch(e) {{
            window.location.href = "{target_url}";
        }}
    </script>
</body>
</html>"""
    )


@app.get("/api/rules")
async def get_rules(user=Depends(current_user)):
    rmap = await get_rules_map_async()
    scope = await _user_allowed_scope_async(user)
    if scope is None:
        return rmap
    return {k: v for k, v in rmap.items() if k in scope["all_keys"]}


async def _related_rule_ids_async(tid: str) -> List[str]:
    ids = {tid}
    all_acc = await DB.get_all_accounts_async()
    for a in all_acc:
        if a.get("id") == tid or a.get("trader") == tid or a.get("zebu_uid") == tid:
            if a.get("id"):
                ids.add(a["id"])
            if a.get("trader"):
                ids.add(a["trader"])
            if a.get("zebu_uid"):
                ids.add(a["zebu_uid"])
    return list(ids)


@app.put("/api/rules/{tid}")
async def put_rules(tid: str, request: Request, user=Depends(admin_only)):
    d = await request.json()
    rules_payload = d.get("rules", d)
    rel_ids = await _related_rule_ids_async(tid)
    for rid in rel_ids:
        await DB._put_rule(rid, {"trader": rid, "account": rid, "rules": rules_payload})

    await DB._put_rule_log(secrets.token_hex(6), {
        "trader": tid,
        "at": now_ist().strftime("%Y-%m-%d %H:%M"),
        "by": user["user"],
        "change": d.get("change", "Rules updated"),
    })
    # Clear all old violations for this trader & linked accounts, then re-evaluate against the new rules
    for rid in rel_ids:
        await DB.clear_rule_violations_async(rid)
    for rid in rel_ids:
        await evaluate_and_record_violations_async(now_ist(), account_id=rid)
    return {"ok": True}


@app.delete("/api/rules/{tid}")
async def delete_rules(tid: str, user=Depends(admin_only)):
    no_rules = {
        "instrument": "ANY",
        "expiry": "ANY",
        "strikeMode": "ANY",
        "strikeDist": 0,
        "side": "ANY",
        "product": "ANY",
        "timeFrom": "",
        "timeTo": "",
        "maxTradesDay": 0,
        "maxLots": 0,
        "slPerLot": 0,
        "dailyLoss": 0,
        "hedge": False,
        "source": "ANY",
        "maxOpenPositions": 0,
        "maxExposure": 0,
        "requireHedgeOverLots": 0,
    }
    rel_ids = await _related_rule_ids_async(tid)
    for rid in rel_ids:
        await DB._put_rule(rid, {"trader": rid, "account": rid, "rules": no_rules})
        await DB.clear_rule_violations_async(rid)
    await DB._put_rule_log(secrets.token_hex(6), {
        "trader": tid,
        "at": now_ist().strftime("%Y-%m-%d %H:%M"),
        "by": user["user"],
        "change": "All rules deleted for account",
    })
    return {"ok": True, "rules": no_rules}


@app.get("/api/rulelog")
async def get_rulelog(user=Depends(current_user)):
    logs = await DB._all_rule_logs()
    scope = await _user_allowed_scope_async(user)
    if scope is not None:
        logs = [l for l in logs if l.get("trader") in scope["all_keys"]]
    return sorted(logs, key=lambda x: x["at"])


@app.get("/api/violations")
async def get_violations(account: Optional[str] = None, user=Depends(current_user)):
    violations = await DB.get_rule_violations_async(account_id=account)
    scope = await _user_allowed_scope_async(user)
    if scope is not None:
        violations = [v for v in violations if v.get("account") in scope["accounts"]]
    return violations


@app.get("/api/daily-reports")
async def get_daily_reports(account: Optional[str] = None, from_date: Optional[str] = None, user=Depends(current_user)):
    reports = await DB.get_daily_reports_async(account_id=account, from_date=from_date)
    scope = await _user_allowed_scope_async(user)
    if scope is not None:
        reports = [r for r in reports if r.get("account") in scope["accounts"]]
    return reports


@app.post("/api/finalize-eod")
async def trigger_finalize_eod(request: Request, date: Optional[str] = None, _=Depends(admin_only)):
    target_date = date or request.query_params.get("date")
    if not target_date:
        try:
            body = await request.json()
            target_date = body.get("date")
        except Exception:
            pass
    return await finalize_eod_async(now=now_ist(), target_date=target_date)


@app.post("/api/midnight-archive")
async def trigger_midnight_archive(_=Depends(admin_only)):
    return await midnight_archive_async(now=now_ist())


@app.get("/api/reconcile-calendar")
async def get_calendar_reconciliation(account: Optional[str] = None, _=Depends(current_user)):
    return await reconcile_daily_calendar_async(account_id=account)


@app.get("/api/trades")
async def get_trades(request: Request, user=Depends(current_user)):
    t0 = time.perf_counter()
    frm = request.query_params.get("from", "")
    acc_filter = request.query_params.get("account", "")
    limit_raw = request.query_params.get("limit", "")
    offset_raw = request.query_params.get("offset", "")
    limit_val = int(limit_raw) if limit_raw.isdigit() else None
    offset_val = int(offset_raw) if offset_raw.isdigit() else None
    all_trades = await DB._all_trades(from_date=frm if frm else None, limit=limit_val, offset=offset_val)

    if acc_filter:
        all_trades = [t for t in all_trades if t.get("account") == acc_filter or t.get("trader") == acc_filter]

    # Account-level isolation (strict fail-closed for viewers)
    scope = await _user_allowed_scope_async(user)
    if scope is not None:
        all_trades = [t for t in all_trades if t.get("account") in scope["accounts"]]

    METRICS.record_api_latency((time.perf_counter() - t0) * 1000)
    return all_trades


@app.post("/api/trades/import")
async def import_trades(request: Request, _=Depends(admin_only)):
    try:
        rows = await request.json()
        items = []
        for r in rows:
            r["origin"] = "import"
            r["id"] = r.get("id") or "I-" + secrets.token_hex(5)
            aid = str(r.get("account") or "AC-01").strip()
            tid = str(r.get("trader") or aid).strip()
            r["account"] = aid
            r["trader"] = tid
            if not await DB.get_account_async(aid):
                if not await DB._get_trader(tid):
                    await DB._put_trader(tid, {"id": tid, "name": f"Trader {tid}", "status": "Testing"})
                await DB.put_account_async(aid, {"id": aid, "name": f"Account {aid}", "broker": "Manual", "trader": tid})
            elif not await DB._get_trader(tid):
                await DB._put_trader(tid, {"id": tid, "name": f"Trader {tid}", "status": "Testing"})
            if "qty" not in r or r["qty"] is None:
                r["qty"] = float(r.get("lots") or 1) * int(r.get("lotSize") or 1)
            items.append((r["id"], r))
        await DB._put_many_trades(items)
        await evaluate_and_record_violations_async(now_ist(), include_historical=True)
        return {"ok": True, "n": len(items)}
    except Exception as e:
        log.exception(f"Import trades error: {e}")
        raise HTTPException(500, f"Import failed: {str(e)}")


@app.delete("/api/trades/{tid}")
async def delete_trade(tid: str, _=Depends(admin_only)):
    await DB._delete_trade(tid, allow_delete_finalized=True)
    return {"ok": True}


@app.post("/api/trades/delete-bulk")
async def delete_trades_bulk(request: Request, _=Depends(admin_only)):
    d = await request.json()
    ids = d.get("ids", [])
    count = 0
    for tid in ids:
        await DB._delete_trade(tid, allow_delete_finalized=True)
        count += 1
    return {"ok": True, "deleted": count}


@app.get("/api/groups")
async def get_groups(user=Depends(current_user)):
    groups = await DB._all_groups()
    scope = await _user_allowed_scope_async(user)
    if scope is None:
        return groups
    filtered = []
    for g in groups:
        accs = [aid for aid in (g.get("accounts") or []) if aid in scope["accounts"]]
        if accs:
            filtered.append({**g, "accounts": accs})
    return filtered


@app.put("/api/groups/{gid}")
async def put_group(gid: str, request: Request, _=Depends(admin_only)):
    d = await request.json()
    d["id"] = gid
    await DB._put_group(gid, d)
    return d


@app.delete("/api/groups/{gid}")
async def del_group(gid: str, _=Depends(admin_only)):
    await DB._delete_group(gid)
    return {"ok": True}


@app.get("/api/settings")
async def get_settings(_=Depends(current_user)):
    s = (await DB._get_setting("main")) or {}
    merged = {**DEFAULT_SETTINGS, **s}
    merged["pass"] = {**DEFAULT_SETTINGS["pass"], **(s.get("pass") or {})}
    merged["alerts"] = {**DEFAULT_SETTINGS["alerts"], **(s.get("alerts") or {})}
    return merged


@app.put("/api/settings")
async def put_settings(request: Request, _=Depends(admin_only)):
    d = await request.json()
    d.pop("apiKey", None)
    curr = (await DB._get_setting("main")) or {}
    merged = {**DEFAULT_SETTINGS, **curr, **d}
    await DB._put_setting("main", merged)
    return merged


@app.post("/api/sync")
async def sync_now(request: Request, account: Optional[str] = None, trader: Optional[str] = None, force: bool = False, user=Depends(admin_only)):
    target_aid = account or trader or request.query_params.get("account") or request.query_params.get("trader")
    force_flag = force or str(request.query_params.get("force", "")).lower() in ("1", "true", "yes")
    if not target_aid:
        try:
            body = await request.json()
            target_aid = body.get("account") or body.get("trader")
            if body.get("force"):
                force_flag = True
        except Exception:
            pass

    if target_aid:
        all_acc = await DB.get_all_accounts_async()
        # Priority 1: Resolve ALL accounts belonging to the selected trader or matching the account/UID
        direct = [a for a in all_acc if a.get("id") == target_aid]
        if direct:
            matched_accounts = direct
        else:
            matched_accounts = [
                a for a in all_acc
                if a.get("trader") == target_aid or a.get("zebu_uid") == target_aid
            ]

        # Enforce account-level authorization so users can only sync authorized accounts
        authorized_accounts = []
        for a in matched_accounts:
            try:
                await _assert_user_can_access_account(user, a)
                authorized_accounts.append(a)
            except HTTPException:
                continue

        if not authorized_accounts and matched_accounts:
            raise HTTPException(403, "Not authorized to synchronize the requested account(s)")

        if authorized_accounts:
            now = now_ist()

            async def _sync_one_account(acc_obj: dict):
                aid_i = acc_obj["id"]
                async with CONN_MGR.semaphore:
                    try:
                        res_str = await poll_account_async(acc_obj, now, reconcile_today=True, force=force_flag)
                        ok = not (res_str.startswith("error:") or res_str in ("expired", "not_linked"))
                        # Record versioned reconciliation note if forced after EOD finalization
                        if force_flag and ok:
                            pos_rows = await DB.get_positions_async(account_id=aid_i)
                            await _record_post_eod_versioned_reconciliation_async(acc_obj, now, pos_rows)
                        return aid_i, {"ok": ok, "result": res_str, "account_name": acc_obj.get("name") or aid_i}
                    except SessionExpired as se:
                        return aid_i, {"ok": False, "result": "expired", "error": str(se), "account_name": acc_obj.get("name") or aid_i}
                    except Exception as e:
                        return aid_i, {"ok": False, "result": f"error: {str(e)[:200]}", "error": str(e)[:200], "account_name": acc_obj.get("name") or aid_i}

            pairs = await asyncio.gather(*[_sync_one_account(a) for a in authorized_accounts], return_exceptions=True)
            results_map: Dict[str, Any] = {}
            succeeded = 0
            failed = 0
            for item in pairs:
                if isinstance(item, tuple):
                    k, v = item
                    results_map[k] = v
                    if v.get("ok"):
                        succeeded += 1
                    else:
                        failed += 1

            first_aid = authorized_accounts[0]["id"]
            return {
                "target": target_aid,
                "account": first_aid,
                "result": results_map.get(first_aid, {}).get("result", "ok"),
                "accounts_synced": len(authorized_accounts),
                "succeeded": succeeded,
                "failed": failed,
                "results": results_map,
            }

    return await poll_all_async("manual", force=force_flag)


@app.post("/api/alerts/test")
async def test_alert(_=Depends(admin_only)):
    s = (await DB._get_setting("main")) or {}
    alerts_cfg = {**DEFAULT_SETTINGS["alerts"], **(s.get("alerts") or {})}
    sent = await ALERT.send_async(
        "✅ Test alert from modernized Trader Tracking System",
        settings_alerts=alerts_cfg,
        severity="Low",
    )
    return {"sent": sent}


@app.get("/api/notifications/history")
async def get_notification_history(
    limit: int = 100,
    channel: Optional[str] = None,
    trading_date: Optional[str] = None,
    _=Depends(admin_only),
):
    """Admin-only notification delivery history & provider configuration status (never exposes secrets)."""
    items = await NOTIF.list_history(limit=min(max(limit, 1), 500), channel=channel, trading_date=trading_date)
    return {
        "resend_configured": NOTIF.email_configured(),
        "whatsapp_configured": NOTIF.whatsapp_configured(),
        "items": items,
    }


@app.post("/api/notifications/daily-report/send")
async def trigger_daily_report_now(request: Request, _=Depends(admin_only)):
    """Admin-only manual trigger to generate and queue the consolidated Daily Trading Report (Excel + WhatsApp)."""
    try:
        body = await request.json()
    except Exception:
        body = {}
    t_date = str((body or {}).get("date") or now_ist().date().isoformat()).strip()
    force = bool((body or {}).get("force", True))
    s = (await DB._get_setting("main")) or {}
    alerts_cfg = {**DEFAULT_SETTINGS["alerts"], **(s.get("alerts") or {})}
    report_data = await build_daily_report_data_async(t_date)
    res = await NOTIF.enqueue_daily_report(
        trading_date=t_date,
        alerts_cfg=alerts_cfg,
        report_data=report_data,
        client_id="main",
        force=force,
    )
    # Process queued jobs promptly in background so HTTP response is non-blocking
    asyncio.create_task(NOTIF.process_pending_jobs_once(batch_size=10))
    return {"ok": True, **res}


@app.get("/api/webhooks/whatsapp")
async def whatsapp_webhook_verify(request: Request):
    """Meta WhatsApp Cloud API webhook verification challenge."""
    mode = request.query_params.get("hub.mode")
    token = request.query_params.get("hub.verify_token")
    challenge = request.query_params.get("hub.challenge")
    if mode == "subscribe" and CFG.WHATSAPP_VERIFY_TOKEN and token == CFG.WHATSAPP_VERIFY_TOKEN:
        return HTMLResponse(content=str(challenge or ""), status_code=200)
    raise HTTPException(403, "Invalid WhatsApp webhook verification token")


@app.post("/api/webhooks/whatsapp")
async def whatsapp_webhook_receive(request: Request):
    """Meta WhatsApp Cloud API delivery status webhook with HMAC-SHA256 signature verification."""
    raw = await request.body()
    sig = request.headers.get("X-Hub-Signature-256") or ""
    if not verify_whatsapp_signature(raw, sig):
        raise HTTPException(403, "Invalid X-Hub-Signature-256 signature")
    try:
        payload = json.loads(raw.decode("utf-8"))
    except Exception:
        raise HTTPException(400, "Invalid JSON payload")
    updated = await NOTIF.process_whatsapp_webhook(payload)
    return {"ok": True, "updated": updated}


@app.get("/api/status")
async def status(user=Depends(current_user)):
    poll_stat, acc_sync_states = await asyncio.gather(
        DB._get_status("poll"),
        DB.get_all_sync_states_async(),
    )
    poll_out = dict(poll_stat or {})
    scope = await _user_allowed_scope_async(user)
    if scope is not None:
        acc_sync_states = {k: v for k, v in (acc_sync_states or {}).items() if k in scope["accounts"]}
        if isinstance(poll_out.get("results"), dict):
            poll_out["results"] = {k: v for k, v in poll_out["results"].items() if k in scope["accounts"]}
    return {
        "poll": poll_out,
        "account_sync": acc_sync_states,
        "zebu_configured": bool(CFG.ZEBU_CLIENT_ID and CFG.ZEBU_SECRET_KEY),
        "redirect_url": CFG.PUBLIC_URL + "/auth/zebu/callback",
        "poll_seconds": CFG.POLL_SECONDS,
        "market": f"{CFG.MARKET_OPEN}–{CFG.MARKET_CLOSE} IST",
        "max_concurrent_accounts": CFG.MAX_CONCURRENT_ACCOUNTS,
        "active_streams": len([a for a, s in CONN_MGR.accounts.items() if s.status == "REAL-TIME"]),
    }


@app.get("/api/orders")
async def get_orders_endpoint(account: Optional[str] = None, user=Depends(current_user)):
    orders = await DB.get_orders_async(account_id=account)
    scope = await _user_allowed_scope_async(user)
    if scope is not None:
        orders = [o for o in orders if o.get("account") in scope["accounts"]]
    return orders


@app.get("/api/orders/{norenordno}/history")
async def get_single_order_history(norenordno: str, account: Optional[str] = None, user=Depends(current_user)):
    """Official Zebu SingleOrdHist endpoint proxy with local cache fallback."""
    all_acc = await DB.get_all_accounts_async()
    scope = await _user_allowed_scope_async(user)
    if scope is not None:
        all_acc = [a for a in all_acc if a.get("id") in scope["accounts"]]
    target_acc = None
    if account:
        target_acc = next((a for a in all_acc if a["id"] == account or a.get("zebu_uid") == account), None)
    if not target_acc and all_acc:
        target_acc = all_acc[0]
    if not target_acc:
        return []
    aid = target_acc["id"]
    cache_k = f"{aid}|{norenordno}"
    if cache_k in _order_hist_cache:
        return _order_hist_cache[cache_k]
    tok = await token_for_account_async(aid)
    uid = target_acc.get("zebu_uid")
    if tok and uid:
        try:
            hist = await ZEBU.single_order_history_async(tok, uid, norenordno, proxy=target_acc.get("proxy_url"))
            if isinstance(hist, list) and hist:
                _order_hist_cache[cache_k] = hist
                return hist
        except Exception as e:
            log.warning(f"SingleOrdHist live fetch error for {norenordno}: {e}")
    return _order_hist_cache.get(cache_k, [])


@app.get("/api/bootstrap")
async def bootstrap_dashboard(request: Request, user=Depends(current_user)):
    """Ultra-fast single-request bootstrap endpoint returning all dashboard state concurrently."""
    t0 = time.perf_counter()
    frm = request.query_params.get("from", "")
    lim_raw = request.query_params.get("limit", "")
    lim_val = int(lim_raw) if lim_raw.isdigit() else 1000
    sem = asyncio.Semaphore(6)

    async def _bounded(coro):
        async with sem:
            return await coro

    now_local = now_ist()
    # Zebu PositionBook does not reset until ~08:30-09:00 IST; between 00:00 and 08:59 IST
    # it still holds the previous trading session, so align prior_pnl cutoff to avoid double-counting.
    today_str = (now_local.date() - timedelta(days=1)).isoformat() if now_local.hour < 9 else now_local.date().isoformat()
    scope = await _user_allowed_scope_async(user)
    allowed_acc_ids = list(scope["accounts"]) if scope is not None else None

    async def _bootstrap_trades():
        rows = await DB._all_trades(from_date=frm if frm else None, limit=lim_val)
        if scope is not None:
            rows = [t for t in rows if t.get("account") in scope["accounts"]]
        return rows

    (
        traders_res,
        accounts_res,
        rules_res,
        trades_res,
        groups_res,
        settings_res,
        rulelog_res,
        status_res,
        daily_reports_res,
        violations_res,
        has_older,
        ov_sql,
    ) = await asyncio.gather(
        _bounded(get_traders(user=user)),
        _bounded(get_accounts(user=user)),
        _bounded(get_rules(user=user)),
        _bounded(_bootstrap_trades()),
        _bounded(get_groups(user=user)),
        _bounded(get_settings(_=user)),
        _bounded(get_rulelog(user=user)),
        _bounded(status(user=user)),
        _bounded(get_daily_reports(user=user)),
        _bounded(get_violations(user=user)),
        _bounded(DB.has_trades_before_async(frm)) if frm else asyncio.sleep(0, result=False),
        _bounded(DB.get_overview_pnl_totals_async(today_str, allowed_acc_ids)),
    )
    if len(trades_res) >= lim_val:
        has_older = True

    # Combine exact MYNT Position P&L across all accounts for today + full SQL historical P&L for all-time
    today_closed_by_acc = ov_sql.get("today_closed_by_acc") or {}
    pnl_today_dec = Decimal("0")
    pnl_today_mtm_dec = Decimal("0")
    active_accs_today = 0
    for acc_item in accounts_res:
        aid_k = acc_item.get("id")
        b_pos = acc_item.get("broker_position_pnl")
        b_mtm = acc_item.get("broker_total_mtm")
        if b_pos is not None:
            pnl_today_dec += Decimal(str(b_pos))
            if b_mtm is not None:
                pnl_today_mtm_dec += Decimal(str(b_mtm))
            active_accs_today += 1
        elif aid_k in today_closed_by_acc:
            pnl_today_dec += today_closed_by_acc[aid_k]
            active_accs_today += 1

    prior_pnl_dec = ov_sql.get("prior_pnl") or Decimal("0")
    pnl_all_time_dec = prior_pnl_dec + pnl_today_dec
    today_trades_cnt = int(ov_sql.get("today_trades_count") or 0)
    total_trading_days = int(ov_sql.get("prior_days") or 0) + (1 if (today_trades_cnt > 0 or active_accs_today > 0) else 0)
    overview_pnl = {
        "pnl_today": float(engine._q2(pnl_today_dec)),
        "pnl_today_mtm": float(engine._q2(pnl_today_mtm_dec)),
        "pnl_all_time": float(engine._q2(pnl_all_time_dec)),
        "today_trades": today_trades_cnt,
        "active_accounts_today": active_accs_today,
        "total_accounts": len(accounts_res),
        "trading_days": total_trading_days,
    }

    METRICS.record_api_latency((time.perf_counter() - t0) * 1000)
    return {
        "user": {"user": user["user"], "role": user["role"]},
        "traders": traders_res,
        "accounts": accounts_res,
        "rules": rules_res,
        "trades": trades_res,
        "has_older_trades": bool(has_older),
        "groups": groups_res,
        "settings": settings_res,
        "ruleLog": rulelog_res,
        "status": status_res,
        "dailyReports": daily_reports_res,
        "violations": violations_res,
        "overviewPnl": overview_pnl,
    }


@app.get("/api/server-ip")
async def server_ip():
    try:
        async with httpx.AsyncClient(timeout=4) as cl:
            r = await cl.get("https://api.ipify.org?format=json")
            return r.json()
    except Exception as e:
        return {"error": str(e)}


def get_frontend_dir() -> Path:
    if (ROOT_DIR / "static").exists():
        return ROOT_DIR / "static"
    if (ROOT_DIR.parent / "frontend").exists():
        return ROOT_DIR.parent / "frontend"
    return ROOT_DIR / "static"


@app.head("/")
async def index_head():
    return JSONResponse({"status": "ok"})


@app.get("/")
def index():
    fe_dir = get_frontend_dir()
    index_file = fe_dir / "index.html"
    if not index_file.exists():
        return JSONResponse({"status": "TTS Backend API is running", "docs": "/docs"})
    return FileResponse(index_file)


_fe_dir = get_frontend_dir()
if _fe_dir.exists():
    app.mount("/static", StaticFiles(directory=str(_fe_dir)), name="static")
