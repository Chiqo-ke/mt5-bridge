"""
MT5 Bridge Server
=================
Runs inside Wine (Windows Python 3.11) alongside terminal64.exe.
Exposes a local HTTP API on 127.0.0.1:5555 that your Linux Django/Celery
backend calls instead of importing MetaTrader5 directly.

All responses are JSON.  Error responses always include {"error": "..."}.
"""
import json
import logging
import os
import sys
import threading
from datetime import datetime
from functools import wraps

import MetaTrader5 as mt5
from flask import Flask, request, jsonify

# ── Logging ──────────────────────────────────────────────────────────────────
# Create logs directory alongside the script if it doesn't exist
_log_dir = os.path.join(os.path.dirname(__file__), 'logs')
os.makedirs(_log_dir, exist_ok=True)
_log_file = os.path.join(_log_dir, 'mt5_bridge.log')

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler(_log_file),
    ],
)
log = logging.getLogger("mt5_bridge")

# ── Flask app ─────────────────────────────────────────────────────────────────
app = Flask(__name__)
_mt5_lock = threading.Lock()   # serialise all MT5 calls (not thread-safe)
_initialised = False
_init_in_progress = False       # True while background auto-init is running
_init_failed_permanent = False  # True when init failed with a non-retryable error
_last_error_code = None         # Last mt5.last_error() code
_last_error_msg = None          # Last mt5.last_error() message


# ── Helpers ───────────────────────────────────────────────────────────────────

def _err(msg: str, code: int = 400):
    log.error(msg)
    return jsonify({"error": msg}), code


def _ok(data):
    return jsonify(data), 200


def require_init(f):
    """Decorator – returns 503 if MT5 is not initialised yet."""
    @wraps(f)
    def wrapper(*args, **kwargs):
        if not _initialised:
            return _err("MT5 not initialised. Call POST /initialize first.", 503)
        return f(*args, **kwargs)
    return wrapper


def _namedtuple_to_dict(obj):
    """Convert MT5 namedtuple result to plain dict, handling None."""
    if obj is None:
        return None
    if hasattr(obj, "_asdict"):
        d = obj._asdict()
        # Convert any nested namedtuples
        return {k: (_namedtuple_to_dict(v) if hasattr(v, "_asdict") else v)
                for k, v in d.items()}
    return obj


# ── Routes ────────────────────────────────────────────────────────────────────

@app.route("/health", methods=["GET"])
def health():
    return _ok({
        "status": "ok",
        "initialised": _initialised,
        "init_in_progress": _init_in_progress,
        "init_failed_permanent": _init_failed_permanent,
        "last_error_code": _last_error_code,
        "last_error_msg": _last_error_msg,
        "mt5_version": list(mt5.version()) if _initialised else None,
    })


# ── Background auto-initialisation ───────────────────────────────────────────

def _auto_init_worker():
    """Background thread: keep retrying mt5.initialize() until it succeeds.

    Connects to the MT5 terminal via IPC — no broker credentials required here.
    Credentials are per-session and are supplied by each bot via POST /login
    using accounts stored in the Django BrokerCredential model.
    """
    global _initialised, _init_in_progress, _init_failed_permanent
    global _last_error_code, _last_error_msg
    import time as _time
    retry_interval = 30  # seconds between attempts

    attempt = 0
    while True:
        if _initialised:
            _init_in_progress = False
            return
        attempt += 1
        log.info("Auto-init attempt %d ...", attempt)
        with _mt5_lock:
            _init_in_progress = True
            try:
                ok = mt5.initialize(timeout=30000)
            except Exception as exc:
                log.error("Auto-init exception: %s", exc)
                ok = False
            if ok:
                _initialised = True
                _init_in_progress = False
                _last_error_code = None
                _last_error_msg = None
                log.info("Auto-init succeeded on attempt %d  version=%s",
                          attempt, mt5.version())
                return
            err = mt5.last_error()
            _last_error_code = err[0]
            _last_error_msg = err[1]
            log.warning("Auto-init attempt %d failed: %s  (retry in %ds)",
                        attempt, err, retry_interval)
        # Wait outside the lock so POST /initialize can proceed in parallel
        _time.sleep(retry_interval)


# ── Initialise / Login / Shutdown ─────────────────────────────────────────────

@app.route("/initialize", methods=["POST"])
def initialize():
    global _initialised, _init_in_progress, _init_failed_permanent, _last_error_code, _last_error_msg
    body = request.get_json(force=True, silent=True) or {}
    terminal_path = body.get("path")
    timeout       = int(body.get("timeout", 60000))
    login_id      = body.get("login")
    password      = body.get("password")
    server        = body.get("server")
    force         = body.get("force", False)  # force re-initialisation

    # If already initialised and no force-reinit, return success immediately.
    if _initialised and not force and not login_id:
        log.info("Already initialised – returning cached state")
        return _ok({"status": "initialised", "version": list(mt5.version())})

    # If auto-init background thread is actively trying, don't race it —
    # UNLESS the caller supplies credentials, in which case we take over
    # (the session has valid credentials from the DB; auto-init may be stuck
    # because the terminal's cached credentials are expired).
    if _init_in_progress and not force and not login_id:
        log.info("Auto-init in progress – advising caller to retry")
        return jsonify({"error": "MT5 initialisation in progress, retry shortly",
                        "retry_after": 15}), 202

    # When credentials are provided, stop auto-init and use them instead.
    if login_id and _init_in_progress:
        log.info("Credentials provided — taking over from stuck auto-init thread")

    with _mt5_lock:
        if _initialised:
            mt5.shutdown()
            _initialised = False

        log.info("Initialising MT5 (explicit call)...")
        kwargs = {"timeout": timeout}
        if terminal_path:
            kwargs["path"] = terminal_path
        if login_id:
            kwargs["login"] = int(login_id)
        if password:
            kwargs["password"] = str(password)
        if server:
            kwargs["server"] = str(server)

        if not mt5.initialize(**kwargs):
            err = mt5.last_error()
            # Persist error state so /health reflects the real problem even when
            # the call came from a session (not the auto-init thread).
            _last_error_code = err[0] if err else None
            _last_error_msg  = err[1] if err and len(err) > 1 else str(err)
            log.error("mt5.initialize failed: %s", err)
            return _err(f"mt5.initialize failed: {err}", 500)

        _initialised = True
        _init_in_progress = False
        _init_failed_permanent = False
        _last_error_code = None
        _last_error_msg = None
        log.info("MT5 initialised OK  version=%s", mt5.version())
        return _ok({"status": "initialised", "version": list(mt5.version())})


@app.route("/login", methods=["POST"])
@require_init
def login():
    body = request.get_json(force=True, silent=True) or {}
    login_id = body.get("login")
    password = body.get("password")
    server   = body.get("server")

    if not login_id or not password or not server:
        return _err("login, password and server are required")

    with _mt5_lock:
        log.info("Logging in  account=%s  server=%s", login_id, server)
        ok = mt5.login(login=int(login_id), password=str(password),
                       server=str(server))
        if not ok:
            err = mt5.last_error()
            return _err(f"mt5.login failed: {err}", 401)

        info = _namedtuple_to_dict(mt5.account_info())
        log.info("Login OK  balance=%.2f", info.get("balance", 0))
        return _ok({"status": "logged_in", "account": info})



@app.route("/enable_algo_trading", methods=["POST"])
@require_init
def enable_algo_trading():
    """Signal the Linux algo-trading watchdog to enable the Algo Trading button.

    Wine Python cannot run xdotool directly, so this endpoint writes a trigger
    file that the mt5_algo_watchdog.service (a native Linux service) monitors.
    Returns the current trade_allowed state; the watchdog enables it within ~5s.
    """
    trigger_path = "C:/mt5_bridge/enable_trading.trigger"
    try:
        with open(trigger_path, "w") as fh:
            fh.write("1")
        log.info("enable_algo_trading: trigger file written")
    except Exception as exc:
        log.warning("enable_algo_trading: could not write trigger file: %s", exc)

    with _mt5_lock:
        tinfo = _namedtuple_to_dict(mt5.terminal_info())
    trade_allowed = tinfo.get("trade_allowed", False) if tinfo else False
    return _ok({"trade_allowed": trade_allowed, "action": "trigger_written"})


@app.route("/shutdown", methods=["POST"])
def shutdown_mt5():
    global _initialised, _init_failed_permanent, _last_error_code, _last_error_msg
    with _mt5_lock:
        mt5.shutdown()
        _initialised = False
        _init_failed_permanent = False
        _last_error_code = None
        _last_error_msg = None
    log.info("MT5 shutdown")
    return _ok({"status": "shutdown"})


# ── Account / Terminal Info ───────────────────────────────────────────────────

@app.route("/account_info", methods=["GET"])
@require_init
def account_info():
    with _mt5_lock:
        info = _namedtuple_to_dict(mt5.account_info())
    if info is None:
        return _err(f"account_info failed: {mt5.last_error()}", 500)
    return _ok(info)


@app.route("/terminal_info", methods=["GET"])
@require_init
def terminal_info():
    with _mt5_lock:
        info = _namedtuple_to_dict(mt5.terminal_info())
    if info is None:
        return _err(f"terminal_info failed: {mt5.last_error()}", 500)
    return _ok(info)


# ── Symbols ───────────────────────────────────────────────────────────────────

@app.route("/symbol_info", methods=["GET"])
@require_init
def symbol_info():
    symbol = request.args.get("symbol")
    if not symbol:
        return _err("symbol query param required")
    with _mt5_lock:
        mt5.symbol_select(symbol, True)
        info = _namedtuple_to_dict(mt5.symbol_info(symbol))
    if info is None:
        return _err(f"symbol_info failed for {symbol}: {mt5.last_error()}", 404)
    return _ok(info)


@app.route("/symbol_info_tick", methods=["GET"])
@require_init
def symbol_info_tick():
    symbol = request.args.get("symbol")
    if not symbol:
        return _err("symbol query param required")
    with _mt5_lock:
        tick = _namedtuple_to_dict(mt5.symbol_info_tick(symbol))
    if tick is None:
        return _err(f"symbol_info_tick failed: {mt5.last_error()}", 404)
    return _ok(tick)


@app.route("/symbols_get", methods=["GET"])
@require_init
def symbols_get():
    group = request.args.get("group")
    with _mt5_lock:
        symbols = mt5.symbols_get(group=group) if group else mt5.symbols_get()
    if symbols is None:
        return _err(f"symbols_get failed: {mt5.last_error()}", 500)
    return _ok([_namedtuple_to_dict(s) for s in symbols])


# ── Market Data ───────────────────────────────────────────────────────────────

@app.route("/copy_rates_from_pos", methods=["GET"])
@require_init
def copy_rates_from_pos():
    symbol    = request.args.get("symbol")
    timeframe = request.args.get("timeframe", "16408")   # TIMEFRAME_H1 default
    start_pos = int(request.args.get("start_pos", 0))
    count     = int(request.args.get("count", 100))
    if not symbol:
        return _err("symbol required")
    with _mt5_lock:
        rates = mt5.copy_rates_from_pos(symbol, int(timeframe), start_pos, count)
    if rates is None:
        return _err(f"copy_rates_from_pos failed: {mt5.last_error()}", 500)
    # numpy structured array → list of dicts
    result = [
        {
            "time":        int(r["time"]),
            "open":        float(r["open"]),
            "high":        float(r["high"]),
            "low":         float(r["low"]),
            "close":       float(r["close"]),
            "tick_volume": int(r["tick_volume"]),
            "spread":      int(r["spread"]),
            "real_volume": int(r["real_volume"]),
        }
        for r in rates
    ]
    return _ok(result)


@app.route("/copy_ticks_from", methods=["GET"])
@require_init
def copy_ticks_from():
    symbol    = request.args.get("symbol")
    date_from = request.args.get("date_from")   # unix timestamp
    count     = int(request.args.get("count", 100))
    flags     = int(request.args.get("flags", 1))
    if not symbol or not date_from:
        return _err("symbol and date_from required")
    from datetime import timezone
    dt = datetime.fromtimestamp(int(date_from), tz=timezone.utc)
    with _mt5_lock:
        ticks = mt5.copy_ticks_from(symbol, dt, count, flags)
    if ticks is None:
        return _err(f"copy_ticks_from failed: {mt5.last_error()}", 500)
    result = [
        {"time": int(t["time"]), "bid": float(t["bid"]),
         "ask": float(t["ask"]), "last": float(t["last"]),
         "volume": int(t["volume"]), "flags": int(t["flags"])}
        for t in ticks
    ]
    return _ok(result)


# ── Positions & Orders ────────────────────────────────────────────────────────

@app.route("/positions_get", methods=["GET"])
@require_init
def positions_get():
    symbol = request.args.get("symbol")
    with _mt5_lock:
        positions = (mt5.positions_get(symbol=symbol)
                     if symbol else mt5.positions_get())
    if positions is None:
        return _ok([])
    return _ok([_namedtuple_to_dict(p) for p in positions])


@app.route("/orders_get", methods=["GET"])
@require_init
def orders_get():
    symbol = request.args.get("symbol")
    with _mt5_lock:
        orders = (mt5.orders_get(symbol=symbol)
                  if symbol else mt5.orders_get())
    if orders is None:
        return _ok([])
    return _ok([_namedtuple_to_dict(o) for o in orders])


@app.route("/history_orders_get", methods=["GET"])
@require_init
def history_orders_get():
    date_from = int(request.args.get("date_from", 0))
    date_to   = int(request.args.get("date_to",
                                     int(datetime.utcnow().timestamp())))
    from datetime import timezone
    with _mt5_lock:
        orders = mt5.history_orders_get(
            datetime.fromtimestamp(date_from, tz=timezone.utc),
            datetime.fromtimestamp(date_to,   tz=timezone.utc),
        )
    if orders is None:
        return _ok([])
    return _ok([_namedtuple_to_dict(o) for o in orders])


@app.route("/history_deals_get", methods=["GET"])
@require_init
def history_deals_get():
    date_from = int(request.args.get("date_from", 0))
    date_to   = int(request.args.get("date_to",
                                     int(datetime.utcnow().timestamp())))
    from datetime import timezone
    with _mt5_lock:
        deals = mt5.history_deals_get(
            datetime.fromtimestamp(date_from, tz=timezone.utc),
            datetime.fromtimestamp(date_to,   tz=timezone.utc),
        )
    if deals is None:
        return _ok([])
    return _ok([_namedtuple_to_dict(d) for d in deals])


# ── Order Execution ───────────────────────────────────────────────────────────

@app.route("/order_check", methods=["POST"])
@require_init
def order_check():
    request_dict = request.get_json(force=True, silent=True)
    if not request_dict:
        return _err("JSON body with order request required")
    log.info("order_check incoming: %s", request_dict)
    with _mt5_lock:
        result = mt5.order_check(request_dict)
    if result is None:
        return _err(f"order_check failed: {mt5.last_error()}", 500)
    return _ok(_namedtuple_to_dict(result))


@app.route("/order_send", methods=["POST"])
@require_init
def order_send():
    request_dict = request.get_json(force=True, silent=True)
    if not request_dict:
        return _err("JSON body with order request required")
    log.info("order_send  symbol=%s  action=%s  volume=%s",
             request_dict.get("symbol"), request_dict.get("action"),
             request_dict.get("volume"))
    with _mt5_lock:
        result = mt5.order_send(request_dict)
    if result is None:
        return _err(f"order_send failed: {mt5.last_error()}", 500)
    data = _namedtuple_to_dict(result)
    log.info("order_send result  retcode=%s  deal=%s  order=%s",
             data.get("retcode"), data.get("deal"), data.get("order"))
    return _ok(data)


@app.route("/last_error", methods=["GET"])
@require_init
def last_error():
    with _mt5_lock:
        err = mt5.last_error()
    return _ok({"code": err[0], "description": err[1]})


# ── Entry Point ───────────────────────────────────────────────────────────────



# ── order_calc_profit / order_calc_margin endpoints (Phase 2 patch) ──

@app.route("/order_calc_profit", methods=["POST"])
def order_calc_profit():
    """
    Calculate profit/loss for a hypothetical order.

    Body JSON:
        action      int   0=BUY, 1=SELL
        symbol      str
        volume      float  lots
        price_open  float
        price_close float

    Returns:
        {"profit": <float>}  or  {"error": "<msg>"}
    """
    data = request.get_json(force=True) or {}
    action      = data.get("action", 0)
    symbol      = data.get("symbol")
    volume      = data.get("volume", 1.0)
    price_open  = data.get("price_open")
    price_close = data.get("price_close")

    if not all([symbol, price_open is not None, price_close is not None]):
        return jsonify({"error": "Missing required fields: symbol, price_open, price_close"}), 400

    result = mt5.order_calc_profit(action, symbol, volume, price_open, price_close)
    if result is None:
        err = mt5.last_error()
        return jsonify({"error": f"order_calc_profit failed: {err}"}), 500
    return jsonify({"profit": result})


@app.route("/order_calc_margin", methods=["POST"])
def order_calc_margin():
    """
    Calculate required margin for a hypothetical order.

    Body JSON:
        action  int   0=BUY, 1=SELL
        symbol  str
        volume  float  lots
        price   float  opening price

    Returns:
        {"margin": <float>}  or  {"error": "<msg>"}
    """
    data = request.get_json(force=True) or {}
    action = data.get("action", 0)
    symbol = data.get("symbol")
    volume = data.get("volume", 1.0)
    price  = data.get("price")

    if not all([symbol, price is not None]):
        return jsonify({"error": "Missing required fields: symbol, price"}), 400

    result = mt5.order_calc_margin(action, symbol, volume, price)
    if result is None:
        err = mt5.last_error()
        return jsonify({"error": f"order_calc_margin failed: {err}"}), 500
    return jsonify({"margin": result})

if __name__ == "__main__":
    # Only bind to localhost – never expose externally
    log.info("Starting MT5 Bridge on 127.0.0.1:5555 ...")

    # Start background auto-init thread so the bridge self-heals after
    # a cold Wine/MT5 restart without blocking Flask or HTTP callers.
    _bg = threading.Thread(target=_auto_init_worker, name="auto-init", daemon=True)
    _bg.start()

    app.run(host="127.0.0.1", port=5555, debug=False, threaded=True)
