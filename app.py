"""
Freepi OpenAI-compatible proxy.

- Multi akun (device-login GitHub, import dari CLI) + round-robin / least-used
- Rotasi proxy keluar (http/https/socks5) round-robin
- Web UI di "/" untuk kelola akun, model, proxy, log
"""
from __future__ import annotations

import asyncio
import json
import os
import pathlib
import secrets
import sqlite3
import threading
import time
from typing import Any, Optional

import httpx
from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse, StreamingResponse

UPSTREAM = os.environ.get("FREEPI_UPSTREAM", "https://api.freepi.ai")
CLI_VERSION = os.environ.get("FREEPI_CLI_VERSION", "0.6.41")
CONSENT_VERSION = "4"
BASE_DIR = pathlib.Path(__file__).resolve().parent
DB_PATH = BASE_DIR / "data" / "proxy.db"
STATIC_DIR = BASE_DIR / "static"
CLI_CRED_PATH = pathlib.Path.home() / ".free-pi" / "agent" / "credentials.json"

# --------------------------------------------------------------------------- db
_conn: Optional[sqlite3.Connection] = None
_db_lock = threading.Lock()


def _init_schema(c: sqlite3.Connection) -> None:
    c.executescript(
        """
        CREATE TABLE IF NOT EXISTS accounts (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            token TEXT UNIQUE NOT NULL,
            user_id TEXT, handle TEXT, email TEXT, tier TEXT,
            credits INTEGER DEFAULT 0,
            allowance INTEGER DEFAULT 0,
            remaining_usd REAL DEFAULT 0,
            cap_usd REAL DEFAULT 0,
            refill_at TEXT,
            enabled INTEGER DEFAULT 1,
            created_at REAL, last_used REAL, last_error TEXT,
            ok_count INTEGER DEFAULT 0, err_count INTEGER DEFAULT 0,
            me_at REAL DEFAULT 0,
            label TEXT DEFAULT ''
        );
        CREATE TABLE IF NOT EXISTS proxies (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            url TEXT UNIQUE NOT NULL,
            label TEXT DEFAULT '',
            enabled INTEGER DEFAULT 1,
            last_ok REAL DEFAULT 0,
            last_error TEXT,
            created_at REAL
        );
        CREATE TABLE IF NOT EXISTS settings (
            key TEXT PRIMARY KEY, value TEXT
        );
        CREATE TABLE IF NOT EXISTS logs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            ts REAL, account_id INTEGER, account TEXT, model TEXT,
            status INTEGER, ms INTEGER, tokens INTEGER, error TEXT, proxy TEXT
        );
        CREATE TABLE IF NOT EXISTS models_cache (
            id INTEGER PRIMARY KEY CHECK (id = 1),
            json TEXT, fetched_at REAL
        );
        """
    )
    defaults = {
        "api_key": "",
        "default_model": "deepseek-v4.1-flash",
        "strategy": "roundrobin",
        "rotate_proxy": "1",
        "queue_timeout": "60",
        "expose_premium": "1",
    }
    for k, v in defaults.items():
        c.execute("INSERT OR IGNORE INTO settings(key, value) VALUES(?, ?)", (k, v))
    c.commit()


def conn() -> sqlite3.Connection:
    global _conn
    if _conn is None:
        DB_PATH.parent.mkdir(parents=True, exist_ok=True)
        _conn = sqlite3.connect(DB_PATH, check_same_thread=False)
        _conn.row_factory = sqlite3.Row
        _conn.execute("PRAGMA journal_mode=WAL")
        _init_schema(_conn)
    return _conn


def q(sql: str, params: tuple = ()) -> list[dict]:
    with _db_lock:
        cur = conn().execute(sql, params)
        return [dict(r) for r in cur.fetchall()]


def x(sql: str, params: tuple = ()) -> int:
    with _db_lock:
        cur = conn().execute(sql, params)
        conn().commit()
        return cur.lastrowid


def setting(key: str, default: str = "") -> str:
    rows = q("SELECT value FROM settings WHERE key=?", (key,))
    return rows[0]["value"] if rows else default


def set_setting(key: str, value: str) -> None:
    x("INSERT INTO settings(key, value) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value", (key, value))


# ------------------------------------------------------------------------ state
class State:
    def __init__(self) -> None:
        self.lock = asyncio.Lock()
        self.rr = 0
        self.proxy_rr = 0
        self.inflight: set[int] = set()
        self.cooldown: dict[int, float] = {}
        self.pending: dict[str, dict] = {}
        self.clients: dict[str, httpx.AsyncClient] = {}
        self.refresh_task: Optional[asyncio.Task] = None


state = State()


def make_client(proxy_url: str) -> httpx.AsyncClient:
    timeout = httpx.Timeout(15.0, connect=15.0, read=900.0, write=120.0, pool=30.0)
    limits = httpx.Limits(max_connections=100, max_keepalive_connections=20)
    kwargs: dict[str, Any] = {"timeout": timeout, "limits": limits, "follow_redirects": False}
    if proxy_url:
        kwargs["proxy"] = proxy_url
    return httpx.AsyncClient(**kwargs)


def get_client(proxy_url: str) -> httpx.AsyncClient:
    key = proxy_url or ""
    c = state.clients.get(key)
    if c is None or c.is_closed:
        c = make_client(key)
        state.clients[key] = c
    return c


async def close_clients() -> None:
    for c in list(state.clients.values()):
        try:
            await c.aclose()
        except Exception:
            pass
    state.clients.clear()


def pick_proxy() -> str:
    if setting("rotate_proxy", "1") != "1":
        rows = q("SELECT url FROM proxies WHERE enabled=1 ORDER BY id LIMIT 1")
        return rows[0]["url"] if rows else ""
    rows = q("SELECT url FROM proxies WHERE enabled=1 ORDER BY id")
    if not rows:
        return ""
    state.proxy_rr = (state.proxy_rr + 1) % 1_000_000
    return rows[state.proxy_rr % len(rows)]["url"]


async def pick_account(wait_s: float) -> Optional[dict]:
    deadline = time.time() + max(0.0, wait_s)
    while True:
        async with state.lock:
            accs = q("SELECT * FROM accounts WHERE enabled=1 ORDER BY id")
            now = time.time()
            if accs:
                n = len(accs)
                strategy = setting("strategy", "roundrobin")
                if strategy == "least_used":
                    order = sorted(range(n), key=lambda i: (accs[i]["ok_count"], accs[i]["id"]))
                else:
                    order = [(state.rr + i) % n for i in range(n)]
                for idx in order:
                    a = accs[idx]
                    if a["id"] in state.inflight:
                        continue
                    if state.cooldown.get(a["id"], 0) > now:
                        continue
                    state.rr = (idx + 1) % n
                    state.inflight.add(a["id"])
                    return a
        if time.time() >= deadline:
            return None
        await asyncio.sleep(0.15)


def release_account(account_id: int) -> None:
    state.inflight.discard(account_id)


def log_request(account_id: Optional[int], account: str, model: str, status: int, ms: int,
                tokens: int = 0, error: str = "", proxy: str = "") -> None:
    try:
        x(
            "INSERT INTO logs(ts, account_id, account, model, status, ms, tokens, error, proxy) VALUES(?,?,?,?,?,?,?,?,?)",
            (time.time(), account_id, account, model, status, ms, tokens, error[:500], proxy),
        )
        x("DELETE FROM logs WHERE id < (SELECT MAX(id) FROM logs) - 800")
    except Exception:
        pass


# ------------------------------------------------------------------ upstream api
def auth_headers(token: str) -> dict[str, str]:
    return {
        "authorization": f"Bearer {token}",
        "content-type": "application/json",
        "x-client-version": CLI_VERSION,
        "accept": "application/json",
    }


async def fetch_me(token: str, proxy: str = "") -> Optional[dict]:
    client = get_client(proxy)
    try:
        r = await client.get(f"{UPSTREAM}/me", headers={"authorization": f"Bearer {token}", "x-client-version": CLI_VERSION})
        if r.status_code == 200:
            return r.json()
        return {"_error": r.status_code, "_body": r.text[:300]}
    except Exception as e:  # noqa
        return {"_error": -1, "_body": str(e)[:300]}


async def refresh_account_row(acc: dict, proxy: str = "") -> Optional[dict]:
    me = await fetch_me(acc["token"], proxy)
    if not me or "_error" in me:
        return me
    x(
        """UPDATE accounts SET handle=?, email=?, tier=?, user_id=?, credits=?, allowance=?,
           remaining_usd=?, cap_usd=?, refill_at=?, me_at=? WHERE id=?""",
        (
            me.get("handle") or acc.get("handle"),
            me.get("email") or acc.get("email"),
            me.get("tier") or acc.get("tier"),
            me.get("user_id") or acc.get("user_id"),
            int(me.get("remaining_credits_today") or 0),
            int(me.get("allowance_credits") or 0),
            float(me.get("remaining_usd_today") or 0),
            float(me.get("cap_usd_today") or 0),
            me.get("refill_at"),
            time.time(),
            acc["id"],
        ),
    )
    return me


async def get_models(force: bool = False) -> dict:
    row = q("SELECT json, fetched_at FROM models_cache WHERE id=1")
    fresh = bool(row) and (time.time() - row[0]["fetched_at"] < 6 * 3600)
    if fresh and not force:
        return json.loads(row[0]["json"])
    try:
        async with httpx.AsyncClient(timeout=20) as c:
            r = await c.get(f"{UPSTREAM}/client-version", headers={"x-client-version": CLI_VERSION})
            data = r.json()
        payload = {
            "default_model": data.get("default_model"),
            "models": data.get("models", []),
            "fetched_at": time.time(),
        }
        x(
            "INSERT INTO models_cache(id, json, fetched_at) VALUES(1, ?, ?) ON CONFLICT(id) DO UPDATE SET json=excluded.json, fetched_at=excluded.fetched_at",
            (json.dumps(payload), time.time()),
        )
        return payload
    except Exception:
        if row:
            return json.loads(row[0]["json"])
        return {"default_model": "particle", "models": [], "fetched_at": 0}


def resolve_model(model: str) -> str:
    default = setting("default_model", "deepseek-v4.1-flash") or "deepseek-v4.1-flash"
    if not model or model in ("auto", "default"):
        return default
    try:
        cached = q("SELECT json FROM models_cache WHERE id=1")
        if cached:
            ids = {m["id"] for m in json.loads(cached[0]["json"]).get("models", [])}
            if ids and model in ids:
                return model
            if ids and model not in ids:
                return default
    except Exception:
        pass
    return model


# ------------------------------------------------------------------------ errors
def oai_error(status: int, message: str, code: str = "proxy_error", etype: str = "invalid_request_error") -> JSONResponse:
    return JSONResponse(
        status_code=status,
        content={"error": {"message": message, "type": etype, "code": code, "param": None}},
    )


def check_auth(request: Request) -> None:
    key = setting("api_key", "")
    if not key:
        return
    got = request.headers.get("authorization", "")
    if got.lower().startswith("bearer "):
        got = got[7:].strip()
    if got != key and request.headers.get("x-api-key", "") != key:
        raise HTTPException(status_code=401, detail="invalid api key")


def classify_error(status: int, body_text: str) -> tuple[str, str, Optional[float]]:
    """Return (action, code, cooldown_seconds).
    action: 'retry_account' | 'return' | 'disable_account'
    """
    code = ""
    msg = ""
    try:
        j = json.loads(body_text)
        code = j.get("code") or (j.get("error") or {}).get("code") or ""
        msg = j.get("message") or (j.get("error") or {}).get("message") or ""
    except Exception:
        msg = body_text[:300]
    if status == 401 or code == "unauthorized":
        return "disable_account", code or "unauthorized", None
    if code == "concurrent":
        return "retry_account", "concurrent", 0.0
    if code in ("model_requires_credits", "model_at_capacity"):
        return "return", code, None
    if code in ("ads_required",):
        return "retry_account", code, 60.0
    if code in ("region_unavailable", "account_review", "ip_blocked"):
        return "retry_account", code, 300.0
    if status == 429 or code in ("rate_limited", "hourly_ceiling", "global_cap", "allowance_exhausted", "insufficient_credits"):
        return "retry_account", code or "rate_limited", 30.0
    if status >= 500:
        return "retry_account", code or f"http_{status}", 5.0
    return "return", code or f"http_{status}", None


# -------------------------------------------------------------------------- app
app = FastAPI(title="Freepi Proxy", docs_url=None, redoc_url=None)


async def refresher() -> None:
    """Refresh /me for enabled accounts every 90s (round-robin through proxies)."""
    while True:
        try:
            await asyncio.sleep(90)
            rows = q("SELECT * FROM accounts WHERE enabled=1 ORDER BY id")
            for a in rows:
                if a["id"] in state.inflight:
                    continue
                me = await refresh_account_row(a, pick_proxy())
                if isinstance(me, dict) and me.get("_error") == 401:
                    x("UPDATE accounts SET enabled=0, last_error=? WHERE id=?", ("token expired (401)", a["id"]))
                await asyncio.sleep(0.2)
        except asyncio.CancelledError:
            return
        except Exception:
            await asyncio.sleep(5)


@app.on_event("startup")
async def _startup() -> None:
    conn()
    await get_models()
    state.refresh_task = asyncio.create_task(refresher())


@app.on_event("shutdown")
async def _shutdown() -> None:
    if state.refresh_task:
        state.refresh_task.cancel()
    await close_clients()


# ------------------------------------------------------------------- openai api
@app.get("/v1/models")
async def v1_models(request: Request):
    check_auth(request)
    data = await get_models()
    expose_premium = setting("expose_premium", "1") == "1"
    out = []
    now = int(time.time())
    for m in data.get("models", []):
        free = bool(m.get("free"))
        if not free and not expose_premium:
            continue
        out.append(
            {
                "id": m["id"],
                "object": "model",
                "created": now,
                "owned_by": "freepi-free" if free else "freepi-premium",
                "name": m.get("display_name") or m.get("name") or m["id"],
                "free": free,
                "access": m.get("access"),
                "vision": bool(m.get("vision")),
                "usage_x": m.get("usage_x"),
            }
        )
    # free models first
    out.sort(key=lambda m: (0 if m["free"] else 1, m["id"]))
    return {"object": "list", "data": out}


@app.get("/v1/models/{model_id}")
async def v1_model(model_id: str, request: Request):
    check_auth(request)
    r = await v1_models(request)
    for m in r["data"]:
        if m["id"] == model_id:
            return m
    raise HTTPException(404, "model not found")


@app.post("/v1/chat/completions")
async def chat_completions(request: Request):
    check_auth(request)
    try:
        body = await request.json()
    except Exception:
        return oai_error(400, "invalid JSON body")
    if not isinstance(body, dict) or "messages" not in body:
        return oai_error(400, "missing 'messages'")

    raw_model = str(body.get("model") or "")
    model = resolve_model(raw_model)
    body["model"] = model
    stream = bool(body.get("stream"))
    queue_timeout = float(setting("queue_timeout", "60") or 60)

    attempts = 0
    tried: list[int] = []
    last_err: Optional[tuple[int, str, str]] = None
    deadline = time.time() + queue_timeout + 5

    while time.time() < deadline:
        acc = await pick_account(max(0.0, deadline - time.time()))
        if acc is None:
            break
        tried.append(acc["id"])
        attempts += 1
        proxy = pick_proxy()
        client = get_client(proxy)
        started = time.time()
        headers = auth_headers(acc["token"])
        try:
            if stream:
                req = client.build_request("POST", f"{UPSTREAM}/v1/chat/completions", json=body, headers=headers)
                resp = await client.send(req, stream=True)
                if resp.status_code == 200:
                    x("UPDATE accounts SET last_used=?, ok_count=ok_count+1, last_error=NULL WHERE id=?", (started, acc["id"]))

                    async def gen(r=resp, aid=acc["id"], aname=acc["handle"] or str(acc["id"]), m=model, px=proxy, t0=started):
                        try:
                            async for chunk in r.aiter_raw():
                                if chunk:
                                    yield chunk
                        except Exception:
                            pass
                        finally:
                            try:
                                await r.aclose()
                            except Exception:
                                pass
                            release_account(aid)
                            log_request(aid, aname, m, 200, int((time.time() - t0) * 1000), 0, "", px)

                    return StreamingResponse(
                        gen(),
                        media_type="text/event-stream",
                        headers={"cache-control": "no-cache", "x-accel-buffering": "no"},
                    )
                text = (await resp.aread()).decode("utf-8", "replace")
                await resp.aclose()
                status = resp.status_code
            else:
                resp = await client.post(f"{UPSTREAM}/v1/chat/completions", json=body, headers=headers)
                status = resp.status_code
                text = resp.text
                if status == 200:
                    try:
                        data = resp.json()
                    except Exception:
                        data = None
                    if data is not None:
                        tokens = int(((data.get("usage") or {}).get("total_tokens")) or 0)
                        x("UPDATE accounts SET last_used=?, ok_count=ok_count+1, last_error=NULL WHERE id=?", (started, acc["id"]))
                        release_account(acc["id"])
                        log_request(acc["id"], acc["handle"] or str(acc["id"]), model, 200,
                                    int((time.time() - started) * 1000), tokens, "", proxy)
                        return JSONResponse(data)
                    text = "upstream returned invalid JSON"
                    status = 502
        except (httpx.TimeoutException, httpx.TransportError, httpx.ProxyError) as e:
            release_account(acc["id"])
            log_request(acc["id"], acc["handle"] or str(acc["id"]), model, 502,
                        int((time.time() - started) * 1000), 0, f"{type(e).__name__}: {e}"[:200], proxy)
            x("UPDATE accounts SET err_count=err_count+1 WHERE id=?", (acc["id"],))
            last_err = (502, "upstream_unreachable", f"{type(e).__name__}: {e}"[:200])
            if proxy:
                x("UPDATE proxies SET last_error=? WHERE url=?", (str(e)[:200], proxy))
            continue

        action, code, cooldown = classify_error(status, text)
        ms = int((time.time() - started) * 1000)
        log_request(acc["id"], acc["handle"] or str(acc["id"]), model, status, ms, 0, code or text[:150], proxy)
        x("UPDATE accounts SET err_count=err_count+1, last_error=? WHERE id=?", (f"HTTP {status} {code}", acc["id"]))
        release_account(acc["id"])

        if action == "disable_account":
            x("UPDATE accounts SET enabled=0, last_error=? WHERE id=?", ("token invalid (401)", acc["id"]))
            last_err = (status, code, text)
            continue
        if action == "retry_account":
            if cooldown:
                state.cooldown[acc["id"]] = time.time() + cooldown
            last_err = (status, code, text)
            if code == "concurrent":
                await asyncio.sleep(0.05)
            continue
        # return to client
        if code == "model_requires_credits":
            return oai_error(403, "model butuh premium credits. Pakai salah satu model free: particle, deepseek-v4.1-flash, glm-5.3-flash", code)
        if code == "model_at_capacity":
            return oai_error(409, "model sedang penuh, coba lagi atau ganti model", code)
        try:
            j = json.loads(text)
            return JSONResponse(status_code=status, content=j)
        except Exception:
            return oai_error(status if status >= 400 else 502, text[:500] or "upstream error", code)

    if last_err:
        st, code, text = last_err
        msg = f"semua akun gagal ({attempts} percobaan), error terakhir: {code}"
        return oai_error(429 if st == 429 else st, msg, code)
    return oai_error(503, "tidak ada akun aktif. Tambahkan akun lewat web UI atau import dari CLI.", "no_accounts")


# ------------------------------------------------------------------- management
def account_public(a: dict) -> dict:
    return {
        "id": a["id"],
        "label": a.get("label") or "",
        "handle": a.get("handle") or "",
        "email": a.get("email") or "",
        "tier": a.get("tier") or "",
        "user_id": a.get("user_id") or "",
        "credits": a.get("credits") or 0,
        "allowance": a.get("allowance") or 0,
        "remaining_usd": a.get("remaining_usd") or 0,
        "cap_usd": a.get("cap_usd") or 0,
        "refill_at": a.get("refill_at") or "",
        "enabled": bool(a.get("enabled")),
        "created_at": a.get("created_at"),
        "last_used": a.get("last_used"),
        "last_error": a.get("last_error") or "",
        "ok_count": a.get("ok_count") or 0,
        "err_count": a.get("err_count") or 0,
        "me_at": a.get("me_at") or 0,
        "token_tail": (a.get("token") or "")[-10:],
        "cooldown": max(0, int(state.cooldown.get(a["id"], 0) - time.time())),
        "inflight": a["id"] in state.inflight,
    }


@app.get("/api/status")
async def api_status():
    accs = q("SELECT * FROM accounts ORDER BY id")
    proxies = q("SELECT * FROM proxies ORDER BY id")
    now = time.time()
    day_start = now - (now % 86400)
    today = q("SELECT COUNT(*) c, COALESCE(SUM(tokens),0) t, COALESCE(SUM(CASE WHEN status=200 THEN 1 ELSE 0 END),0) ok FROM logs WHERE ts > ?", (day_start,))
    return {
        "accounts_total": len(accs),
        "accounts_active": sum(1 for a in accs if a["enabled"]),
        "accounts_ok": sum(1 for a in accs if a["enabled"] and not a["last_error"]),
        "proxies_total": len(proxies),
        "proxies_active": sum(1 for p in proxies if p["enabled"]),
        "requests_today": today[0]["c"] if today else 0,
        "tokens_today": today[0]["t"] if today else 0,
        "ok_today": today[0]["ok"] if today else 0,
        "credits_total": sum((a["credits"] or 0) for a in accs if a["enabled"]),
        "default_model": setting("default_model", ""),
        "strategy": setting("strategy", "roundrobin"),
        "rotate_proxy": setting("rotate_proxy", "1") == "1",
        "api_key": setting("api_key", ""),
        "expose_premium": setting("expose_premium", "1") == "1",
        "queue_timeout": setting("queue_timeout", "60"),
    }


@app.get("/api/accounts")
async def api_accounts():
    return [account_public(a) for a in q("SELECT * FROM accounts ORDER BY id")]


@app.post("/api/accounts/login/start")
async def api_login_start(payload: Optional[dict] = None):
    label = (payload or {}).get("label", "") if isinstance(payload, dict) else ""
    client = get_client(pick_proxy())
    try:
        r = await client.post(f"{UPSTREAM}/auth/github/device", json={"poll_secret": True},
                              headers={"content-type": "application/json"})
    except Exception as e:
        return oai_error(502, f"gagal menghubungi freepi: {e}")
    if r.status_code != 200:
        return oai_error(502, f"device flow gagal: HTTP {r.status_code} {r.text[:200]}")
    d = r.json()
    sid = d["session_id"]
    # consent wajib sebelum polling token
    try:
        await client.post(f"{UPSTREAM}/auth/consent", json={"session_id": sid, "consent_version": CONSENT_VERSION},
                          headers={"content-type": "application/json"})
    except Exception:
        pass
    state.pending[sid] = {"poll_secret": d.get("poll_secret"), "created": time.time(), "label": label}
    return {
        "session_id": sid,
        "user_code": d.get("user_code"),
        "verification_uri": d.get("verification_uri"),
        "verification_uri_complete": d.get("verification_uri_complete"),
        "interval": d.get("interval", 5),
        "expires_in": d.get("expires_in", 900),
    }


@app.get("/api/accounts/login/poll")
async def api_login_poll(session_id: str = Query(...)):
    p = state.pending.get(session_id)
    if not p:
        return oai_error(404, "session login tidak dikenal / kadaluarsa")
    client = get_client(pick_proxy())
    payload = {"session_id": session_id}
    if p.get("poll_secret"):
        payload["poll_secret"] = p["poll_secret"]
    try:
        r = await client.post(f"{UPSTREAM}/auth/token", json=payload, headers={"content-type": "application/json"})
    except Exception as e:
        return {"status": "pending", "detail": str(e)[:120]}
    try:
        d = r.json()
    except Exception:
        return {"status": "pending", "detail": f"HTTP {r.status_code}"}
    if r.status_code != 200:
        code = d.get("code") or ""
        if code in ("expired", "expired_token"):
            state.pending.pop(session_id, None)
            return {"status": "expired"}
        return {"status": "pending", "detail": d.get("message") or f"HTTP {r.status_code}"}
    if "token" in d:
        token = d["token"]
        me = await fetch_me(token) or {}
        if "_error" in me:
            return oai_error(502, f"token didapat tapi /me gagal: {me}")
        now = time.time()
        x(
            """INSERT INTO accounts(token, user_id, handle, email, tier, credits, allowance, remaining_usd, cap_usd,
               refill_at, enabled, created_at, me_at, label)
               VALUES(?,?,?,?,?,?,?,?,?,?,1,?,?,?)
               ON CONFLICT(token) DO UPDATE SET enabled=1, last_error=NULL,
                 handle=excluded.handle, email=excluded.email, tier=excluded.tier""",
            (
                token, me.get("user_id"), me.get("handle"), me.get("email"), me.get("tier"),
                int(me.get("remaining_credits_today") or 0), int(me.get("allowance_credits") or 0),
                float(me.get("remaining_usd_today") or 0), float(me.get("cap_usd_today") or 0),
                me.get("refill_at"), now, now, p.get("label", ""),
            ),
        )
        state.pending.pop(session_id, None)
        rows = q("SELECT * FROM accounts WHERE token=?", (token,))
        return {"status": "done", "account": account_public(rows[0]) if rows else None}
    return {"status": "pending", "detail": d.get("status") or "menunggu"}


@app.post("/api/accounts/import-cli")
async def api_import_cli():
    if not CLI_CRED_PATH.exists():
        return oai_error(404, f"tidak ada {CLI_CRED_PATH}. Login dulu dengan `free-pi-cli`.")
    try:
        token = json.loads(CLI_CRED_PATH.read_text())["token"]
    except Exception as e:
        return oai_error(400, f"gagal baca credentials: {e}")
    me = await fetch_me(token) or {}
    if "_error" in me:
        return oai_error(400, f"token CLI tidak valid: {me}")
    now = time.time()
    x(
        """INSERT INTO accounts(token, user_id, handle, email, tier, credits, allowance, remaining_usd, cap_usd,
           refill_at, enabled, created_at, me_at, label)
           VALUES(?,?,?,?,?,?,?,?,?,?,1,?,?,?)
           ON CONFLICT(token) DO UPDATE SET enabled=1, last_error=NULL,
             handle=excluded.handle, email=excluded.email, tier=excluded.tier""",
        (
            token, me.get("user_id"), me.get("handle"), me.get("email"), me.get("tier"),
            int(me.get("remaining_credits_today") or 0), int(me.get("allowance_credits") or 0),
            float(me.get("remaining_usd_today") or 0), float(me.get("cap_usd_today") or 0),
            me.get("refill_at"), now, now, "cli",
        ),
    )
    rows = q("SELECT * FROM accounts WHERE token=?", (token,))
    return {"ok": True, "account": account_public(rows[0])}


@app.post("/api/accounts/{aid}/refresh")
async def api_account_refresh(aid: int):
    rows = q("SELECT * FROM accounts WHERE id=?", (aid,))
    if not rows:
        raise HTTPException(404, "akun tidak ditemukan")
    me = await refresh_account_row(rows[0], pick_proxy())
    if me and me.get("_error") == 401:
        x("UPDATE accounts SET enabled=0, last_error=? WHERE id=?", ("token invalid (401)", aid))
    rows = q("SELECT * FROM accounts WHERE id=?", (aid,))
    return {"ok": not (me and "_error" in me), "account": account_public(rows[0]), "me": me if not (me and "_error" in me) else me}


@app.post("/api/accounts/{aid}/test")
async def api_account_test(aid: int):
    rows = q("SELECT * FROM accounts WHERE id=?", (aid,))
    if not rows:
        raise HTTPException(404, "akun tidak ditemukan")
    acc = rows[0]
    model = setting("default_model", "deepseek-v4.1-flash")
    proxy = pick_proxy()
    client = get_client(proxy)
    body = {"model": model, "messages": [{"role": "user", "content": "Reply with exactly: OK"}], "max_tokens": 8, "stream": False}
    t0 = time.time()
    try:
        r = await client.post(f"{UPSTREAM}/v1/chat/completions", json=body, headers=auth_headers(acc["token"]))
        ms = int((time.time() - t0) * 1000)
        if r.status_code == 200:
            d = r.json()
            content = ((d.get("choices") or [{}])[0].get("message") or {}).get("content")
            x("UPDATE accounts SET ok_count=ok_count+1, last_error=NULL WHERE id=?", (aid,))
            log_request(aid, acc["handle"] or str(aid), model, 200, ms, int((d.get("usage") or {}).get("total_tokens") or 0), "", proxy)
            return {"ok": True, "ms": ms, "reply": content, "model": d.get("model")}
        action, code, _ = classify_error(r.status_code, r.text)
        log_request(aid, acc["handle"] or str(aid), model, r.status_code, ms, 0, code, proxy)
        if action == "disable_account":
            x("UPDATE accounts SET enabled=0, last_error=? WHERE id=?", ("token invalid (401)", aid))
        return {"ok": False, "status": r.status_code, "code": code, "body": r.text[:300], "ms": ms}
    except Exception as e:
        return {"ok": False, "error": f"{type(e).__name__}: {e}"[:300]}


@app.post("/api/accounts/{aid}/toggle")
async def api_account_toggle(aid: int):
    rows = q("SELECT * FROM accounts WHERE id=?", (aid,))
    if not rows:
        raise HTTPException(404, "akun tidak ditemukan")
    new = 0 if rows[0]["enabled"] else 1
    x("UPDATE accounts SET enabled=?, last_error=CASE WHEN ?=1 THEN NULL ELSE last_error END WHERE id=?", (new, new, aid))
    rows = q("SELECT * FROM accounts WHERE id=?", (aid,))
    return {"ok": True, "account": account_public(rows[0])}


@app.patch("/api/accounts/{aid}")
async def api_account_patch(aid: int, payload: dict):
    label = str(payload.get("label", ""))[:60]
    x("UPDATE accounts SET label=? WHERE id=?", (label, aid))
    rows = q("SELECT * FROM accounts WHERE id=?", (aid,))
    if not rows:
        raise HTTPException(404, "akun tidak ditemukan")
    return {"ok": True, "account": account_public(rows[0])}


@app.delete("/api/accounts/{aid}")
async def api_account_delete(aid: int):
    x("DELETE FROM accounts WHERE id=?", (aid,))
    return {"ok": True}


@app.get("/api/models")
async def api_models(force: bool = False):
    data = await get_models(force=force)
    out = []
    for m in data.get("models", []):
        out.append({
            "id": m["id"],
            "name": m.get("display_name") or m.get("name") or m["id"],
            "full_name": m.get("name") or m["id"],
            "free": bool(m.get("free")),
            "access": m.get("access"),
            "vision": bool(m.get("vision")),
            "usage_x": m.get("usage_x"),
            "section": m.get("section") or "",
            "note": m.get("note"),
        })
    out.sort(key=lambda m: (0 if m["free"] else 1, m["id"]))
    return {"default_model": setting("default_model", "") or data.get("default_model"), "models": out, "fetched_at": data.get("fetched_at")}


@app.get("/api/proxies")
async def api_proxies():
    return q("SELECT id, url, label, enabled, last_ok, last_error, created_at FROM proxies ORDER BY id")


@app.post("/api/proxies")
async def api_proxy_add(payload: dict):
    url = str(payload.get("url", "")).strip()
    label = str(payload.get("label", "")).strip()[:60]
    if not url:
        return oai_error(400, "url proxy kosong")
    if "://" not in url:
        url = "http://" + url
    scheme = url.split("://", 1)[0].lower()
    if scheme not in ("http", "https", "socks5", "socks5h", "socks4", "socks4a"):
        return oai_error(400, f"skema proxy tidak didukung: {scheme}")
    try:
        x("INSERT INTO proxies(url, label, enabled, created_at) VALUES(?,?,1,?)", (url, label, time.time()))
    except sqlite3.IntegrityError:
        return oai_error(409, "proxy sudah ada")
    return {"ok": True}


@app.post("/api/proxies/{pid}/test")
async def api_proxy_test(pid: int):
    rows = q("SELECT * FROM proxies WHERE id=?", (pid,))
    if not rows:
        raise HTTPException(404, "proxy tidak ditemukan")
    url = rows[0]["url"]
    t0 = time.time()
    try:
        async with httpx.AsyncClient(proxy=url, timeout=15) as c:
            r = await c.get("https://api.freepi.ai/client-version", headers={"x-client-version": CLI_VERSION})
            ip = ""
            try:
                r2 = await c.get("https://api.ipify.org?format=json", timeout=10)
                ip = r2.json().get("ip", "")
            except Exception:
                pass
        ok = r.status_code == 200
        ms = int((time.time() - t0) * 1000)
        x("UPDATE proxies SET last_ok=?, last_error=? WHERE id=?", (time.time() if ok else 0, None if ok else f"HTTP {r.status_code}", pid))
        return {"ok": ok, "status": r.status_code, "ms": ms, "ip": ip}
    except Exception as e:
        x("UPDATE proxies SET last_ok=0, last_error=? WHERE id=?", (str(e)[:200], pid))
        return {"ok": False, "error": f"{type(e).__name__}: {e}"[:300]}


@app.post("/api/proxies/{pid}/toggle")
async def api_proxy_toggle(pid: int):
    rows = q("SELECT * FROM proxies WHERE id=?", (pid,))
    if not rows:
        raise HTTPException(404, "proxy tidak ditemukan")
    x("UPDATE proxies SET enabled=? WHERE id=?", (0 if rows[0]["enabled"] else 1, pid))
    return {"ok": True}


@app.delete("/api/proxies/{pid}")
async def api_proxy_delete(pid: int):
    x("DELETE FROM proxies WHERE id=?", (pid,))
    return {"ok": True}


@app.get("/api/logs")
async def api_logs(limit: int = 100):
    rows = q("SELECT * FROM logs ORDER BY id DESC LIMIT ?", (max(1, min(limit, 500)),))
    return rows


@app.get("/api/settings")
async def api_settings_get():
    return {r["key"]: r["value"] for r in q("SELECT key, value FROM settings")}


@app.post("/api/settings")
async def api_settings_set(payload: dict):
    allowed = {"api_key", "default_model", "strategy", "rotate_proxy", "queue_timeout", "expose_premium"}
    for k, v in payload.items():
        if k in allowed:
            set_setting(k, str(v))
    return {"ok": True, "settings": {r["key"]: r["value"] for r in q("SELECT key, value FROM settings")}}


@app.post("/api/apikey/generate")
async def api_apikey_generate():
    key = "sk-freepi-" + secrets.token_hex(20)
    set_setting("api_key", key)
    return {"ok": True, "api_key": key}


@app.get("/", response_class=HTMLResponse)
async def index():
    return FileResponse(STATIC_DIR / "index.html")
