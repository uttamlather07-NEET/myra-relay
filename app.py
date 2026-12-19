"""
relay/app.py - MYRA JOIN RELAY (runs on Render, near Telegram).

Telegram sends Myra's updates HERE (webhook). For a join request this service sends the welcome DM at once (from a data centre, a few
milliseconds from Telegram), then queues the update. Myra on your tablet fetches her updates from this service with the normal
getUpdates call (the tablet patch handles that), so every other update reaches her exactly as before.

 * /health                         -> "ok"  (point a free uptime monitor here every 5 minutes so Render never puts the service to sleep)
 * /hook/<secret>                  -> Telegram's webhook (secret path + secret header are both checked)
 * /bot<TOKEN>/getUpdates          -> the tablet's long poll (same shape as Telegram's)
 * /bot<TOKEN>/relayConfig         -> the tablet pushes the welcome text + which groups to DM (every ~45 s)
 * /bot<TOKEN>/relayStatus         -> counters, for debugging

Safe by design: a group the tablet has not told the relay about gets NO relay DM (the tablet's normal sender handles it); a failed relay
DM is marked so the tablet retries it itself; the webhook is only (re)set while the tablet is polling.
Env: BOT_TOKEN (Myra's token) is required. PUBLIC_URL is read from Render's RENDER_EXTERNAL_URL automatically.
"""
import asyncio
import hashlib
import hmac
import html
import json
import logging
import os
import time

from aiohttp import ClientSession, ClientTimeout, TCPConnector, web

log = logging.getLogger("relay")
TOKEN = (os.environ.get("BOT_TOKEN") or "").strip()
TG = (os.getenv("TG_API_BASE") or "https://api.telegram.org").rstrip("/")
PUBLIC = (os.getenv("PUBLIC_URL") or os.getenv("RENDER_EXTERNAL_URL") or "").rstrip("/")
SECRET = hashlib.sha256(("relay-hook:" + TOKEN).encode()).hexdigest()[:48]
BURST, RATE = 25, 28.0
REPEAT_GAP = 20.0
QUEUE_MAX = 3000


class State:
    def __init__(self):
        self.cfg = {"enabled": False, "allow": {}, "template": None, "template_auto": None}
        self.cfg_at = 0.0
        self.queue = []                       # [(update_id, update dict)] sorted
        self.cond = None
        self.last_poll = 0.0
        self.allowed = None
        self.tokens, self.refilled, self.blocked_until = float(BURST), time.monotonic(), 0.0
        self.recent = {}
        self.stats = {"hooks": 0, "dm_sent": 0, "dm_other": 0, "polls": 0, "last_dm_ms": 0.0, "hook_error": ""}
        self.session = None


S = State()


def _first_name(user) -> str:
    return html.escape(((user or {}).get("first_name") or "friend").strip()[:40] or "friend")


async def tg_call(method: str, payload: dict, timeout: float = 10.0):
    async with S.session.post(f"{TG}/bot{TOKEN}/{method}", json=payload, timeout=ClientTimeout(total=timeout)) as r:
        try:
            data = await r.json(content_type=None)
        except Exception:
            data = {}
        return r.status, data


async def pace() -> None:
    while True:
        now = time.monotonic()
        if now < S.blocked_until:
            await asyncio.sleep(S.blocked_until - now)
            continue
        S.tokens = min(float(BURST), S.tokens + (now - S.refilled) * RATE)
        S.refilled = now
        if S.tokens >= 1:
            S.tokens -= 1
            return
        await asyncio.sleep((1 - S.tokens) / RATE)


async def maybe_dm(req: dict) -> str:
    """-> 'sent' or why not. The tablet only trusts 'sent'; anything else it handles itself."""
    cfg = S.cfg
    if not cfg.get("enabled"):
        return "off"
    user, chat = req.get("from") or {}, req.get("chat") or {}
    if user.get("is_bot") or not user.get("id"):
        return "bot"
    info = (cfg.get("allow") or {}).get(str(chat.get("id")))
    if info is None:
        return "skip"
    key, now = (chat.get("id"), user.get("id")), time.monotonic()
    if now - S.recent.get(key, -1e9) < REPEAT_GAP:
        return "dup"
    if len(S.recent) > 5000:
        S.recent.clear()
    S.recent[key] = now
    template = (cfg.get("template_auto") if info.get("auto") and cfg.get("template_auto") else cfg.get("template"))
    if not template:
        return "skip"
    try:
        text = template.format(name=_first_name(user), group=html.escape(chat.get("title") or "our group"))
    except Exception:
        return "error"
    payload = {"chat_id": req.get("user_chat_id") or user["id"], "text": text, "parse_mode": "HTML",
               "link_preview_options": {"is_disabled": True}}
    for i in range(3):
        try:
            await pace()
            status, data = await tg_call("sendMessage", payload, 8.0)
        except Exception as e:                      # network: retry fast, the join window is 5 minutes
            log.info("DM network trouble (%s)", e)
            await asyncio.sleep(0.3 * 2 ** i)
            continue
        if status == 200 and data.get("ok"):
            return "sent"
        desc = str(data.get("description", "")).lower()
        if status == 429:
            wait = float((data.get("parameters") or {}).get("retry_after", 2)) + 0.2
            S.blocked_until = max(S.blocked_until, time.monotonic() + wait)
            return "flood"
        if status == 403:
            return "refused"
        if status == 400 and "parse" in desc:
            payload = {**payload, "text": f"Hi {user.get('first_name', '')}! Your request to join {chat.get('title', '')} is in 💌"}
            payload.pop("parse_mode", None)
            continue
        return "error"
    return "network"


async def _push(update: dict) -> None:
    uid = update.get("update_id")
    if uid is None or any(q[0] == uid for q in S.queue):
        return
    S.queue.append((uid, update))
    S.queue.sort(key=lambda q: q[0])
    if len(S.queue) > QUEUE_MAX:
        del S.queue[: len(S.queue) - QUEUE_MAX]
    async with S.cond:
        S.cond.notify_all()


async def process(update: dict) -> None:
    try:
        req = update.get("chat_join_request")
        if req:
            t0 = time.monotonic()
            result = await maybe_dm(req)
            req["relay_dm"] = result
            req["relay_dm_at"] = time.time()          # when the DM call finished: the tablet reports THIS, not when it fetched the update
            if result == "sent":
                S.stats["dm_sent"] += 1
                S.stats["last_dm_ms"] = round((time.monotonic() - t0) * 1000, 1)
            else:
                S.stats["dm_other"] += 1
            log.info("join request %s/%s -> relay DM: %s (%.0f ms)", (req.get("chat") or {}).get("id"),
                     (req.get("from") or {}).get("id"), result, (time.monotonic() - t0) * 1000)
    except Exception:
        log.exception("relay DM failed")
    await _push(update)


async def on_hook(request: web.Request) -> web.Response:
    if not hmac.compare_digest(request.match_info["secret"], SECRET) or \
            not hmac.compare_digest(request.headers.get("X-Telegram-Bot-Api-Secret-Token", ""), SECRET):
        return web.Response(status=403)
    try:
        update = await request.json()
    except Exception:
        return web.Response(status=400)
    S.stats["hooks"] += 1
    asyncio.ensure_future(process(update))           # answer Telegram at once; the DM runs in parallel
    return web.Response(text="ok")


async def _body(request) -> dict:
    try:
        return await request.json()
    except Exception:
        try:
            return dict(await request.post())
        except Exception:
            return {}


async def on_method(request: web.Request) -> web.Response:
    if not hmac.compare_digest(request.match_info["token"], TOKEN):
        return web.json_response({"ok": False, "error_code": 401, "description": "Unauthorized"}, status=401)
    method = request.match_info["method"]
    if method == "getUpdates":
        return await get_updates(request)
    if method == "relayConfig":
        body = await _body(request)
        allow = body.get("allow")
        if not isinstance(allow, dict):
            return web.json_response({"ok": False, "description": "bad config"}, status=400)
        S.cfg = {"enabled": bool(body.get("enabled")), "allow": {str(k): (v if isinstance(v, dict) else {}) for k, v in allow.items()},
                 "template": body.get("template"), "template_auto": body.get("template_auto")}
        S.cfg_at = time.time()
        return web.json_response({"ok": True, "result": {"groups": len(S.cfg["allow"])}})
    if method == "relayStatus":
        return web.json_response({"ok": True, "result": {**S.stats, "queued": len(S.queue), "cfg_groups": len(S.cfg["allow"]),
                                                          "cfg_age": round(time.time() - S.cfg_at, 1) if S.cfg_at else None,
                                                          "poll_age": round(time.time() - S.last_poll, 1) if S.last_poll else None}})
    return web.json_response({"ok": False, "error_code": 404, "description": "Not Found"}, status=404)


async def get_updates(request: web.Request) -> web.Response:
    p = await _body(request)
    S.last_poll = time.time()
    S.stats["polls"] += 1
    if p.get("allowed_updates") is not None:
        al = p["allowed_updates"]
        if isinstance(al, str):
            try:
                al = json.loads(al)
            except Exception:
                al = None
        S.allowed = al
    try:
        offset = int(p["offset"]) if p.get("offset") not in (None, "") else None
        limit = max(1, min(int(p.get("limit") or 100), 100))
        timeout = max(0.0, min(float(p.get("timeout") or 0), 50.0))
    except (TypeError, ValueError):
        return web.json_response({"ok": False, "description": "bad parameters"}, status=400)
    if offset is not None:
        if offset < 0:
            S.queue[:] = S.queue[offset:]
        else:
            S.queue[:] = [q for q in S.queue if q[0] >= offset]        # everything below the offset is acknowledged
    deadline = time.monotonic() + timeout
    while True:
        items = S.queue[:limit]
        left = deadline - time.monotonic()
        if items or left <= 0:
            break
        try:
            async with S.cond:
                await asyncio.wait_for(S.cond.wait(), left)
        except asyncio.TimeoutError:
            break
    return web.json_response({"ok": True, "result": [u for _, u in items]})


async def keeper(app) -> None:
    """Keeps the Telegram connection warm and (only while the tablet is polling) makes sure the webhook points here."""
    while True:
        try:
            await tg_call("getMe", {}, 8.0)
            if PUBLIC and time.time() - S.last_poll < 150:
                _, d = await tg_call("getWebhookInfo", {}, 8.0)
                info = d.get("result") or {}
                S.stats["hook_error"] = info.get("last_error_message", "")
                want = f"{PUBLIC}/hook/{SECRET}"
                stale = info.get("url") != want or (S.allowed is not None and info.get("allowed_updates") is not None
                                                    and sorted(info["allowed_updates"]) != sorted(S.allowed))
                if stale:
                    payload = {"url": want, "secret_token": SECRET, "max_connections": 40, "drop_pending_updates": False}
                    if S.allowed is not None:
                        payload["allowed_updates"] = S.allowed
                    st, r = await tg_call("setWebhook", payload, 10.0)
                    log.info("setWebhook -> %s %s", st, r.get("description", ""))
        except Exception as e:
            log.warning("keeper: %s", e)
        await asyncio.sleep(20)


async def on_health(request):
    return web.Response(text="ok")


async def _start(app):
    S.cond = asyncio.Condition()
    S.session = ClientSession(connector=TCPConnector(limit=30, keepalive_timeout=120, ttl_dns_cache=300))
    app["keeper"] = asyncio.ensure_future(keeper(app))


async def _stop(app):
    app["keeper"].cancel()
    await S.session.close()


def make_app() -> web.Application:
    app = web.Application(client_max_size=4 * 1024 * 1024)
    app.router.add_get("/", on_health)
    app.router.add_get("/health", on_health)
    app.router.add_post("/hook/{secret}", on_hook)
    app.router.add_route("*", "/bot{token}/{method}", on_method)
    app.on_startup.append(_start)
    app.on_cleanup.append(_stop)
    return app


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    if not TOKEN:
        raise SystemExit("BOT_TOKEN is not set")
    web.run_app(make_app(), host="0.0.0.0", port=int(os.getenv("PORT") or 10000), access_log=None)
