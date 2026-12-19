# GitHub repository URL preserved per configuration: https://github.com/bahrambahrambahram1234-jpg/mmmddd/tree/main
import asyncio
import sys
if __name__ == '__main__':
    sys.modules['main'] = sys.modules[__name__]  # share state with both transport modules
import ip_slots
import json
import os
import html
import hashlib
import secrets
import uuid
import time
import re
import base64
import sqlite3
import socket
from datetime import datetime, timezone, timedelta
from urllib.parse import quote
from collections import deque, defaultdict

from fastapi import FastAPI, Request, HTTPException, WebSocket, WebSocketDisconnect, Depends
from fastapi.responses import Response, HTMLResponse, JSONResponse
from fastapi.middleware.cors import CORSMiddleware
from fastapi.staticfiles import StaticFiles
import uvicorn
import httpx
import logging
import psutil

try:
    import telebot
    from telebot.async_telebot import AsyncTeleBot
    from telebot import types
    TELEBOT_AVAILABLE = True
except ImportError:
    TELEBOT_AVAILABLE = False
    print("WARNING: Please install pyTelegramBotAPI to enable the Telegram Bot: pip install pyTelegramBotAPI")

log_queue = deque(maxlen=150)

class QueueHandler(logging.Handler):
    def emit(self, record):
        try:
            msg = self.format(record)
            log_queue.append(msg)
        except Exception:
            pass

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("エムエムディー-Gateway")

q_handler = QueueHandler()
q_handler.setFormatter(logging.Formatter("%(asctime)s [%(levelname)s] %(message)s"))
logger.addHandler(q_handler)
logging.getLogger("uvicorn.error").addHandler(q_handler)
logging.getLogger("uvicorn.access").addHandler(q_handler)

app = FastAPI(title="エムエムディー Panel", docs_url=None, redoc_url=None)

# Bump this on every release so the dashboard can notify already-open sessions
# that a new version is available / was just applied.
PANEL_VERSION = "1.1.0"

# GitHub repo checked for update notifications
GITHUB_REPO = "bahrambahrambahram1234-jpg/mmmddd"

async def check_github_latest(force: bool = False) -> dict:
    """Fetches the latest release tag from GitHub, caches in SQLite.
    Only actually calls the API if force=True or no cached data exists."""
    conn = get_db()
    try:
        cur = conn.execute("SELECT latest_tag, latest_url, checked_at FROM github_cache WHERE id = 1")
        row = cur.fetchone()
    finally:
        conn.close()

    now = time.time()
    cached_tag = row["latest_tag"] if row else None
    cached_url = row["latest_url"] if row else None
    cached_at = row["checked_at"] if row else 0

    if not force and cached_tag and (now - cached_at) < 60:
        return {"tag": cached_tag, "url": cached_url, "checked_at": cached_at}

    global http_client
    if http_client is None:
        return {"tag": cached_tag, "url": cached_url, "checked_at": cached_at}

    new_tag = cached_tag
    new_url = cached_url
    try:
        r = await http_client.get(
            f"https://api.github.com/repos/{GITHUB_REPO}/releases/latest",
            headers={"Accept": "application/vnd.github+json"},
        )
        if r.status_code == 200:
            data = r.json()
            new_tag = data.get("tag_name") or data.get("name")
            new_url = data.get("html_url")
        else:
            r2 = await http_client.get(f"https://api.github.com/repos/{GITHUB_REPO}/commits/main")
            if r2.status_code == 200:
                data2 = r2.json()
                sha = data2.get("sha") or ""
                new_tag = sha[:7] if sha else cached_tag
                new_url = f"https://github.com/{GITHUB_REPO}/commit/{sha}" if sha else cached_url
    except Exception as e:
        logger.warning(f"GitHub version check failed: {e}")

    conn = get_db()
    try:
        conn.execute("INSERT OR REPLACE INTO github_cache (id, latest_tag, latest_url, checked_at) VALUES (1, ?, ?, ?)",
                     (new_tag, new_url, now))
        conn.commit()
    finally:
        conn.close()

    # Create notification if a new version is detected
    if new_tag and new_tag != cached_tag and cached_tag:
        await create_notification(
            type="update",
            title=f"New version: {new_tag}",
            message=f"Panel version {cached_tag} → {new_tag} is available on GitHub.",
            link=new_url,
        )

    return {"tag": new_tag, "url": new_url, "checked_at": now}

async def usage_cache_updater_loop():
    while True:
        try:
            await _refresh_usage()
        except Exception:
            logger.exception("Usage refresh failed")
        await asyncio.sleep(30)

async def github_check_loop():
    """Background task: check GitHub every 60 seconds for new releases."""
    await asyncio.sleep(10)  # initial delay
    while True:
        try:
            await check_github_latest(force=True)
        except Exception as e:
            logger.warning(f"GitHub periodic check error: {e}")
        await asyncio.sleep(60)


# ── Notifications ────────────────────────────────────────────────────────

async def create_notification(type: str, title: str, message: str, link: str | None = None):
    conn = get_db()
    try:
        conn.execute(
            "INSERT INTO notifications (type, title, message, link, created_at) VALUES (?, ?, ?, ?, ?)",
            (type, title, message, link, datetime.now(timezone.utc).isoformat()),
        )
        conn.commit()
    except Exception as e:
        logger.error(f"Error creating notification: {e}")
    finally:
        conn.close()

async def get_unread_notification_count() -> int:
    conn = get_db()
    try:
        cur = conn.execute("SELECT COUNT(*) as cnt FROM notifications WHERE seen = 0")
        row = cur.fetchone()
        return row["cnt"] if row else 0
    finally:
        conn.close()

async def get_notifications(limit: int = 50) -> list:
    conn = get_db()
    try:
        cur = conn.execute(
            "SELECT id, type, title, message, link, seen, created_at FROM notifications ORDER BY created_at DESC LIMIT ?",
            (limit,),
        )
        return [dict(row) for row in cur.fetchall()]
    finally:
        conn.close()

def _get_or_create_secret() -> str:
    """Returns a stable secret key across restarts.

    Previously this fell back to secrets.token_urlsafe(32) on every process
    start when SECRET_KEY wasn't set, which changed the key each restart.
    Since password hashes are salted with this secret, that made the stored
    admin password hash (and every changed password) unverifiable after any
    restart, effectively locking everyone out. We now persist a generated
    secret to a local file so it stays constant across restarts.
    """
    env_secret = os.environ.get("SECRET_KEY")
    if env_secret:
        return env_secret
    data_dir = os.environ.get("PANEL_DATA_DIR") or ("/data" if os.path.isdir("/data") else os.path.dirname(os.path.abspath(__file__)))
    os.makedirs(data_dir, exist_ok=True)
    secret_file = os.path.join(data_dir, "secret.key")
    try:
        if os.path.exists(secret_file):
            with open(secret_file, "r", encoding="utf-8") as f:
                existing = f.read().strip()
                if existing:
                    return existing
    except Exception:
        pass
    new_secret = secrets.token_urlsafe(32)
    try:
        with open(secret_file, "w", encoding="utf-8") as f:
            f.write(new_secret)
    except Exception as e:
        logger.warning(f"Could not persist secret.key, sessions/passwords will reset on restart: {e}")
    return new_secret

CONFIG = {
    "port": int(os.environ.get("PORT", 8000)),
    "secret": _get_or_create_secret(),
    "telegram_token": "",
    "telegram_admin_id": "",
    "bot_lang": "en",
    "railway_token": "",
    "notify_connections": "0",
}

app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_credentials=True, allow_methods=["*"], allow_headers=["*"])
app.mount("/client", StaticFiles(directory="client"), name="client")

connections: dict = {}
connections_lock = asyncio.Lock()
connection_sockets: dict = {}
link_ip_map: dict = defaultdict(set)
stats = {"total_bytes": 0, "total_requests": 0, "total_errors": 0, "start_time": time.time()}
error_logs: deque = deque(maxlen=50)
hourly_traffic: dict = defaultdict(int)
daily_traffic: dict = defaultdict(int)
http_client: httpx.AsyncClient | None = None

LINKS: dict = {}
LINKS_LOCK = asyncio.Lock()
CUSTOM_ADDRESSES: list = []
CUSTOM_ADDRESSES_LOCK = asyncio.Lock()

notified_uids = set()

SESSION_COOKIE = "ren_session"
SESSION_TTL = 60 * 60 * 24 * 7
PANEL_IDLE_SECONDS = 15 * 60
UNLIMITED_QUOTA_BYTES = 53687091200000
# پورت همیشه ثابت روی 443 است — دیگه قابل تغییر توسط کاربر نیست
DEFAULT_PORT = 443
MIN_PORT, MAX_PORT = 1, 65535

# نوع پروتکل (auth scheme) و ترابرد به‌صورت دو بُعد جدا از هم هستن؛ کاربر برای هر
# کانفیگ هرکدوم رو مستقل از اون یکی انتخاب می‌کنه (مثلاً Trojan + XHTTP stream-up
# یا VLESS + WebSocket و ...). مقدار ذخیره‌شده‌ی نهایی همیشه "{auth}-{transport}"ه.
AUTH_TYPES = ("vless", "trojan")
DEFAULT_AUTH = "vless"

TRANSPORTS = ("ws", "xhttp-packet-up", "xhttp-stream-up")
DEFAULT_TRANSPORT = "ws"

PROTOCOLS = tuple(f"{a}-{t}" for a in AUTH_TYPES for t in TRANSPORTS)
DEFAULT_PROTOCOL = f"{DEFAULT_AUTH}-{DEFAULT_TRANSPORT}"

def split_protocol(protocol: str) -> tuple[str, str]:
    """مقدار ذخیره‌شده‌ی protocol ("auth-transport") رو به دو بخش auth/transport می‌شکونه."""
    protocol = normalize_protocol(protocol)
    auth, transport = protocol.split("-", 1)
    return auth, transport

def normalize_protocol(value: str | None) -> str:
    """قدیم‌ترها مقدار protocol فقط ترابرد بود (مثلاً 'xhttp-packet-up' بدون
    پیشوند auth) چون auth همیشه vless بود. این تابع مقادیر قدیمی رو به فرمت
    جدید 'auth-transport' تبدیل می‌کنه تا کانفیگ‌های قبلی خراب نشن."""
    value = (value or "").strip().lower()
    if value in PROTOCOLS:
        return value
    if value in TRANSPORTS:  # legacy value با auth ضمنی vless
        return f"vless-{value}"
    return DEFAULT_PROTOCOL

# Fingerprint (uTLS) های قابل انتخاب برای هر کانفیگ — مستقل برای هر پروتکل انتخاب می‌شه
FINGERPRINTS = ("chrome", "firefox", "safari", "ios", "android", "edge", "360", "qq", "random", "randomized")
DEFAULT_FINGERPRINT = "chrome"

# لیست بسته‌ی ALPNهای قابل‌انتخاب (دیگه فیلد آزاد نیست) — مستقل برای هر پروتکل انتخاب می‌شه
ALPN_OPTIONS = ("h3", "h2", "http/1.1", "h3,h2,http/1.1", "h3,h2", "h2,http/1.1")

# پیش‌فرض ALPN بر اساس نوع ترابرد، وقتی کاربر مقدار انتخاب نکرده (auth روی این تاثیری نداره)
DEFAULT_ALPN_BY_PROTOCOL = {}
for _auth in AUTH_TYPES:
    DEFAULT_ALPN_BY_PROTOCOL[f"{_auth}-ws"] = "http/1.1"
    DEFAULT_ALPN_BY_PROTOCOL[f"{_auth}-xhttp-packet-up"] = "h2,http/1.1"
    DEFAULT_ALPN_BY_PROTOCOL[f"{_auth}-xhttp-stream-up"] = "h2,http/1.1"
del _auth

# ═══════════════════ ساختار «variants» — هر لینک می‌تونه هم‌زمان هم VLESS هم Trojan ═══════════════════
# هر لینک به‌جای یک protocol واحد، یک variant مستقل برای هر auth type داره:
#   link["variants"] = {
#       "vless":  {"enabled": bool, "transport": ..., "fingerprint": ..., "alpn": ...},
#       "trojan": {"enabled": bool, "transport": ..., "fingerprint": ..., "alpn": ...},
#   }
# حداقل یکی از دو تا باید enabled باشه.

def default_variants() -> dict:
    return {
        "vless": {"enabled": True, "transport": DEFAULT_TRANSPORT, "fingerprint": DEFAULT_FINGERPRINT, "alpn": DEFAULT_ALPN_BY_PROTOCOL["vless-ws"]},
        "trojan": {"enabled": False, "transport": DEFAULT_TRANSPORT, "fingerprint": DEFAULT_FINGERPRINT, "alpn": DEFAULT_ALPN_BY_PROTOCOL["trojan-ws"]},
    }

def sanitize_variant(v: dict | None, auth: str) -> dict:
    v = v or {}
    transport = str(v.get("transport") or DEFAULT_TRANSPORT).strip().lower()
    if transport not in TRANSPORTS:
        transport = DEFAULT_TRANSPORT
    fp = str(v.get("fingerprint") or DEFAULT_FINGERPRINT).strip().lower()
    if fp not in FINGERPRINTS:
        fp = DEFAULT_FINGERPRINT
    alpn = str(v.get("alpn") or "").strip()
    if alpn not in ALPN_OPTIONS:
        alpn = DEFAULT_ALPN_BY_PROTOCOL.get(f"{auth}-{transport}", "http/1.1")
    return {"enabled": bool(v.get("enabled", False)), "transport": transport, "fingerprint": fp, "alpn": alpn}

def sanitize_variants(variants: dict | None) -> dict:
    variants = variants or {}
    result = {auth: sanitize_variant(variants.get(auth), auth) for auth in AUTH_TYPES}
    if not any(result[a]["enabled"] for a in AUTH_TYPES):
        result["vless"]["enabled"] = True  # حداقل یکی باید فعال بمونه
    return result

def variants_from_legacy(protocol: str, fingerprint: str, alpn: str) -> dict:
    """کانفیگ‌های قدیمی که فقط یک protocol/fingerprint/alpn ستونی داشتن رو به فرمت جدید تبدیل می‌کنه."""
    auth, transport = split_protocol(protocol)
    variants = default_variants()
    for a in AUTH_TYPES:
        variants[a]["enabled"] = False
    variants[auth] = {
        "enabled": True, "transport": transport,
        "fingerprint": fingerprint or DEFAULT_FINGERPRINT,
        "alpn": alpn or DEFAULT_ALPN_BY_PROTOCOL.get(f"{auth}-{transport}", "http/1.1"),
    }
    return variants

def variants_to_legacy(variants: dict) -> tuple[str, str, str]:
    """برای پرشدن ستون‌های قدیمی protocol/fingerprint/alpn (صرفاً برای سازگاری با ابزارهای بیرونی)."""
    for auth in AUTH_TYPES:
        v = (variants or {}).get(auth, {})
        if v.get("enabled"):
            return f"{auth}-{v.get('transport', DEFAULT_TRANSPORT)}", v.get("fingerprint", DEFAULT_FINGERPRINT), v.get("alpn", "")
    return DEFAULT_PROTOCOL, DEFAULT_FINGERPRINT, ""

def variants_from_body(body: dict, base: dict | None = None) -> dict:
    """بدنه‌ی JSON درخواست (فیلدهای vless_enabled/vless_transport/... و trojan_*) رو
    به ساختار variants تبدیل می‌کنه. base مقادیر پیش‌فرض/موجود رو برای فیلدهایی که
    توی body نیومدن فراهم می‌کنه (برای PATCH جزئی)."""
    base = base or default_variants()
    result = {}
    for auth in AUTH_TYPES:
        cur = dict(base.get(auth, {}))
        if f"{auth}_enabled" in body:
            cur["enabled"] = bool(body.get(f"{auth}_enabled"))
        if f"{auth}_transport" in body:
            cur["transport"] = body.get(f"{auth}_transport")
        if f"{auth}_fingerprint" in body:
            cur["fingerprint"] = body.get(f"{auth}_fingerprint")
        if f"{auth}_alpn" in body:
            cur["alpn"] = body.get(f"{auth}_alpn")
        result[auth] = cur
    return sanitize_variants(result)

    # ═══════════════════════════════════════════════════════════════════════
# 🌐 NODE SYSTEM — لیست کشورها + توابع پایه
# ═══════════════════════════════════════════════════════════════════════

# Slot numbers are persistent database identifiers. Append new entries only.
COUNTRIES = {
    "us": {"name": "United States", "flag": "🇺🇸", "fa": "آمریکا", "lon": -96, "lat": 38},
    "sg": {"name": "Singapore", "flag": "🇸🇬", "fa": "سنگاپور", "lon": 104, "lat": 1.3},
    "nl": {"name": "Netherlands", "flag": "🇳🇱", "fa": "هلند", "lon": 5, "lat": 52},
    "fi": {"name": "Finland", "flag": "🇫🇮", "fa": "فنلاند", "lon": 26, "lat": 64},
    "de": {"name": "Germany", "flag": "🇩🇪", "fa": "آلمان", "lon": 11, "lat": 51},
    "pl": {"name": "Poland", "flag": "🇵🇱", "fa": "لهستان", "lon": 19, "lat": 52},
    "ca": {"name": "Canada", "flag": "🇨🇦", "fa": "کانادا", "lon": -110, "lat": 56},
    "jp": {"name": "Japan", "flag": "🇯🇵", "fa": "ژاپن", "lon": 140, "lat": 36},
    "fr": {"name": "France", "flag": "🇫🇷", "fa": "فرانسه", "lon": 2, "lat": 46},
    "au": {"name": "Australia", "flag": "🇦🇺", "fa": "استرالیا", "lon": 135, "lat": -25},
    "es": {"name": "Spain", "flag": "🇪🇸", "fa": "اسپانیا", "lon": -4, "lat": 40},
    "se": {"name": "Sweden", "flag": "🇸🇪", "fa": "سوئد", "lon": 15, "lat": 61},
    "ch": {"name": "Switzerland", "flag": "🇨🇭", "fa": "سوئیس", "lon": 8, "lat": 47},
    "gb": {"name": "United Kingdom", "flag": "🇬🇧", "fa": "بریتانیا", "lon": -3, "lat": 54},
    "ae": {"name": "UAE", "flag": "🇦🇪", "fa": "امارات", "lon": 54, "lat": 24},
    "kr": {"name": "South Korea", "flag": "🇰🇷", "fa": "کره‌جنوبی", "lon": 127, "lat": 37},
    "br": {"name": "Brazil", "flag": "🇧🇷", "fa": "برزیل", "lon": -48, "lat": -15},
    "tr": {"name": "Turkey", "flag": "🇹🇷", "fa": "ترکیه", "lon": 35, "lat": 39},
    "il": {"name": "Israel", "flag": "🇮🇱", "fa": "اسرائیل", "lon": 35, "lat": 31},
    "it": {"name": "Italy", "flag": "🇮🇹", "fa": "ایتالیا", "lon": 12, "lat": 42},
    "at": {"name": "Austria", "flag": "🇦🇹", "fa": "اتریش", "lon": 14, "lat": 48},
    "ru": {"name": "Russia", "flag": "🇷🇺", "fa": "روسیه", "lon": 90, "lat": 60},
    "in": {"name": "India", "flag": "🇮🇳", "fa": "هند", "lon": 78, "lat": 21},
    "hk": {"name": "Hong Kong", "flag": "🇭🇰", "fa": "هنگ‌کنگ", "lon": 114, "lat": 22},
    "ir": {"name": "Iran", "flag": "🇮🇷", "fa": "ایران", "lon": 51, "lat": 35},
    "be": {"name": "Belgium", "flag": "🇧🇪", "fa": "بلژیک", "lon": 4, "lat": 50.5},
}
MAX_NODES = len(COUNTRIES)

NODE_SETTINGS_KEYS = (
    "panel_role",
    "panel_name",
    "panel_country",
    "panel_flag",
    "my_api_token",
    "master_url",
    "master_token",
)


def generate_node_token() -> str:
    """توکن امن برای احراز هویت بین مستر و نودها تولید می‌کنه."""
    return "nd_" + secrets.token_urlsafe(32)


def get_panel_role() -> str:
    """نقش این پنل رو برمی‌گردونه: 'master' یا 'slave'."""
    return CONFIG.get("panel_role", "master")


def get_panel_flag() -> str:
    """پرچم این پنل رو برمی‌گردونه."""
    return CONFIG.get("panel_flag", "🇳🇱")


def get_panel_name() -> str:
    """نام این پنل رو برمی‌گردونه."""
    return CONFIG.get("panel_name", "Master")


def init_node_settings():
    """اگه تنظیمات نود وجود نداشته باشه، مقدار پیش‌فرض می‌ذاره."""
    conn = get_db()
    try:
        existing = set()
        cur = conn.execute("SELECT key FROM settings")
        for row in cur.fetchall():
            existing.add(row["key"])
        
        defaults = {
            "panel_role": "master",
            "panel_name": "Master-Panel",
            "panel_country": "nl",
            "panel_flag": "🇳🇱",
            "my_api_token": generate_node_token(),
            "master_url": "",
            "master_token": "",
        }
        
        for key, val in defaults.items():
            if key not in existing:
                conn.execute(
                    "INSERT INTO settings (key, value) VALUES (?, ?)",
                    (key, val)
                )
                CONFIG[key] = val
                logger.info(f"[NODE] Initialized setting '{key}'")
        
        conn.commit()
    finally:
        conn.close()

DATA_DIR = os.environ.get("PANEL_DATA_DIR") or ("/data" if os.path.isdir("/data") else os.path.dirname(os.path.abspath(__file__)))
os.makedirs(DATA_DIR, exist_ok=True)
DB_FILE = os.path.join(DATA_DIR, "panel.db")
logger.info(f"[STARTUP] Persistent application data directory: {DATA_DIR}")
DB_LOCK = asyncio.Lock()
bot = None
bot_polling_task: asyncio.Task | None = None

BOT_I18N = {
    "en": {
        "btn_stats": "📊 Stats",
        "btn_users": "👥 Users",
        "btn_top": "🔝 Top Users",
        "btn_create": "➕ Create User",
        "btn_addip": "🌐 Add Clean IP",
        "btn_lang": "فارسی",
        "welcome": "👑 <b>Welcome to エムエムディー Panel!</b>\nManage your VLESS inbounds.",
        "lang_switched": "🌐 Language switched to <b>English</b>.",
        "stats": (
            "<b>📊 Server Status Dashboard</b>\n\n"
            "🌐 <b>Domain:</b> <code>{domain}</code>\n"
            "🔋 <b>CPU:</b> <code>{cpu}</code>\n"
            "💾 <b>Memory:</b> <code>{mem}</code>\n"
            "⏱ <b>Uptime:</b> <code>{uptime}</code>\n"
            "👥 <b>Active Connections:</b> <code>{active}</code>\n"
            "📈 <b>Total Traffic:</b> <code>{traffic} MB</code>\n"
            "🔑 <b>Total Inbounds:</b> <code>{links}</code>"
        ),
        "users_title": "<b>👥 Users List & Usage:</b>\n",
        "users_line": "• <b>{label}</b>: {used} / {limit} (⌛ {exp}) | {status}",
        "no_inbounds": "No inbounds found.",
        "status_on": "🟢 On",
        "status_off": "🔴 Off",
        "top_title": "<b>🔝 Top 5 Users by Usage:</b>\n",
        "top_line": "{i}. <b>{label}</b>: Used {used} of {limit}",
        "create_format": (
            "❌ <b>Invalid format.</b>\n"
            "Format: <code>/create [name] [limit_GB] [days]</code>\n"
            "Example: <code>/create Ali 15 30</code>"
        ),
        "create_bad_name": "❌ <b>Name must contain only English letters and numbers.</b>",
        "create_bad_limit": "❌ <b>Traffic limit must be a number.</b>",
        "create_bad_days": "❌ <b>Days valid must be an integer.</b>",
        "create_exists": "❌ <b>An inbound with the name '{label}' already exists.</b>",
        "create_success": (
            "✅ <b>Inbound Created Successfully!</b>\n\n"
            "👤 <b>Name:</b> <code>{label}</code>\n"
            "📊 <b>Quota:</b> <code>{quota}</code>\n"
            "⌛ <b>Expiry:</b> <code>{expiry}</code>\n\n"
            "🔗 <b>VLESS Link:</b>\n<code>{vless}</code>\n\n"
            "🌐 <b>Subscription URL:</b>\n<code>{sub}</code>"
        ),
        "unlimited": "Unlimited",
        "days_fmt": "{days} days",
        "addaddr_format": "❌ Format: <code>/addaddr [ip_or_domain]</code>",
        "addaddr_invalid": "❌ Invalid address format.",
        "addaddr_exists": "⚠️ Address '{addr}' is already in the list.",
        "addaddr_success": "✅ Clean IP/Domain <code>{addr}</code> successfully added.",
        "toggle_format": "❌ Format: <code>/{action} [username]</code>",
        "not_found": "❌ User '{name}' not found.",
        "toggle_success": "✅ User <code>{name}</code> successfully <b>{state}</b>.",
        "state_enabled": "Enabled",
        "state_disabled": "Disabled",
        "reset_format": "❌ Format: <code>/reset [username]</code>",
        "reset_success": "🔄 Usage reset to 0 for user <code>{name}</code>.",
        "create_guide": (
            "➕ <b>How to create a user:</b>\n\n"
            "Use the <code>/create</code> command. Format:\n"
            "<code>/create [name] [limit_GB] [days]</code>\n\n"
            "<b>Examples:</b>\n"
            "• <code>/create Ali 15 30</code> (15GB limit, 30 days validity)\n"
            "• <code>/create Reza 0 0</code> (Unlimited, No Expiry)"
        ),
        "addip_guide": (
            "🌐 <b>How to add Clean IP:</b>\n\n"
            "Use the <code>/addaddr</code> command. Format:\n"
            "<code>/addaddr [ip_or_domain]</code>\n\n"
            "<b>Example:</b>\n"
            "• <code>/addaddr cf.example.com</code>\n"
            "• <code>/addaddr 1.1.1.1</code>"
        ),
        "quota_alert": (
            "⚠️ <b>Quota Alert!</b>\n"
            "User: <code>{label}</code> has reached their limit.\n"
            "Usage: <code>{used} / {limit}</code>"
        ),
        "expiry_alert": (
            "⏰ <b>Expiry Alert!</b>\n"
            "User: <code>{label}</code> has expired.\n"
            "Expiry date: <code>{exp}</code>"
        ),
    },
    "fa": {
        "btn_stats": "📊 آمار",
        "btn_users": "👥 کاربران",
        "btn_top": "🔝 پرمصرف‌ترین‌ها",
        "btn_create": "➕ ساخت کاربر",
        "btn_addip": "🌐 افزودن آی‌پی تمیز",
        "btn_lang": "English",
        "welcome": "👑 <b>به پنل エムエムディー خوش اومدی!</b>\nاینباندهای VLESS رو مستقیم از تلگرام مدیریت کن.",
        "lang_switched": "🌐 زبان به <b>فارسی</b> تغییر یافت.",
        "stats": (
            "<b>📊 وضعیت سرور</b>\n\n"
            "🌐 <b>دامنه:</b> <code>{domain}</code>\n"
            "🔋 <b>پردازنده:</b> <code>{cpu}</code>\n"
            "💾 <b>رم:</b> <code>{mem}</code>\n"
            "⏱ <b>آپ‌تایم:</b> <code>{uptime}</code>\n"
            "👥 <b>اتصالات فعال:</b> <code>{active}</code>\n"
            "📈 <b>ترافیک کل:</b> <code>{traffic} MB</code>\n"
            "🔑 <b>تعداد کاربران:</b> <code>{links}</code>"
        ),
        "users_title": "<b>👥 لیست کاربران و میزان مصرف:</b>\n",
        "users_line": "• <b>{label}</b>: {used} / {limit} (⌛ {exp}) | {status}",
        "no_inbounds": "هیچ کاربری یافت نشد.",
        "status_on": "🟢 فعال",
        "status_off": "🔴 غیرفعال",
        "top_title": "<b>🔝 ۵ کاربر پرمصرف:</b>\n",
        "top_line": "{i}. <b>{label}</b>: مصرف {used} از {limit}",
        "create_format": (
            "❌ <b>فرمت اشتباه است.</b>\n"
            "فرمت: <code>/create [نام] [حجم_GB] [روز]</code>\n"
            "مثال: <code>/create Ali 15 30</code>"
        ),
        "create_bad_name": "❌ <b>نام فقط باید شامل حروف انگلیسی و عدد باشد.</b>",
        "create_bad_limit": "❌ <b>حجم ترافیک باید عدد باشد.</b>",
        "create_bad_days": "❌ <b>تعداد روز باید عدد صحیح باشد.</b>",
        "create_exists": "❌ <b>کاربری با نام «{label}» از قبل وجود دارد.</b>",
        "create_success": (
            "✅ <b>کاربر با موفقیت ساخته شد!</b>\n\n"
            "👤 <b>نام:</b> <code>{label}</code>\n"
            "📊 <b>حجم:</b> <code>{quota}</code>\n"
            "⌛ <b>انقضا:</b> <code>{expiry}</code>\n\n"
            "🔗 <b>لینک VLESS:</b>\n<code>{vless}</code>\n\n"
            "🌐 <b>آدرس اشتراک:</b>\n<code>{sub}</code>"
        ),
        "unlimited": "نامحدود",
        "days_fmt": "{days} روز",
        "addaddr_format": "❌ فرمت: <code>/addaddr [آی‌پی_یا_دامنه]</code>",
        "addaddr_invalid": "❌ فرمت آدرس نامعتبر است.",
        "addaddr_exists": "⚠️ آدرس «{addr}» قبلاً در لیست موجود است.",
        "addaddr_success": "✅ آی‌پی/دامنه‌ی <code>{addr}</code> با موفقیت اضافه شد.",
        "toggle_format": "❌ فرمت: <code>/{action} [نام‌کاربری]</code>",
        "not_found": "❌ کاربر «{name}» پیدا نشد.",
        "toggle_success": "✅ کاربر <code>{name}</code> با موفقیت <b>{state}</b> شد.",
        "state_enabled": "فعال",
        "state_disabled": "غیرفعال",
        "reset_format": "❌ فرمت: <code>/reset [نام‌کاربری]</code>",
        "reset_success": "🔄 مصرف کاربر <code>{name}</code> به صفر بازنشانی شد.",
        "create_guide": (
            "➕ <b>راهنمای ساخت کاربر:</b>\n\n"
            "از دستور <code>/create</code> استفاده کن. فرمت:\n"
            "<code>/create [نام] [حجم_GB] [روز]</code>\n\n"
            "<b>مثال‌ها:</b>\n"
            "• <code>/create Ali 15 30</code> (۱۵ گیگ، ۳۰ روز اعتبار)\n"
            "• <code>/create Reza 0 0</code> (نامحدود، بدون انقضا)"
        ),
        "addip_guide": (
            "🌐 <b>راهنمای افزودن آی‌پی تمیز:</b>\n\n"
            "از دستور <code>/addaddr</code> استفاده کن. فرمت:\n"
            "<code>/addaddr [آی‌پی_یا_دامنه]</code>\n\n"
            "<b>مثال:</b>\n"
            "• <code>/addaddr cf.example.com</code>\n"
            "• <code>/addaddr 1.1.1.1</code>"
        ),
        "quota_alert": (
            "⚠️ <b>هشدار اتمام حجم!</b>\n"
            "کاربر: <code>{label}</code> به سقف مصرف رسید.\n"
            "مصرف: <code>{used} / {limit}</code>"
        ),
        "expiry_alert": (
            "⏰ <b>هشدار انقضا!</b>\n"
            "کاربر: <code>{label}</code> منقضی شد.\n"
            "تاریخ انقضا: <code>{exp}</code>"
        ),
    },
}

def bot_lang() -> str:
    return CONFIG.get("bot_lang") if CONFIG.get("bot_lang") in ("en", "fa") else "en"

def L(key: str, **kwargs) -> str:
    lang = bot_lang()
    template = BOT_I18N.get(lang, BOT_I18N["en"]).get(key) or BOT_I18N["en"].get(key, key)
    try:
        return template.format(**kwargs)
    except Exception:
        return template

def build_main_keyboard():
    if not TELEBOT_AVAILABLE:
        return None
    kb = types.InlineKeyboardMarkup(row_width=2)
    kb.add(
        types.InlineKeyboardButton(L("btn_stats"), callback_data="tg_stats"),
        types.InlineKeyboardButton(L("btn_users"), callback_data="tg_users"),
        types.InlineKeyboardButton(L("btn_top"), callback_data="tg_top"),
        types.InlineKeyboardButton(L("btn_create"), callback_data="tg_create_guide"),
        types.InlineKeyboardButton(L("btn_addip"), callback_data="tg_add_ip_guide"),
        types.InlineKeyboardButton(L("btn_lang"), callback_data="tg_lang_toggle"),
    )
    return kb

# ── SQLite Database ──────────────────────────────────────────────────────

def get_db():
    conn = sqlite3.connect(DB_FILE, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA foreign_keys=ON")
    return conn

def init_db():
    conn = get_db()
    conn.executescript("""
        CREATE TABLE IF NOT EXISTS karasu_shared(id INTEGER PRIMARY KEY,value TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS links (
            uuid TEXT PRIMARY KEY,
            label TEXT NOT NULL,
            limit_bytes INTEGER DEFAULT 0,
            used_bytes INTEGER DEFAULT 0,
            max_connections INTEGER DEFAULT 0,
            created_at TEXT NOT NULL,
            active INTEGER DEFAULT 1,
            expires_at TEXT,
            protocol TEXT DEFAULT 'vless-ws',
            fingerprint TEXT DEFAULT 'chrome',
            alpn TEXT DEFAULT '',
            port INTEGER DEFAULT 443
        );
        CREATE TABLE IF NOT EXISTS custom_addresses (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            address TEXT NOT NULL UNIQUE
        );
        CREATE TABLE IF NOT EXISTS settings (
            key TEXT PRIMARY KEY,
            value TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS sessions (
            token TEXT PRIMARY KEY,
            expires_at REAL NOT NULL
        );
        CREATE TABLE IF NOT EXISTS panel_login_limits (
            peer TEXT PRIMARY KEY,
            failures TEXT NOT NULL,
            blocked_until REAL NOT NULL,
            discard_at REAL NOT NULL
        );
        CREATE INDEX IF NOT EXISTS ix_panel_login_limits_expiry ON panel_login_limits(discard_at);
        CREATE TABLE IF NOT EXISTS auth (
            id INTEGER PRIMARY KEY CHECK (id = 1),
            password_hash TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS notifications (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            type TEXT NOT NULL,
            title TEXT NOT NULL,
            message TEXT NOT NULL,
            link TEXT,
            seen INTEGER DEFAULT 0,
            created_at TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS github_cache (
            id INTEGER PRIMARY KEY CHECK (id = 1),
            latest_tag TEXT,
            latest_url TEXT,
            checked_at REAL
        );
        CREATE TABLE IF NOT EXISTS nodes (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            slot INTEGER UNIQUE CHECK(slot BETWEEN 1 AND """ + str(MAX_NODES) + """),
            name TEXT NOT NULL,
            country_code TEXT NOT NULL,
            flag TEXT NOT NULL,
            address TEXT NOT NULL,
            api_token TEXT NOT NULL,
            status TEXT DEFAULT 'unknown',
            enabled INTEGER DEFAULT 1,
            last_check REAL,
            last_stats_json TEXT,
            created_at TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS node_usage (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            uuid TEXT NOT NULL,
            node_slot INTEGER NOT NULL,
            used_bytes INTEGER DEFAULT 0,
            last_report REAL,
            UNIQUE(uuid, node_slot)
        );
    """)
    conn.commit()
    ensure_panel_idle_column(conn)
    # Migrate older DBs created before protocol/fingerprint/alpn/port existed
    existing_cols = {row["name"] for row in conn.execute("PRAGMA table_info(links)").fetchall()}
    for col, ddl in (
        ("meter_id", "ALTER TABLE links ADD COLUMN meter_id TEXT DEFAULT ''"),
        ("valid_from", "ALTER TABLE links ADD COLUMN valid_from TEXT"),
        ("protocol", "ALTER TABLE links ADD COLUMN protocol TEXT DEFAULT 'vless-ws'"),
        ("fingerprint", "ALTER TABLE links ADD COLUMN fingerprint TEXT DEFAULT 'chrome'"),
        ("alpn", "ALTER TABLE links ADD COLUMN alpn TEXT DEFAULT ''"),
        ("port", "ALTER TABLE links ADD COLUMN port INTEGER DEFAULT 443"),
        ("variants_json", "ALTER TABLE links ADD COLUMN variants_json TEXT DEFAULT ''"),
        ("external_config", "ALTER TABLE links ADD COLUMN external_config TEXT DEFAULT ''"),
    ):
        if col not in existing_cols:
            conn.execute(ddl)
    conn.commit()
    # Ensure default auth row
    cur = conn.execute("SELECT password_hash FROM auth WHERE id = 1")
    row = cur.fetchone()
    if row is None:
        conn.execute("INSERT INTO auth (id, password_hash) VALUES (1, ?)", (AUTH["password_hash"],))
        conn.commit()
    else:
        AUTH["password_hash"] = row["password_hash"]
    conn.close()
    migrate_json_to_sqlite()
    db=get_db()
    try:
        _setup_usage(db)
    finally:
        db.close()

def migrate_json_to_sqlite():
    json_file = "panel_db.json"
    if not os.path.exists(json_file):
        return
    conn = get_db()
    try:
        with open(json_file, "r", encoding="utf-8") as f:
            data = json.load(f)
        # Migrate auth
        pw = data.get("auth_hash")
        if pw:
            conn.execute("INSERT OR REPLACE INTO auth (id, password_hash) VALUES (1, ?)", (pw,))
            AUTH["password_hash"] = pw
        # Migrate links
        links = data.get("links", {})
        for uid, link in links.items():
            variants = variants_from_legacy(link.get("protocol", DEFAULT_PROTOCOL), link.get("fingerprint", DEFAULT_FINGERPRINT), link.get("alpn", ""))
            legacy_protocol, legacy_fp, legacy_alpn = variants_to_legacy(variants)
            conn.execute("""
                INSERT OR REPLACE INTO links (uuid, label, limit_bytes, used_bytes, max_connections, created_at, active, expires_at, protocol, fingerprint, alpn, port, variants_json)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, (uid, link.get("label", uid), link.get("limit_bytes", 0), link.get("used_bytes", 0),
                  link.get("max_connections", 0), link.get("created_at", datetime.now(timezone.utc).isoformat()),
                  1 if link.get("active", True) else 0, link.get("expires_at"),
                  legacy_protocol, legacy_fp, legacy_alpn, link.get("port", DEFAULT_PORT),
                  json.dumps(variants)))
            LINKS[uid] = dict(link)
            LINKS[uid]["variants"] = variants
        # Migrate addresses
        addresses = data.get("custom_addresses", [])
        CUSTOM_ADDRESSES.clear()
        for addr in addresses:
            conn.execute("INSERT OR IGNORE INTO custom_addresses (address) VALUES (?)", (addr,))
            CUSTOM_ADDRESSES.append(addr)
        # Migrate settings
        for key in ("telegram_token", "telegram_admin_id", "bot_lang"):
            val = data.get(key)
            if val:
                conn.execute("INSERT OR REPLACE INTO settings (key, value) VALUES (?, ?)", (key, str(val)))
                CONFIG[key] = val
        conn.commit()
        # Backup and remove old JSON
        os.rename(json_file, json_file + ".bak")
        logger.info(f"Migrated from {json_file} to SQLite database.")
    except Exception as e:
        logger.error(f"Migration error: {e}")
    finally:
        conn.close()

async def save_db():
    conn = get_db()
    try:
        async with DB_LOCK:
            # Save auth
            conn.execute("INSERT OR REPLACE INTO auth (id, password_hash) VALUES (1, ?)", (AUTH["password_hash"],))
            # Save links
            async with LINKS_LOCK:
                for uid, link in list(LINKS.items()):
                    variants = sanitize_variants(link.get("variants"))
                    legacy_protocol, legacy_fp, legacy_alpn = variants_to_legacy(variants)
                    conn.execute("""
                        INSERT OR REPLACE INTO links (uuid, label, limit_bytes, used_bytes, max_connections, created_at, active, expires_at, protocol, fingerprint, alpn, port, variants_json, external_config, meter_id, valid_from)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """, (uid, link["label"], link["limit_bytes"], link["used_bytes"],
                          link.get("max_connections", 0), link["created_at"],
                          1 if link.get("active", True) else 0, link.get("expires_at"),
                          legacy_protocol, legacy_fp, legacy_alpn, link.get("port", DEFAULT_PORT),
                          json.dumps(variants), link.get("external_config", ""), _meter(link), link.get("valid_from")))
            # Save addresses
            async with CUSTOM_ADDRESSES_LOCK:
                conn.execute("DELETE FROM custom_addresses")
                for addr in CUSTOM_ADDRESSES:
                    conn.execute("INSERT INTO custom_addresses (address) VALUES (?)", (addr,))
            # Save settings
            settings_keys = (
                "telegram_token", "telegram_admin_id", "bot_lang", 
                "railway_token", "notify_connections",
                "panel_role", "panel_name", "panel_country", "panel_flag",
                "my_api_token", "master_url", "master_token",
                "panel_slot", "config_domain",
            )
            for key in settings_keys:
                conn.execute("INSERT OR REPLACE INTO settings (key, value) VALUES (?, ?)", (key, CONFIG.get(key, "") if key!="panel_slot" else (CONFIG.get(key) or 1)))
            conn.commit()
    except Exception as e:
        logger.error(f"Error saving DB: {e}")
        raise
    finally:
        conn.close()

def load_db():
    invalidate_node_usage_cache()
    global CUSTOM_ADDRESSES, LINKS
    conn = get_db()
    try:
        # Load auth
        cur = conn.execute("SELECT password_hash FROM auth WHERE id = 1")
        row = cur.fetchone()
        if row:
            AUTH["password_hash"] = row["password_hash"]
        # Load links
        LINKS.clear()
        cur = conn.execute("SELECT * FROM links")
        for row in cur.fetchall():
            variants_raw = row["variants_json"] if "variants_json" in row.keys() else None
            variants = None
            if variants_raw:
                try:
                    variants = sanitize_variants(json.loads(variants_raw))
                except Exception:
                    variants = None
            if variants is None:
                variants = variants_from_legacy(row["protocol"], row["fingerprint"], row["alpn"])
            LINKS[row["uuid"]] = {
                "label": row["label"],
                "limit_bytes": row["limit_bytes"],
                "used_bytes": row["used_bytes"],
                "meter_id": row["meter_id"], "valid_from": row["valid_from"],
                "max_connections": row["max_connections"],
                "created_at": row["created_at"],
                "active": bool(row["active"]),
                "expires_at": row["expires_at"],
                "variants": variants,
                "port": row["port"] if row["port"] else DEFAULT_PORT,
                "external_config": row["external_config"] if "external_config" in row.keys() else "",
            }
        # Load addresses
        CUSTOM_ADDRESSES.clear()
        cur = conn.execute("SELECT address FROM custom_addresses")
        rows = cur.fetchall()
        if rows:
            CUSTOM_ADDRESSES.extend(row["address"] for row in rows)
        # پاک‌سازی یک‌بارمصرف: آدرس پیش‌فرض قدیمی رو دیگه نمی‌خوایم، حتی اگه از قبل
        # تو دیتابیس ذخیره شده باشه.
        if "www.speedtest.net" in CUSTOM_ADDRESSES:
            CUSTOM_ADDRESSES.remove("www.speedtest.net")
            conn.execute("DELETE FROM custom_addresses WHERE address = ?", ("www.speedtest.net",))
            conn.commit()
        # A selected profile is local to this database.
        CONFIG.pop("config_domain",None)
        cur = conn.execute("SELECT key, value FROM settings")
        for row in cur.fetchall():
            CONFIG[row["key"]] = (row["value"] or 1) if row["key"]=="panel_slot" else row["value"]
    except Exception as e:
        logger.error(f"Error loading DB: {e}")
        raise
    finally:
        conn.close()

def hash_password(pw: str) -> str:
    return hashlib.sha256(f"{pw}{CONFIG['secret']}".encode()).hexdigest()

# Bootstrap only. The stored database password takes precedence.
AUTH = {"password_hash": "pbkdf2_sha256$d81e3fb711e1375de1df2e2c44b6ee17$1b5d903153086e6ddfd7b4b3761922b5da62c94b9241880522a701499a1deaa5"}

def verify_panel_password(value: str) -> bool:
    stored = AUTH["password_hash"]
    if stored.startswith("pbkdf2_sha256$"):
        try:
            _, salt, expected = stored.split("$")
            actual = hashlib.pbkdf2_hmac("sha256", value.encode(), bytes.fromhex(salt), 600000).hex()
            return secrets.compare_digest(actual, expected)
        except (ValueError, TypeError):
            return False
    return secrets.compare_digest(hash_password(value), stored)



async def create_session() -> str:
    token = secrets.token_urlsafe(32)
    conn = get_db()
    try:
        save_new_panel_session(conn, token)
        conn.commit()
    finally:
        conn.close()
    return token

def ensure_panel_idle_column(conn):
    # Do not infer activity from a pre-upgrade session's seven-day expiry.
    with conn:
        conn.execute('BEGIN IMMEDIATE')
        if not any(r['name'] == 'idle_until' for r in conn.execute('PRAGMA table_info(sessions)')):
            conn.execute('ALTER TABLE sessions ADD COLUMN idle_until REAL')


def save_new_panel_session(conn, token):
    now = time.time()
    conn.execute('INSERT INTO sessions(token,expires_at,idle_until) VALUES (?,?,?)',
                 (token, now + SESSION_TTL, now + PANEL_IDLE_SECONDS))


def panel_remaining(token: str | None, activity_age_ms: int | None = None) -> float:
    # Only an explicit foreground interaction can extend the idle deadline.
    # Polls, initial page checks and log messages are strictly read-only.
    if not token:
        return 0.0
    conn = get_db()
    try:
        if activity_age_ms is not None:
            conn.execute('BEGIN IMMEDIATE')
            now = time.time()
            deadline = now + PANEL_IDLE_SECONDS - max(0, activity_age_ms) / 1000.0
            conn.execute('UPDATE sessions SET idle_until=MAX(idle_until,?) '
                         'WHERE token=? AND expires_at>? AND idle_until>?',
                         (deadline, token, now, now))
            conn.commit()
        row = conn.execute('SELECT MIN(expires_at,idle_until) AS deadline FROM sessions WHERE token=?', (token,)).fetchone()
        return max(0.0, row['deadline'] - time.time()) if row and row['deadline'] else 0.0
    finally:
        conn.close()


async def is_valid_session(token: str | None) -> bool:
    return panel_remaining(token) > 0

async def destroy_session(token: str | None):
    if token:
        conn = get_db()
        try:
            conn.execute("DELETE FROM sessions WHERE token = ?", (token,))
            conn.commit()
        finally:
            conn.close()

async def clear_expired_sessions():
    conn = get_db()
    try:
        now = time.time()
        conn.execute("DELETE FROM sessions WHERE expires_at <= ? OR idle_until IS NULL OR idle_until <= ?", (now, now))
        conn.commit()
    finally:
        conn.close()

async def require_auth(request: Request):
    token = request.cookies.get(SESSION_COOKIE)
    if not await is_valid_session(token):
        raise HTTPException(status_code=401, detail="unauthorized")
    return token

async def keep_alive():
    global http_client
    while True:
        await asyncio.sleep(600)
        try:
            await clear_expired_sessions()
            domain = get_domain()
            if domain and domain != "localhost" and http_client is not None:
                await http_client.get(f"https://{domain}/health")
        except Exception:
            pass

# Karasu 05: one shared sampler per server worker. No per-request CPU sleeps.
from pathlib import Path as _MetricPath

_kr_sample = None
_kr_sampler = None


def _kr_read(path):
    try:
        return path.read_text(encoding='ascii').strip()
    except (OSError, UnicodeError):
        return ''


def _kr_ancestors(root, relative):
    # Namespaced cgroups often expose '/' even when mounted below a host slice.
    parts = _MetricPath(relative.lstrip('/')).parts
    p = root.joinpath(*parts) if '..' not in parts else root
    if not p.is_dir():
        p = root
    result = [p]
    while p != root:
        p = p.parent
        result.append(p)
    return result


def _kr_groups(root=_MetricPath('/sys/fs/cgroup'), proc=_MetricPath('/proc/self/cgroup')):
    # Unified cgroup v2, legacy v1 and mixed controller layouts.
    scopes = {}
    for line in _kr_read(proc).splitlines():
        fields = line.split(':', 2)
        if len(fields) != 3:
            continue
        _, names, subpath = fields
        if not names:
            tree = root if (root/'cgroup.controllers').exists() else root/'unified'
            if tree.is_dir():
                scopes['v2'] = _kr_ancestors(tree, subpath)
        else:
            for key in names.split(','):
                if key not in ('cpu', 'cpuacct', 'cpuset', 'memory'):
                    continue
                for name in (key, names, ','.join(reversed(names.split(',')))):
                    if (root/name).is_dir():
                        scopes[key] = _kr_ancestors(root/name, subpath)
                        break
    return scopes


def _kr_cores(mask):
    count = 0
    for item in mask.split(','):
        if not item:
            continue
        rng = item.split('-')
        count += int(rng[-1]) - int(rng[0]) + 1
    return count


def _kr_cpu_source(groups):
    # A finite quota is in cpu-seconds per wall second, including fractional CPUs.
    unified = 'cpu' not in groups
    paths = groups.get('cpu') or groups.get('v2', [])
    capacity = psutil.cpu_count(logical=True) or os.cpu_count() or 1
    ceilings = []
    for p in paths:
        if unified:
            pair = _kr_read(p/'cpu.max').split()
            if len(pair) != 2 or pair[0] == 'max':
                continue
            quota, period = map(int, pair)
        else:
            quota = int(_kr_read(p/'cpu.cfs_quota_us') or -1)
            period = int(_kr_read(p/'cpu.cfs_period_us') or 0)
        if quota > 0 and period > 0:
            ceilings.append(quota / period)
    for p in groups.get('cpuset', paths):
        mask = _kr_read(p/'cpuset.cpus.effective') or _kr_read(p/'cpuset.effective_cpus') or _kr_read(p/'cpuset.cpus')
        permitted = _kr_cores(mask)
        if 0 < permitted < capacity:
            ceilings.append(permitted)
    if paths and ceilings:
        cpus = min(capacity, *ceilings)
        if unified:
            data = dict(row.split() for row in _kr_read(paths[0]/'cpu.stat').splitlines())
            seconds = int(data['usage_usec']) / 1_000_000
        else:
            usage = groups.get('cpuacct', paths)[0] / 'cpuacct.usage'
            seconds = int(_kr_read(usage)) / 1_000_000_000
        return ('cgroup', cpus, seconds)
    # Host or VM: psutil's aggregate times, not the panel process or a remote node.
    return ('host', capacity, psutil.cpu_times()._asdict())


def _kr_cpu_delta(before, current, elapsed):
    if not before or before[:2] != current[:2] or elapsed < 0.25 or elapsed > 6:
        return None
    scope, cpus, latest = current
    old = before[2]
    if scope == 'cgroup':
        if latest < old:
            return None
        percent = 100 * (latest - old) / (elapsed * cpus)
    else:
        # Linux reports guest times twice; iowait, like idle, is not busy time.
        diff = {k: max(0.0, v - old[k]) for k, v in latest.items()
                if k not in ('guest', 'guest_nice')}
        total = sum(diff.values())
        if total <= 0:
            return None
        percent = 100 * (total - diff['idle'] - diff.get('iowait', 0)) / total
    return round(min(100.0, max(0.0, percent)), 1)


def _kr_memory(groups):
    unified = 'memory' not in groups
    paths = groups.get('memory') or groups.get('v2', [])
    limits = []
    for p in paths:
        raw = _kr_read(p/('memory.max' if unified else 'memory.limit_in_bytes'))
        if raw not in ('', 'max') and 0 < int(raw) < 2**60:
            limits.append(int(raw))
    if limits:
        # Same cgroup as the panel, including charged cache. Swap is not added.
        used = int(_kr_read(paths[0]/('memory.current' if unified else 'memory.usage_in_bytes')))
        total = min(limits)
        scope = 'cgroup'
    else:
        vm = psutil.virtual_memory()
        total = vm.total
        used = total - vm.available
        scope = 'host'
    if total <= 0 or used < 0:
        raise ValueError('invalid RAM counters')
    return dict(memory_percent=round(min(100.0, 100 * used / total), 1),
                memory_used=used, memory_total=total, memory_scope=scope)


def _kr_collect(previous, groups):
    values = {'cpu_percent': None, 'memory_percent': None}
    cpu = None
    try:
        cpu = _kr_cpu_source(groups)
        stamp = time.monotonic()
        values.update(cpu_scope=cpu[0], cpu_cores=cpu[1])
        if previous:
            dt = stamp - previous[0]
            values.update(cpu_percent=_kr_cpu_delta(previous[1], cpu, dt), cpu_seconds=round(dt, 2))
    except (OSError, ValueError, KeyError, psutil.Error, NotImplementedError):
        cpu = None
        stamp = time.monotonic()
    try:
        values.update(_kr_memory(groups))
    except (OSError, ValueError, psutil.Error, NotImplementedError):
        pass
    return (stamp, cpu), values


async def _kr_sample_loop():
    global _kr_sample
    previous = None
    groups = None
    refresh_at = 0.0
    while True:
        start = time.monotonic()
        try:
            if groups is None or start >= refresh_at:
                groups = await asyncio.to_thread(_kr_groups)
                refresh_at = start + 60
            previous, values = await asyncio.to_thread(_kr_collect, previous, groups)
            _kr_sample = (previous[0], values)
        except Exception as exc:
            logger.warning('Resource reading unavailable: %s', type(exc).__name__)
            previous = groups = _kr_sample = None
        await asyncio.sleep(max(.25, 2 - (time.monotonic() - start)))


def _kr_current():
    snap = _kr_sample
    if snap is None or time.monotonic() - snap[0] > 6:
        return {'cpu_percent': None, 'memory_percent': None}
    return dict(snap[1], sample_age=round(time.monotonic() - snap[0], 2))


@app.get('/api/dashboard/resources')
async def dashboard_resources(_=Depends(require_auth)):
    return JSONResponse(_kr_current(), headers={'Cache-Control': 'private, no-store'})


@app.on_event("startup")
async def startup():
    global http_client
    init_db()
    global ip_sweeper, presence_task
    ip_seats.db.init()
    ip_sweeper = asyncio.create_task(ip_seats.sweep())
    global _dashboard_task, _dashboard_stop, _kr_sampler
    _kr_sampler = asyncio.create_task(_kr_sample_loop())
    _dashboard_stop = asyncio.Event()
    try:
        _dashboard_restore()
    except sqlite3.Error as exc:
        logger.warning('Dashboard history unavailable: %s', exc)
    _dashboard_task = asyncio.create_task(_dashboard_writer())
    load_db()
    init_node_settings()
    presence_task = asyncio.create_task(presence.run())
    init_default_slots()
    migrate_legacy_uuids()
    limits = httpx.Limits(max_connections=500, max_keepalive_connections=100)
    timeout = httpx.Timeout(30.0, connect=10.0)
    http_client = httpx.AsyncClient(limits=limits, timeout=timeout, follow_redirects=True)
    asyncio.create_task(keep_alive())
    asyncio.create_task(github_check_loop())
    global _usage_task, _report_task, _checkpoint_task
    _usage_task=asyncio.create_task(usage_cache_updater_loop())
    _checkpoint_task=asyncio.create_task(_checkpoint_loop())
    asyncio.create_task(node_health_check_loop())
    _report_task=asyncio.create_task(report_usage_to_master_loop())
    await ensure_default_link()
    await restart_telegram_bot()
    asyncio.create_task(telegram_notifier_cron())

@app.on_event("shutdown")
async def shutdown():
    tasks=[t for t in (_usage_task,_report_task,_checkpoint_task) if t]
    for task in tasks:
        task.cancel()
    await asyncio.gather(*tasks,return_exceptions=True)
    await _checkpoint()
    if presence_task:
        presence_task.cancel()
        await asyncio.gather(presence_task, return_exceptions=True)
    if ip_sweeper:
        ip_sweeper.cancel()
        await asyncio.gather(ip_sweeper, return_exceptions=True)
    await ip_seats.stop()
    if _ki_job and not _ki_job.done():
        _ki_job.cancel()
        await asyncio.gather(_ki_job, return_exceptions=True)
    if _kr_sampler:
        _kr_sampler.cancel()
        await asyncio.gather(_kr_sampler, return_exceptions=True)
    if _dashboard_task:
        _dashboard_stop.set()
        await _dashboard_task
    await _dashboard_flush()
    await _stop_telegram_bot()
    await clear_expired_sessions()
    if http_client:
        await http_client.aclose()

import contextvars

_request_host_ctx: contextvars.ContextVar[str] = contextvars.ContextVar(
    "karasu_request_host", default=""
)

def _host_without_port(raw_host: str) -> str:
    h = raw_host.strip()
    if not h:
        return ""
    if h.startswith("["):
        return h.split("]")[0].lstrip("[")
    if h.count(":") == 1:
        return h.split(":", 1)[0]
    return h

@app.middleware("http")
async def _detect_public_host(request: Request, call_next):
    raw_host = (
        request.headers.get("x-forwarded-host", "").split(",")[0].strip()
        or request.headers.get("host", "")
    )
    host_only = _host_without_port(raw_host)
    token = _request_host_ctx.set(host_only) if host_only else None
    try:
        return await call_next(request)
    finally:
        if token is not None:
            _request_host_ctx.reset(token)

def get_domain() -> str:
    ctx_host = _request_host_ctx.get()
    if ctx_host:
        return ctx_host
    return (
        os.environ.get("RENDER_EXTERNAL_URL")
        or os.environ.get("RAILWAY_PUBLIC_DOMAIN")
        or os.environ.get("PUBLIC_DOMAIN")
        or "localhost"
    ).replace("https://", "").replace("http://", "")
    
def _personal_hostname(value):
    if not isinstance(value,str):return ''
    v=value.strip().lower().rstrip('.')
    if not 3<=len(v)<=253 or '.' not in v or v.split('.')[-1].isdigit():return ''
    return v if all(re.fullmatch(r'[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?',label) for label in v.split('.')) else ''

def _selected_domain():
    item=CONFIG.get('config_domain','')
    return _personal_hostname(item) if item and item in CUSTOM_ADDRESSES else ''

def generate_vless_link(
    uuid: str,
    remark: str = "エムエムディー",
    address: str = None,
    port: int = None,
    protocol: str = DEFAULT_PROTOCOL,
    fingerprint: str | None = None,
    alpn: str | None = None,
) -> str:
    """می‌سازد share-link متناسب با auth (vless/trojan) و ترابرد انتخاب‌شده
    (ws یا یکی از دو مد XHTTP: packet-up / stream-up). fingerprint/alpn در
    صورت ندادن، از پیش‌فرض‌های خودِ پروتکل استفاده می‌کنن. پورت همیشه 443 است
    و پارامتر port دیگه در نظر گرفته نمی‌شه.

    نکته‌ی مهم: برای هر دو auth، همون uid مخفیِ توی مسیر URL (/ws/{uid} یا
    /xhttp/{mode}/{uid}) واقعاً احراز هویت می‌کنه، نه UUID داخل هدر VLESS یا
    پسورد داخل هدر Trojan (که هیچ‌کدوم سمت سرور چک نمی‌شن) — پس برای Trojan هم
    از همون uid به‌عنوان password توی لینک استفاده می‌کنیم."""
    chosen = _selected_domain()
    domain = chosen or get_domain()
    addr = chosen or address or domain

    protocol = normalize_protocol(protocol)
    auth, transport = split_protocol(protocol)

    fp = (fingerprint or DEFAULT_FINGERPRINT).strip().lower() or DEFAULT_FINGERPRINT
    if fp not in FINGERPRINTS:
        fp = DEFAULT_FINGERPRINT

    alpn_val = (alpn or "").strip()
    if alpn_val not in ALPN_OPTIONS:
        alpn_val = DEFAULT_ALPN_BY_PROTOCOL.get(protocol, "http/1.1")

    # پورت ثابت و همیشه 443 — هر مقدار ورودی نادیده گرفته می‌شه
    use_port = DEFAULT_PORT

    if transport == "ws":
        path = f"/ws/{auth}/{uuid}?ed=2048"
        base_params = {"security": "tls", "type": "ws", "host": domain, "path": path, "sni": domain, "fp": fp, "alpn": alpn_val}
    else:
        # xhttp-packet-up / xhttp-stream-up
        mode = transport.replace("xhttp-", "")  # packet-up | stream-up
        path = f"/xhttp/{auth}/{mode}/{uuid}"
        base_params = {"security": "tls", "type": "xhttp", "mode": mode, "host": domain, "path": path, "sni": domain, "fp": fp, "alpn": alpn_val}

    if auth == "vless":
        params = {"encryption": "none", **base_params}
        scheme = "vless"
    else:
        # trojan:// user-info بخش، password هست نه uuid؛ چون سمت سرور چک نمی‌شه از
        # همون uid استفاده می‌کنیم تا برای کاربر هم مشخص و یکتا بمونه.
        params = base_params
        scheme = "trojan"

    query = "&".join(f"{k}={quote(str(v))}" for k, v in params.items())
    return f"{scheme}://{uuid}@{addr}:{use_port}?{query}#{quote(remark)}"


def link_for_variant(link: dict, uid: str, auth: str, address: str = None) -> str | None:
    """اگه variant مربوط به این auth (vless/trojan) روی این لینک فعال باشه، share-link
    مربوطه رو می‌سازه؛ وگرنه None برمی‌گردونه."""
    variant = sanitize_variants(link.get("variants")).get(auth)
    if not variant or not variant.get("enabled"):
        return None
    protocol = f"{auth}-{variant['transport']}"
    return generate_vless_link(
        uid,
        remark=f"{link.get('label', '')}",
        address=address,
        protocol=protocol,
        fingerprint=variant.get("fingerprint"),
        alpn=variant.get("alpn"),
    )

def links_for_all_variants(link: dict, uid: str, address: str = None) -> list[str]:
    """برای هر auth فعال روی این لینک، یک share-link می‌سازه (ممکنه ۱ یا ۲ تا خروجی بده)."""
    out = []
    for auth in AUTH_TYPES:
        share_link = link_for_variant(link, uid, auth, address=address)
        if share_link:
            out.append(share_link)
    return out

def uptime() -> str:
    secs = int(time.time() - stats["start_time"])
    h, m, s = secs // 3600, (secs % 3600) // 60, secs % 60
    return f"{h:02d}:{m:02d}:{s:02d}"

def parse_size_to_bytes(value: float, unit: str) -> int:
    unit = unit.upper()
    if unit == "GB": return int(value * 1024 * 1024 * 1024)
    if unit == "MB": return int(value * 1024 * 1024)
    if unit == "KB": return int(value * 1024)
    return int(value)

def parse_expires_at(raw: str | None) -> datetime | None:
    if not raw:
        return None
    try:
        normalised = raw.replace("Z", "+00:00")
        dt = datetime.fromisoformat(normalised)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt
    except Exception:
        return None

def seconds_until_expiry(expires_at_str: str | None) -> int | None:
    exp = parse_expires_at(expires_at_str)
    if exp is None:
        return None
    remaining = (exp - datetime.now(timezone.utc)).total_seconds()
    return max(0, int(remaining))

async def ensure_default_link():
    db=get_db()
    try:
        if db.execute("SELECT 1 FROM panel_migrations WHERE name='initial-link'").fetchone():
            return
    finally:
        db.close()
    async with LINKS_LOCK:
        if not LINKS:
            LINKS[str(uuid.uuid4())] = {
                "label": "エムエムディー",
                "limit_bytes": 0,
                "used_bytes": 0,
                "max_connections": 0,
                "created_at": datetime.now(timezone.utc).isoformat(),
                "active": True,
                "expires_at": None,
                "variants": default_variants(),
                "port": DEFAULT_PORT,
            }

    await save_db()
    db=get_db()
    try:
        db.execute("INSERT OR IGNORE INTO panel_migrations VALUES('initial-link')")
        db.commit()
    finally:
        db.close()

async def find_uid_by_label(label: str) -> str | None:
    async with LINKS_LOCK:
        for uid, data in LINKS.items():
            if data["label"] == label:
                return uid
    return None

_UUID_RE = re.compile(r'^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$')

def migrate_legacy_uuids():
    """One-time migration: older versions of this panel used the link's label
    as its VLESS uuid (e.g. 'Default', 'Ali'). Modern clients (Hiddify, Clash
    Meta, and other sing-box/Xray-based apps) reject non-UUID ids outright.
    This rewrites any such legacy link to use a real UUID, keeping its label,
    quota, usage, and expiry intact."""
    conn = get_db()
    try:
        changed = False
        for old_uid, link in list(LINKS.items()):
            if _UUID_RE.match(old_uid):
                continue
            new_uid = str(uuid.uuid4())
            for table in ("links","usage_sources","usage_pending","node_usage"):
                conn.execute("UPDATE "+table+" SET uuid=? WHERE uuid=?", (new_uid,old_uid))
            del LINKS[old_uid]
            LINKS[new_uid] = link
            changed = True
            logger.info(f"Migrated legacy link '{link['label']}' to a standard UUID.")
        if changed:
            conn.commit()
    except Exception as e:
        logger.error(f"Error migrating legacy uuids: {e}")
        raise
    finally:
        conn.close()

def ip_account_limit(uid):
    row = LINKS.get(uid)
    if not row or not row.get('active'):
        return None
    expires = parse_expires_at(row.get('expires_at'))
    if expires is not None and expires <= datetime.now(timezone.utc):
        return None
    return max(0, int(row.get('max_connections') or 0))


ip_sweeper = None
ip_seats = ip_slots.Seats(ip_slots.Registry(DB_FILE, CONFIG['secret']), CONFIG,
                          ip_account_limit, lambda: http_client)
presence = ip_slots.Presence(ip_seats)
presence_task = None


async def online_snapshot():
    snapshot = await presence.counts()
    if snapshot is None:
        return None
    return {uid:n for uid,n in snapshot.items() if n and ip_account_limit(uid) is not None}


@app.post('/api/node/ip-seats')
async def ip_seat_api(request: Request):
    mine = CONFIG.get('my_api_token') or ''
    supplied = request.headers.get('X-Node-Token', '')
    if not mine or not secrets.compare_digest(mine.encode(), supplied.encode()):
        raise HTTPException(401, 'Unauthorized')
    if get_panel_role() != 'master':
        raise HTTPException(409, 'Not the master')
    body = await request.json()
    if not isinstance(body, dict):
        raise HTTPException(400, 'Invalid request')
    op = body.get('op')
    if op == 'traffic':
        return {'result': presence.accept(body.get('rows'))}
    if op == 'presence':
        return JSONResponse({'result': await online_snapshot()}, headers={'Cache-Control':'no-store'})
    if op == 'counts':
        return JSONResponse({'result': await ip_seats.local('counts')}, headers={'Cache-Control':'no-store'})
    uid, holder = body.get('uid'), body.get('holder')
    if (op not in ('take','renew','drop') or not isinstance(uid,str) or not 1 <= len(uid) <= 128
            or not isinstance(holder,str) or not re.fullmatch('[0-9a-f]{32}',holder)):
        raise HTTPException(400, 'Invalid request')
    return {'result': await ip_seats.local(op, uid, ip_slots.ip_text(body.get('ip')), holder)}


def get_request_ip(request: Request) -> str:
    forwarded = request.headers.get("x-forwarded-for")
    if forwarded:
        return forwarded.split(",")[0].strip()
    if request.client:
        return request.client.host
    return "unknown"

async def remove_ip_from_link(uid: str, ip: str):
    async with connections_lock:
        if uid in link_ip_map:
            link_ip_map[uid].discard(ip)
            if not link_ip_map[uid]:
                link_ip_map.pop(uid, None)

async def close_connections_for_link(uid: str):
    async with connections_lock:
        to_close = [cid for cid, info in connections.items() if info.get("uuid") == uid]
    for cid in to_close:
        ws = connection_sockets.get(cid)
        if ws:
            try:
                await ws.close(code=1000, reason="link deleted")
            except Exception:
                pass
        async with connections_lock:
            connections.pop(cid, None)
        connection_sockets.pop(cid, None)
    async with connections_lock:
        link_ip_map.pop(uid, None)

def _is_admin_chat(chat_id, admin_id) -> bool:
    if str(chat_id) != str(admin_id):
        logger.warning(
            f"Telegram Bot: ignored message from chat_id={chat_id} "
            f"(configured admin_id={admin_id!r} does not match)"
        )
        return False
    return True

async def _stop_telegram_bot():
    global bot, bot_polling_task
    if bot is not None:
        try:
            bot.stop_polling()
        except Exception:
            pass
    if bot_polling_task is not None and not bot_polling_task.done():
        bot_polling_task.cancel()
        try:
            await bot_polling_task
        except (asyncio.CancelledError, Exception):
            pass
    bot = None
    bot_polling_task = None

async def restart_telegram_bot():
    global bot, bot_polling_task
    if not TELEBOT_AVAILABLE:
        logger.warning("Telegram Bot is disabled because pyTelegramBotAPI library is not installed.")
        return

    await _stop_telegram_bot()

    token = CONFIG.get("telegram_token")
    admin_id = CONFIG.get("telegram_admin_id")
    if not token or not admin_id:
        logger.info("Telegram Bot configuration is incomplete. Disabled.")
        return

    logger.info("Restarting Telegram Bot with official library...")
    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            await client.get(f"https://api.telegram.org/bot{token}/deleteWebhook?drop_pending_updates=true")
            me_resp = await client.get(f"https://api.telegram.org/bot{token}/getMe")
            me_data = me_resp.json()
            if not me_data.get("ok"):
                logger.error(f"Telegram Bot: token rejected by Telegram ({me_data.get('description')}). Bot NOT started.")
                return
            logger.info(f"Telegram Bot: token verified, connected as @{me_data['result'].get('username')}")
    except Exception as e:
        logger.error(f"Telegram Bot: could not reach Telegram API, bot NOT started: {e}")
        return

    bot = AsyncTeleBot(token)

    @bot.message_handler(commands=['start'])
    async def cmd_start(message):
        if not _is_admin_chat(message.chat.id, admin_id):
            return
        await bot.send_message(message.chat.id, L("welcome"), parse_mode="HTML", reply_markup=build_main_keyboard())

    @bot.message_handler(commands=['stats'])
    async def cmd_stats(message):
        if not _is_admin_chat(message.chat.id, admin_id):
            return
        s_data = await get_internal_stats()
        await bot.send_message(message.chat.id, make_stats_text(s_data), parse_mode="HTML")

    @bot.message_handler(commands=['users'])
    async def cmd_users(message):
        if not _is_admin_chat(message.chat.id, admin_id):
            return
        utext = await make_users_text()
        await bot.send_message(message.chat.id, utext, parse_mode="HTML")

    @bot.message_handler(commands=['top'])
    async def cmd_top(message):
        if not _is_admin_chat(message.chat.id, admin_id):
            return
        utext = await make_top_users_text()
        await bot.send_message(message.chat.id, utext, parse_mode="HTML")

    @bot.message_handler(commands=['create'])
    async def cmd_create(message):
        if not _is_admin_chat(message.chat.id, admin_id):
            return
        resp = await handle_create_command(message.text)
        await bot.send_message(message.chat.id, resp, parse_mode="HTML")

    @bot.message_handler(commands=['addaddr'])
    async def cmd_addaddr(message):
        if not _is_admin_chat(message.chat.id, admin_id):
            return
        resp = await handle_addaddr_command(message.text)
        await bot.send_message(message.chat.id, resp, parse_mode="HTML")

    @bot.message_handler(commands=['disable'])
    async def cmd_disable(message):
        if not _is_admin_chat(message.chat.id, admin_id):
            return
        resp = await handle_toggle_command(message.text, False)
        await bot.send_message(message.chat.id, resp, parse_mode="HTML")

    @bot.message_handler(commands=['enable'])
    async def cmd_enable(message):
        if not _is_admin_chat(message.chat.id, admin_id):
            return
        resp = await handle_toggle_command(message.text, True)
        await bot.send_message(message.chat.id, resp, parse_mode="HTML")

    @bot.message_handler(commands=['reset'])
    async def cmd_reset(message):
        if not _is_admin_chat(message.chat.id, admin_id):
            return
        resp = await handle_reset_command(message.text)
        await bot.send_message(message.chat.id, resp, parse_mode="HTML")

    @bot.callback_query_handler(func=lambda call: True)
    async def handle_callback(call):
        if not _is_admin_chat(call.message.chat.id, admin_id):
            return
        await bot.answer_callback_query(call.id)

        if call.data == "tg_lang_toggle":
            CONFIG["bot_lang"] = "fa" if bot_lang() == "en" else "en"
            await save_db()
            await bot.send_message(call.message.chat.id, L("lang_switched"), parse_mode="HTML", reply_markup=build_main_keyboard())
        elif call.data == "tg_stats":
            s_data = await get_internal_stats()
            await bot.send_message(call.message.chat.id, make_stats_text(s_data), parse_mode="HTML", reply_markup=build_main_keyboard())
        elif call.data == "tg_users":
            utext = await make_users_text()
            await bot.send_message(call.message.chat.id, utext, parse_mode="HTML", reply_markup=build_main_keyboard())
        elif call.data == "tg_top":
            utext = await make_top_users_text()
            await bot.send_message(call.message.chat.id, utext, parse_mode="HTML", reply_markup=build_main_keyboard())
        elif call.data == "tg_create_guide":
            await bot.send_message(call.message.chat.id, L("create_guide"), parse_mode="HTML", reply_markup=build_main_keyboard())
        elif call.data == "tg_add_ip_guide":
            await bot.send_message(call.message.chat.id, L("addip_guide"), parse_mode="HTML", reply_markup=build_main_keyboard())

    async def _run_polling(bot_instance):
        try:
            await bot_instance.infinity_polling()
        except Exception as e:
            logger.error(f"Telegram Bot: polling loop stopped unexpectedly: {e}")

    bot_polling_task = asyncio.create_task(_run_polling(bot))
    logger.info("Telegram Bot is now polling for updates.")

async def send_tg_message(text: str):
    global bot
    admin_id = CONFIG.get("telegram_admin_id")
    if bot and admin_id:
        try:
            await bot.send_message(admin_id, text, parse_mode="HTML")
        except Exception as e:
            logger.error(f"Error sending TG notification: {e}")

def _notify_connections_enabled() -> bool:
    return str(CONFIG.get("notify_connections", "0")) in ("1", "true", "True")

async def _log_connection_event(event: str, label: str, uid: str, ip: str, extra: str = ""):
    """Logs every client connect/disconnect and, if enabled in Settings,
    forwards the same event to the admin via Telegram."""
    verb = "Connected" if event == "connect" else "Disconnected"
    suffix = f" - {extra}" if extra else ""
    logger.info(f"{verb}: link='{label}' ({uid}) from {ip}{suffix}")
    if _notify_connections_enabled():
        icon = "🟢" if event == "connect" else "🔴"
        verb_fa = "متصل شد" if event == "connect" else "قطع اتصال شد"
        msg = f"{icon} <b>{html.escape(label)}</b> {verb_fa}\nIP: <code>{html.escape(ip)}</code>"
        if extra:
            msg += f"\n{html.escape(extra)}"
        await send_tg_message(msg)

def fmt_exp_py(ea: str | None) -> str:
    if not ea:
        return "∞"
    exp = parse_expires_at(ea)
    if not exp:
        return "∞"
    diff = exp - datetime.now(timezone.utc)
    seconds = diff.total_seconds()
    if seconds <= 0:
        return "Expired"
    days = int(seconds // 86400)
    if days > 0:
        return f"{days}d"
    hours = int(seconds // 3600)
    if hours > 0:
        return f"{hours}h"
    minutes = int(seconds // 60)
    return f"{minutes}m"

    # ═══════════════════════════════════════════════════════════════════════
# 🧊 Total Usage Cache (Master + Nodes)
# ═══════════════════════════════════════════════════════════════════════
# One monotone counter per remote link lifetime. A slot is a location, not an identity.
_node_usage_cache = {}
_usage_task = None
_report_task = None
_checkpoint_task = None
_recent_samples = {}
_snapshot_versions = {}

def _origin(node):
    return node['address'].strip().rstrip('/').removeprefix('https://').removeprefix('http://')

def _meter(link):
    if not link.get('meter_id'):
        link['meter_id']=uuid.uuid4().hex
    return link['meter_id']

def _setup_usage(db):
    db.executescript("""
    CREATE TABLE IF NOT EXISTS usage_sources(
        uuid TEXT NOT NULL, source TEXT NOT NULL, origin TEXT NOT NULL,
        observed INTEGER NOT NULL, baseline INTEGER NOT NULL DEFAULT 0,
        PRIMARY KEY(uuid,source));
    CREATE TABLE IF NOT EXISTS usage_pending(
        uuid TEXT NOT NULL, origin TEXT NOT NULL, reset_id TEXT NOT NULL,
        PRIMARY KEY(uuid,origin));
    CREATE TABLE IF NOT EXISTS panel_migrations(name TEXT PRIMARY KEY);
    """)
    if not db.execute("SELECT 1 FROM panel_migrations WHERE name='usage-v1'").fetchone():
        for row in db.execute('''SELECT u.*,n.address FROM node_usage u
            LEFT JOIN nodes n ON n.slot=u.node_slot''').fetchall():
            origin = _origin(row) if row['address'] else ''
            source = 'legacy:'+origin if origin else 'archive:'+str(row['node_slot'])
            db.execute("""INSERT INTO usage_sources(uuid,source,origin,observed) VALUES(?,?,?,?)
              ON CONFLICT(uuid,source) DO UPDATE SET observed=max(observed,excluded.observed)""",
              (row['uuid'],source,origin,max(0,int(row['used_bytes'] or 0))))
        db.execute("INSERT INTO panel_migrations VALUES('usage-v1')")
    db.execute("UPDATE links SET meter_id=lower(hex(randomblob(16))) WHERE meter_id='' OR meter_id IS NULL")
    db.commit()

def invalidate_node_usage_cache(uid=None):
    if uid is None:
        _node_usage_cache.clear()
        _recent_samples.clear()
    else:
        _node_usage_cache.pop(uid,None)

def _total(db,uid):
    return db.execute('SELECT COALESCE(SUM(observed-baseline),0) FROM usage_sources WHERE uuid=?',(uid,)).fetchone()[0]

def get_total_node_usage(uid):
    db=get_db()
    try:
        return _total(db,uid)
    finally:
        db.close()

def get_cached_node_usage(uid):
    if uid not in _node_usage_cache:
        _node_usage_cache[uid]=get_total_node_usage(uid)
    return _node_usage_cache[uid]

async def get_total_usage(uid):
    return int(LINKS[uid]['used_bytes'])+get_cached_node_usage(uid) if uid in LINKS else 0

def _record(db,uid,origin,amount,meter='',*,push=False):
    if uid not in LINKS or amount<0 or not origin:
        return False
    if db.execute('SELECT 1 FROM usage_pending WHERE uuid=? AND origin=?',(uid,origin)).fetchone():
        return False
    legacy='legacy:'+origin
    source='meter:'+meter if meter else legacy
    if push:
        if not meter or not db.execute('SELECT 1 FROM usage_sources WHERE uuid=? AND source=? AND origin=?',
                                       (uid,source,origin)).fetchone():
            return False
    elif meter:
        old=db.execute('SELECT observed,baseline FROM usage_sources WHERE uuid=? AND source=?',(uid,legacy)).fetchone()
        if old:
            db.execute('UPDATE OR IGNORE usage_sources SET source=? WHERE uuid=? AND source=?',(source,uid,legacy))
    if not push:
        db.execute("UPDATE usage_sources SET origin='' WHERE uuid=? AND origin=? AND source<>?",(uid,origin,source))
    db.execute("""INSERT INTO usage_sources(uuid,source,origin,observed) VALUES(?,?,?,?)
        ON CONFLICT(uuid,source) DO UPDATE SET observed=max(observed,excluded.observed),origin=excluded.origin""",
        (uid,source,origin,amount))
    return True

def _commit_samples(db,ids,origin):
    totals={uid:_total(db,uid) for uid in ids}
    db.commit()
    _node_usage_cache.update(totals)
    for uid in ids:
        _recent_samples[uid,origin]=time.monotonic()

def _local_reset(db,uid,reset_id):
    db.execute("UPDATE links SET used_bytes=0,meter_id=? WHERE uuid=?",(reset_id,uid))
    db.execute("UPDATE usage_sources SET baseline=observed,origin='' WHERE uuid=?",(uid,))

def _reset_memory(uid,reset_id):
    _snapshot_versions[uid]=reset_id
    LINKS[uid].update(used_bytes=0,meter_id=reset_id)
    _node_usage_cache[uid]=0
    notified_uids.discard('quota_'+uid)

def _active_nodes():
    return [n for n in get_all_nodes() if n.get('address') and n.get('enabled',True)]

async def _remote_sample(node,uid):
    from nodes import usage_sample, reset_one
    slot=node['slot']
    origin=_origin(node)
    version=_snapshot_versions.get(uid)
    db=get_db()
    try:
        row=db.execute('SELECT reset_id FROM usage_pending WHERE uuid=? AND origin=?',(uid,origin)).fetchone()
    finally:
        db.close()
    if row:
        data=await reset_one(slot,uid,row[0])
        if not data:
            return False
    else:
        data=await usage_sample(slot,uid)
        if data is None:
            return False
    if version!=_snapshot_versions.get(uid) or uid not in LINKS or not _ki_same_node(node):
        return False
    db=get_db()
    try:
        if row:
            db.execute('DELETE FROM usage_pending WHERE uuid=? AND origin=? AND reset_id=?',(uid,origin,row[0]))
            db.execute('DELETE FROM usage_sources WHERE uuid=? AND source=?',(uid,'legacy:'+origin))
        if _record(db,uid,origin,int(data['used_bytes']),data.get('meter_id','')):
            _commit_samples(db,[uid],origin)
            return True
        return False
    finally:
        db.close()

_usage_limit=asyncio.Semaphore(6)
async def _sample_safe(node,uid):
    try:
        async with _usage_limit:
            async with _ki_lock(('meter',uid,_origin(node))):
                if uid in LINKS and _ki_same_node(node):
                    return await _remote_sample(node,uid)
    except Exception as exc:
        logger.warning('Usage unavailable in slot %s: %s',node['slot'],type(exc).__name__)
    return False

async def _refresh_usage(nodes=None,force=False):
    targets=_active_nodes() if nodes is None else nodes
    pending=[]
    for u in list(LINKS):
        for node in targets:
            if force or time.monotonic()-_recent_samples.get((u,_origin(node)),-1e9)>45:
                pending.append((node,u))
                if len(pending)==24:
                    await asyncio.gather(*(_sample_safe(n,key) for n,key in pending))
                    pending.clear()
    if pending:
        await asyncio.gather(*(_sample_safe(n,key) for n,key in pending))

async def _final_sample(node):
    try:
        await asyncio.wait_for(_refresh_usage([node],force=True),timeout=5)
    except asyncio.TimeoutError:
        logger.warning("Retaining last confirmed usage in slot %s",node['slot'])

async def _reset_all(uid):
    async with _ki_lock(('reset',uid)):
        nodes=_active_nodes()
        async with LINKS_LOCK:
            if uid not in LINKS:
                raise HTTPException(404,'link not found')
            rid=uuid.uuid4().hex
            db=get_db()
            try:
                _local_reset(db,uid,rid)
                for n in nodes:
                    db.execute('INSERT OR REPLACE INTO usage_pending VALUES(?,?,?)',(uid,_origin(n),uuid.uuid4().hex))
                    _recent_samples.pop((uid,_origin(n)),None)
                db.commit()
                _reset_memory(uid,rid)
            finally:
                db.close()
    # Deliver outside the lock. Failed deliveries remain queued in SQLite.
    jobs=[asyncio.create_task(_sample_safe(n,uid)) for n in nodes]
    if jobs:
        try:
            await asyncio.wait(jobs,timeout=8)
        finally:
            for job in jobs:
                if not job.done():
                    job.cancel()
            await asyncio.gather(*jobs,return_exceptions=True)
    db=get_db()
    try:
        pending={r[0] for r in db.execute('SELECT origin FROM usage_pending WHERE uuid=?',(uid,))}
        return [n['slot'] for n in nodes if _origin(n) in pending]
    finally:
        db.close()

async def _remove_link(uid):
    async with LINKS_LOCK:
        db=get_db()
        try:
            for table in ('links','usage_sources','usage_pending','node_usage'):
                db.execute('DELETE FROM '+table+' WHERE uuid=?',(uid,))
            db.execute("INSERT OR IGNORE INTO panel_migrations VALUES('initial-link')")
            db.commit()
            LINKS.pop(uid,None)
            invalidate_node_usage_cache(uid)
            _snapshot_versions.pop(uid,None)
            for key in list(_recent_samples):
                if key[0]==uid:
                    del _recent_samples[key]
        finally:
            db.close()
    await close_connections_for_link(uid)

async def _checkpoint():
    async with LINKS_LOCK:
        db=get_db()
        try:
            db.executemany('UPDATE links SET used_bytes=? WHERE uuid=? AND used_bytes<>?',
                [(l['used_bytes'],u,l['used_bytes']) for u,l in LINKS.items()])
            db.commit()
        finally:
            db.close()

async def _checkpoint_loop():
    while True:
        await asyncio.sleep(10)
        try:
            await _checkpoint()
        except sqlite3.Error:
            logger.exception('Traffic checkpoint failed')

async def get_internal_stats():
    async with connections_lock:
        conn_count = len(connections)
    return {
        "active_connections": conn_count,
        "total_traffic_mb": round(stats["total_bytes"] / (1024 * 1024), 2),
        "total_requests": stats["total_requests"],
        "total_errors": stats["total_errors"],
        "uptime": uptime(),
        "links_count": len(LINKS),
        "domain": get_domain(),
        **{key: value for key, value in _kr_current().items() if key in ("cpu_percent", "memory_percent")},
    }

def make_stats_text(s_data) -> str:
    def metric(value):
        return "—" if value is None else f"{value:.1f}%"
    return L(
        "stats",
        domain=s_data.get("domain", "-"),
        cpu=metric(s_data.get("cpu_percent")),
        mem=metric(s_data.get("memory_percent")),
        uptime=s_data.get("uptime", "-"),
        active=s_data.get("active_connections", 0),
        traffic=s_data.get("total_traffic_mb", 0),
        links=s_data.get("links_count", 0),
    )

async def make_users_text() -> str:
    lines = [L("users_title")]
    async with LINKS_LOCK:
        items = list(LINKS.items())

    if not items:
        return L("no_inbounds")

    for uid, data in items:
        used = _fmt_bytes(await get_total_usage(uid))
        limit = _fmt_bytes(data["limit_bytes"]) if data["limit_bytes"] > 0 else "∞"
        ex = fmt_exp_py(data.get("expires_at"))
        status = L("status_on") if data["active"] else L("status_off")
        lines.append(L("users_line", label=data['label'], used=used, limit=limit, exp=ex, status=status))

    return "\n".join(lines[:35])

async def make_top_users_text() -> str:
    lines = [L("top_title")]
    async with LINKS_LOCK:
        items = list(LINKS.items())
    if not items:
        return L("no_inbounds")

    sorted_items = sorted(items, key=lambda x: x[1].get("used_bytes", 0)+get_cached_node_usage(x[0]), reverse=True)[:5]
    for i, (uid, data) in enumerate(sorted_items, 1):
        used = _fmt_bytes(await get_total_usage(uid))
        limit = _fmt_bytes(data["limit_bytes"]) if data["limit_bytes"] > 0 else "∞"
        lines.append(L("top_line", i=i, label=data['label'], used=used, limit=limit))
    return "\n".join(lines)

async def handle_create_command(text: str):
    parts = text.split()
    if len(parts) < 2:
        return L("create_format")
    label = parts[1]
    if not re.match(r'^[a-zA-Z0-9\-_. \u0600-\u06FF\u200c\u200d\u2600-\u27BF\uFE0F\U0001F300-\U0001F5FF\U0001F600-\U0001F64F\U0001F680-\U0001F6FF\U0001F900-\U0001F9FF\U0001FA00-\U0001FAFF\U0001F1E6-\U0001F1FF\s]+$', label, re.UNICODE,):
        return L("create_bad_name")

    limit_value = 0.0
    days_valid = 0

    if len(parts) >= 3:
        try:
            limit_value = float(parts[2])
        except ValueError:
            return L("create_bad_limit")

    if len(parts) >= 4:
        try:
            days_valid = int(parts[3])
        except ValueError:
            return L("create_bad_days")

    async with LINKS_LOCK:
        if any(v["label"] == label for v in LINKS.values()):
            return L("create_exists", label=label)

    limit_bytes = 0 if limit_value <= 0 else parse_size_to_bytes(limit_value, "GB")
    expires_at = None
    if days_valid > 0:
        expires_at = (datetime.now(timezone.utc) + timedelta(days=days_valid)).isoformat()

    uid = str(uuid.uuid4())
    async with LINKS_LOCK:
        LINKS[uid] = {
            "label": label,
            "limit_bytes": limit_bytes,
            "used_bytes": 0,
            "max_connections": 0,
            "created_at": datetime.now(timezone.utc).isoformat(),
            "active": True,
            "expires_at": expires_at,
            "variants": default_variants(),
            "port": DEFAULT_PORT,
        }

    await save_db()
    if uid in LINKS:
        asyncio.create_task(_ki_write(uid,push_user_to_all_nodes,_ki_payload(uid,LINKS[uid])))
    vless_link = "\n".join(links_for_all_variants(LINKS[uid], uid))
    sub_url = f"https://{get_domain()}/sub/{uid}"

    quota_str = _fmt_bytes(limit_bytes) if limit_bytes > 0 else L("unlimited")
    expiry_str = L("days_fmt", days=days_valid) if days_valid > 0 else L("unlimited")

    return L(
        "create_success",
        label=label, quota=quota_str, expiry=expiry_str,
        vless=vless_link, sub=sub_url,
    )

async def handle_addaddr_command(text: str) -> str:
    parts = text.split()
    if len(parts) < 2:
        return L("addaddr_format")
    addr = parts[1].strip()
    if not re.match(r'^[a-zA-Z0-9\-_. ]+$', addr):
        return L("addaddr_invalid")
    async with CUSTOM_ADDRESSES_LOCK:
        if addr in CUSTOM_ADDRESSES:
            return L("addaddr_exists", addr=addr)
        CUSTOM_ADDRESSES.append(addr)
    await save_db()
    return L("addaddr_success", addr=addr)

async def handle_toggle_command(text: str, active_state: bool) -> str:
    parts = text.split()
    if len(parts) < 2:
        action_name = "enable" if active_state else "disable"
        return L("toggle_format", action=action_name)
    name = parts[1].strip()
    uid = await find_uid_by_label(name)
    if uid is None:
        return L("not_found", name=name)
    async with LINKS_LOCK:
        LINKS[uid]["active"] = active_state
    await save_db()
    if uid in LINKS:
        asyncio.create_task(_ki_write(uid,sync_user_to_all_nodes,_ki_payload(uid,LINKS[uid])))
    state_str = L("state_enabled") if active_state else L("state_disabled")
    return L("toggle_success", name=name, state=state_str)

async def handle_reset_command(text: str) -> str:
    parts = text.split()
    if len(parts) < 2:
        return L("reset_format")
    name = parts[1].strip()
    uid = await find_uid_by_label(name)
    if uid is None:
        return L("not_found", name=name)
    waiting=await _reset_all(uid)
    if waiting:
        return "ریست در انتظار اتصال نودها "+str(waiting)
    return L("reset_success", name=name)

async def telegram_notifier_cron():
    while True:
        try:
            token = CONFIG.get("telegram_token")
            admin_id = CONFIG.get("telegram_admin_id")
            if not token or not admin_id:
                await asyncio.sleep(60)
                continue

            async with LINKS_LOCK:
                items = list(LINKS.items())
            
            for uid, data in items:
                if not data["active"]:
                    continue
                
                master_used = data["used_bytes"]
                limit = data["limit_bytes"]
                label = data["label"]

                # مصرف کل شامل نودها
                used = master_used + get_cached_node_usage(uid)
                
                if limit > 0 and used >= limit:
                    notif_key = f"quota_{uid}"
                    if notif_key not in notified_uids:
                        msg = L("quota_alert", label=label, used=_fmt_bytes(used), limit=_fmt_bytes(limit))
                        await send_tg_message(msg)
                        notified_uids.add(notif_key)
                        await create_notification(
                            type="quota",
                            title=f"Quota exceeded: {label}",
                            message=f"{label} used {_fmt_bytes(used)} of {_fmt_bytes(limit)}",
                        )
                
                expires_at_str = data.get("expires_at")
                if expires_at_str:
                    exp = parse_expires_at(expires_at_str)
                    if exp and exp < datetime.now(timezone.utc):
                        notif_key = f"expiry_{uid}"
                        if notif_key not in notified_uids:
                            msg = L("expiry_alert", label=label, exp=expires_at_str)
                            await send_tg_message(msg)
                            notified_uids.add(notif_key)
                            await create_notification(
                                type="expiry",
                                title=f"Expired: {label}",
                                message=f"{label} has expired on {expires_at_str}",
                            )
                            
        except Exception as e:
            logger.error(f"Error in notification cron: {e}")
            
        await asyncio.sleep(60)

@app.get("/", response_class=HTMLResponse)
async def root():
    return HTMLResponse(content='''<!DOCTYPE html>
<html>
<head>
<title>カラス</title>
<link rel="icon" type="image/svg+xml" sizes="any" href="data:image/svg+xml;base64,PHN2ZyB4bWxucz0iaHR0cDovL3d3dy53My5vcmcvMjAwMC9zdmciIHZpZXdCb3g9IjAgLTEyIDE0NCAxNDQiIHdpZHRoPSIxNDQiIGhlaWdodD0iMTQ0Ij48ZGVmcz48bGluZWFyR3JhZGllbnQgaWQ9ImtyLWVkZ2UiIGdyYWRpZW50VW5pdHM9InVzZXJTcGFjZU9uVXNlIiB4MT0iMzgiIHkxPSIxNyIgeDI9Ijc5IiB5Mj0iMTAyIj48c3RvcCBzdG9wLWNvbG9yPSIjNjRlZmJjIi8+PHN0b3Agb2Zmc2V0PSIuNDMiIHN0b3AtY29sb3I9IiNjYWY4ZWYiLz48c3RvcCBvZmZzZXQ9Ii43NSIgc3RvcC1jb2xvcj0iI2JjOWJmZiIvPjxzdG9wIG9mZnNldD0iMSIgc3RvcC1jb2xvcj0iIzk5NTJlZCIvPjwvbGluZWFyR3JhZGllbnQ+PGxpbmVhckdyYWRpZW50IGlkPSJrci1pbmsiIGdyYWRpZW50VW5pdHM9InVzZXJTcGFjZU9uVXNlIiB4MT0iNDIiIHkxPSIxMCIgeDI9IjY3IiB5Mj0iMTA0Ij48c3RvcCBzdG9wLWNvbG9yPSIjMTk0ODNmIi8+PHN0b3Agb2Zmc2V0PSIuMzMiIHN0b3AtY29sb3I9IiMxMDFiMjIiLz48c3RvcCBvZmZzZXQ9Ii41OSIgc3RvcC1jb2xvcj0iIzBiMGIxMyIvPjxzdG9wIG9mZnNldD0iMSIgc3RvcC1jb2xvcj0iIzI4MTY0MSIvPjwvbGluZWFyR3JhZGllbnQ+PGxpbmVhckdyYWRpZW50IGlkPSJrci1xdWlsbCIgeDE9IjAiIHkxPSIxIiB4Mj0iLjgiIHkyPSIuMiI+PHN0b3Agc3RvcC1jb2xvcj0iI2FmNzRmZiIvPjxzdG9wIG9mZnNldD0iMSIgc3RvcC1jb2xvcj0iIzkyNzFlZCIgc3RvcC1vcGFjaXR5PSIwIi8+PC9saW5lYXJHcmFkaWVudD48L2RlZnM+PHBhdGggZmlsbD0idXJsKCNrci1pbmspIiBzdHJva2U9InVybCgja3ItZWRnZSkiIHN0cm9rZS13aWR0aD0iNSIgc3Ryb2tlLWxpbmVqb2luPSJyb3VuZCIgZD0iTTcgODBDMjAgNjMgMjAgMzkgMzMgMjRDNDkgNSA3NiA0IDk0IDMwQzExNyAzNSAxMzIgNDQgMTM4IDYxUTEyNiA1NSAxMDUgNTdMODggNjBRNzkgNjkgODEgODVMNzQgODBRNzEgOTggNTQgMTEyTDU3IDk0TDM0IDEwNUw0NCA4NEwxNyA5NUwyOSA3MVoiLz48cGF0aCBmaWxsPSIjNmJlZWMzIiBkPSJNMjIgNThRMzYgNSA3MiAxN0M0OCAxNSAzNyAzOCAyMiA1OFoiLz48cGF0aCBmaWxsPSIjNWZiZGFkIiBvcGFjaXR5PSIuNTgiIGQ9Ik0zMCA1OVE0NSAyMyA2NyAyMlE0OCAyOCAzMCA1OVoiLz48cGF0aCBmaWxsPSJ1cmwoI2tyLXF1aWxsKSIgZD0iTTE5IDkwTDY0IDQyUTUyIDcyIDE5IDkwTTM3IDEwMEw3NCA1M1E2NSA4MyAzNyAxMDBNNTYgMTA4TDc2IDY3UTcyIDk1IDU2IDEwOCIvPjxwYXRoIGZpbGw9IiMwYTBjMTIiIGQ9Ik00OSA0MlE3MyAyNiA5NCAzMEw4NiA1Mkw1NCA1NEw2NCA0M1oiLz48cGF0aCBmaWxsPSJ1cmwoI2tyLWVkZ2UpIiBkPSJNOTIgMzJRMTE5IDM3IDEzNCA1NlExMTEgNDQgODQgNDdaIi8+PHBhdGggZmlsbD0iIzM1NTQ1OSIgZD0iTTg4IDQ0TDk4IDM2TDEwNCAzOEw5NiAzOVoiLz48cGF0aCBmaWxsPSIjYWNhNGNjIiBkPSJNODQgNTFRMTA4IDQ4IDEyOSA1NFExMDkgNTIgODggNThaIi8+PHBhdGggZmlsbD0iIzY4ZmFjMSIgZD0iTTYxIDM2UTcyIDM2IDgyIDQxUTY5IDUxIDYxIDM2WiIvPjxjaXJjbGUgY3g9IjcyIiBjeT0iNDAiIHI9IjMiIGZpbGw9IiMwOTEzMTUiLz48Y2lyY2xlIGN4PSI3My40IiBjeT0iMzkuNCIgcj0iMS4xNSIgZmlsbD0id2hpdGUiLz48L3N2Zz4=">
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1, viewport-fit=cover">
<style>
  *{margin:0;padding:0}
  html,body{height:100%;width:100%;overflow:hidden;background:#000}
  #intro-video{
    position:fixed;
    top:0;
    left:0;
    width:100vw;
    height:100vh;
    object-fit:cover;
    z-index:1;
  }
  .fallback{
    position:fixed;
    top:0;
    left:0;
    width:100%;
    height:100%;
    background:#000 url('/client/jet_website_under_1mb.jpg') no-repeat center center;
    background-size:cover;
    z-index:0;
  }
  #intro-glow{display:none}
  @media (orientation:portrait) and (max-width:1024px){
    #intro-glow{
      display:block;position:fixed;inset:0;width:100%;height:100%;
      object-fit:cover;transform:scale(1.18);pointer-events:none;
      filter:blur(28px) brightness(.58) saturate(.94);z-index:1;
    }
    #intro-video{
      width:100%;height:auto;max-height:100%;top:50%;
      transform:translateY(-50%);object-fit:contain;z-index:2;
    }
    #intro-video.soft-edges{
      -webkit-mask-image:linear-gradient(to bottom,transparent,#000 4%,#000 96%,transparent);
      mask-image:linear-gradient(to bottom,transparent,#000 4%,#000 96%,transparent);
    }
  }
</style>
</head>
<body>
<div class="fallback"></div>
<canvas id="intro-glow" aria-hidden="true" width="128" height="72"></canvas>
<video id="intro-video" autoplay muted loop playsinline preload="auto" webkit-playsinline>
  <source src="/client/intro.mp4" type="video/mp4">
</video>
<script>
  (function(){
    var v = document.getElementById('intro-video');
    if(!v) return;

    // Reuse the playing video for a small, blurred portrait backdrop.
    var glow = document.getElementById('intro-glow');
    var portrait = window.matchMedia('(orientation:portrait) and (max-width:1024px)');
    var timer = null, ctx = null;
    function stopGlow(){
      if(timer !== null) clearInterval(timer);
      timer = null;
    }
    function paintGlow(){
      if(!portrait.matches || document.hidden || v.error){stopGlow();return;}
      if(v.readyState < 2 || !v.videoWidth || !v.videoHeight) return;
      try {
        if(!ctx) ctx = glow.getContext('2d');
        if(!ctx){stopGlow();return;}
        var h = Math.max(1,Math.min(320,Math.round(128*v.videoHeight/v.videoWidth)));
        if(glow.height !== h) glow.height = h;
        ctx.drawImage(v,0,0,glow.width,glow.height);
        v.classList.toggle('soft-edges',v.videoWidth > v.videoHeight);
      } catch(error){
        stopGlow();
        v.classList.remove('soft-edges');
      }
    }
    function syncGlow(){
      stopGlow();
      if(!portrait.matches || document.hidden || v.error) return;
      if(!v.paused && !v.ended) timer = setInterval(paintGlow,125);
      paintGlow();
    }
    if(portrait.addEventListener) portrait.addEventListener('change',syncGlow);
    else portrait.addListener(syncGlow);
    v.addEventListener('loadeddata',syncGlow);
    v.addEventListener('playing',syncGlow);
    v.addEventListener('pause',stopGlow);
    v.addEventListener('ended',stopGlow);
    document.addEventListener('visibilitychange',syncGlow);
    window.addEventListener('pagehide',stopGlow);
    window.addEventListener('pageshow',syncGlow);
    var playPromise = v.play();

    if (playPromise !== undefined) {
      playPromise.then(function(){
        console.log('Video playing');
      }).catch(function(err){
        console.log('Autoplay blocked:', err);
        document.addEventListener('click', function(){
          v.play();
        }, { once: true });
        document.addEventListener('touchstart', function(){
          v.play();
        }, { once: true });
      });
    }

    v.addEventListener('error', function(){
      console.log('Video failed to load');
      stopGlow();
      glow.style.display = 'none';
      v.style.display = 'none';
    });
  })();
</script>
</body>
</html>''')
@app.get("/health")
async def health():
    async with connections_lock:
        conn_count = len(connections)
    return {"status": "ok", "connections": conn_count, "uptime": uptime()}

@app.get("/api/ping-check")
async def ping_check(host: str, port: int = 443):
    """Measures real TCP connect latency to a config's host from the panel's
    own server/network (not the visitor's browser), so results reflect the
    server's actual reachability instead of being limited by browser CORS."""
    if port < 1 or port > 65535:
        return {"host": host, "port": port, "ms": None, "reachable": False}
    start = time.time()
    try:
        reader, writer = await asyncio.wait_for(asyncio.open_connection(host, port), timeout=5.0)
        ms = round((time.time() - start) * 1000)
        writer.close()
        try:
            await writer.wait_closed()
        except Exception:
            pass
        return {"host": host, "port": port, "ms": ms, "reachable": True}
    except Exception:
        return {"host": host, "port": port, "ms": None, "reachable": False}

PANEL_FAILURE_LIMIT = 5
PANEL_FAILURE_WINDOW = 15 * 60
PANEL_LOGIN_PAUSE = 5 * 60


def panel_login_decision(request: Request, password: str) -> tuple[bool, int]:
    """Return (accepted, retry seconds). Only trust the ASGI client identity.

    The ASGI server must be configured with the actual trusted proxy hops.
    Serialize check and update in SQLite, including across worker processes.
    """
    import math
    peer = request.client.host if request.client else 'unknown'
    bucket = hashlib.sha256(peer.encode('utf-8')).hexdigest()
    conn = get_db()
    try:
        with conn:
            conn.execute('BEGIN IMMEDIATE')
            now = time.time()
            conn.execute('DELETE FROM panel_login_limits WHERE discard_at <= ?', (now,))
            record = conn.execute('SELECT failures, blocked_until FROM panel_login_limits WHERE peer = ?', (bucket,)).fetchone()
            if record and record['blocked_until'] > now:
                return False, math.ceil(record['blocked_until'] - now)
            if verify_panel_password(password):
                conn.execute('DELETE FROM panel_login_limits WHERE peer=?', (bucket,))
                return True, 0
            times = json.loads(record['failures']) if record else []
            times = [t for t in times if t > now - PANEL_FAILURE_WINDOW]
            times.append(now)
            pause = PANEL_LOGIN_PAUSE if len(times) >= PANEL_FAILURE_LIMIT else 0
            until = now + pause if pause else 0.0
            conn.execute('INSERT OR REPLACE INTO panel_login_limits (peer, failures, blocked_until, discard_at) VALUES (?,?,?,?)',
                         (bucket, json.dumps([] if pause else times), until, until or now + PANEL_FAILURE_WINDOW))
            return False, pause
    finally:
        conn.close()


@app.post("/api/login")
async def api_login(request: Request):
    body = await request.json()
    password = str(body.get("password") or "")
    ip = get_request_ip(request)
    accepted, retry = panel_login_decision(request, password)
    if retry:
        raise HTTPException(status_code=429, detail="Login temporarily limited",
                            headers={"Retry-After": str(retry), "Cache-Control": "no-store"})
    if not accepted:
        await send_tg_message(f"⚠️ <b>تلاش ناموفق برای ورود به پنل</b>\nIP: <code>{html.escape(ip)}</code>")
        raise HTTPException(status_code=401, detail="Invalid password")
    token = await create_session()
    resp = JSONResponse({"ok": True})
    resp.set_cookie(key=SESSION_COOKIE, value=token, max_age=SESSION_TTL, httponly=True, samesite="lax", path="/")
    await send_tg_message(f"🟢 <b>ورود ادمین به پنل</b>\nIP: <code>{html.escape(ip)}</code>")
    return resp

@app.post("/api/logout")
async def api_logout(request: Request):
    token = request.cookies.get(SESSION_COOKIE)
    await destroy_session(token)
    resp = JSONResponse({"ok": True})
    resp.delete_cookie(SESSION_COOKIE, path="/")
    await send_tg_message(f"🔴 <b>خروج ادمین از پنل</b>\nIP: <code>{html.escape(get_request_ip(request))}</code>")
    return resp

@app.get("/api/me")
async def api_me(request: Request):
    left = panel_remaining(request.cookies.get(SESSION_COOKIE))
    return JSONResponse({"authenticated": left > 0, "idleMs": int(left * 1000)},
                        headers={"Cache-Control": "no-store"})


@app.post("/api/panel-activity")
async def panel_activity(request: Request):
    # A delayed trailing event must not count the batching delay as activity.
    age = request.headers.get('x-panel-activity-ms', '')
    if not age.isascii() or not age.isdigit() or len(age) > 6 or int(age) >= PANEL_IDLE_SECONDS * 1000:
        raise HTTPException(status_code=400, detail='Invalid activity interval')
    left = panel_remaining(request.cookies.get(SESSION_COOKIE), int(age))
    if not left:
        raise HTTPException(status_code=401, detail='Login required')
    return JSONResponse({"idleMs": int(left * 1000)}, headers={"Cache-Control": "no-store"})

@app.get("/api/version")
async def api_version():
    gh = await check_github_latest()
    latest = gh.get("tag")
    current = PANEL_VERSION.lstrip("vV")
    update_available = bool(latest) and latest.lstrip("vV") != current
    return {
        "version": PANEL_VERSION,
        "latest_github_version": latest,
        "update_available": update_available,
        "github_url": gh.get("url") or f"https://github.com/{GITHUB_REPO}/releases",
    }

@app.post("/api/change-password")
async def api_change_password(request: Request, _=Depends(require_auth)):
    body = await request.json()
    current = str(body.get("current_password") or "")
    new = str(body.get("new_password") or "")
    if not verify_panel_password(current):
        raise HTTPException(status_code=400, detail="Current password is incorrect")
    if len(new) < 4:
        raise HTTPException(status_code=400, detail="Password must be at least 4 characters")
    AUTH["password_hash"] = hash_password(new)
    await save_db()
    current_token = request.cookies.get(SESSION_COOKIE)
    conn = get_db()
    try:
        conn.execute("DELETE FROM sessions")
        if current_token:
            save_new_panel_session(conn, current_token)
        conn.commit()
    finally:
        conn.close()
    return {"ok": True}

@app.get("/api/settings")
async def get_settings(_=Depends(require_auth)):
    return {
        "telegram_token": CONFIG["telegram_token"],
        "telegram_admin_id": CONFIG["telegram_admin_id"],
        "railway_token": CONFIG.get("railway_token", ""),
        "notify_connections": CONFIG.get("notify_connections", "0") in ("1", "true", "True", True),
    }

@app.post("/api/settings")
async def update_settings(request: Request, _=Depends(require_auth)):
    body = await request.json()
    # Only touch fields the caller actually sent, so saving from one settings
    # form (e.g. just the Telegram fields) doesn't wipe out fields that
    # belong to another form (e.g. the Railway token).
    if "telegram_token" in body:
        CONFIG["telegram_token"] = (body.get("telegram_token") or "").strip()
    if "telegram_admin_id" in body:
        CONFIG["telegram_admin_id"] = (body.get("telegram_admin_id") or "").strip()
    if "railway_token" in body:
        CONFIG["railway_token"] = (body.get("railway_token") or "").strip()
    if "notify_connections" in body:
        CONFIG["notify_connections"] = "1" if body.get("notify_connections") else "0"
    await save_db()
    await restart_telegram_bot()
    return {"ok": True}

# ── Railway / Permanent Database ──────────────────────────────────────────

RAILWAY_API_URL = "https://backboard.railway.com/graphql/v2"

async def _railway_graphql(token: str, query: str, variables: dict = None) -> dict:
    headers = {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json",
    }
    body = {"query": query}
    if variables:
        body["variables"] = variables
    async with httpx.AsyncClient(timeout=15.0) as client:
        r = await client.post(RAILWAY_API_URL, json=body, headers=headers)
        if r.status_code != 200:
            raise HTTPException(status_code=502, detail=f"Railway API error: {r.status_code}")
        data = r.json()
        if "errors" in data:
            raise HTTPException(status_code=502, detail=data["errors"][0].get("message", "Railway API error"))
        return data.get("data", {})

@app.post("/api/railway/projects")
async def railway_list_projects(request: Request, _=Depends(require_auth)):
    body = await request.json()
    token = body.get("token", "").strip()
    if not token:
        raise HTTPException(status_code=400, detail="Railway token is required")

    projects = []
    seen_ids = set()

    # Personal-account-scoped projects (not inside any workspace)
    personal_data = await _railway_graphql(token, """
        query {
            projects {
                edges { node { id name } }
            }
        }
    """)
    for edge in personal_data.get("projects", {}).get("edges", []):
        node = edge.get("node", {})
        if node.get("id") and node["id"] not in seen_ids:
            seen_ids.add(node["id"])
            projects.append({"id": node["id"], "name": node.get("name", "Unnamed")})

    # Most Railway accounts now keep their projects inside a workspace, so we
    # also need to enumerate workspaces and fetch each one's projects.
    try:
        ws_data = await _railway_graphql(token, """
            query {
                me { workspaces { id name } }
            }
        """)
        workspaces = (ws_data.get("me") or {}).get("workspaces") or []
    except HTTPException:
        # A workspace- or project-scoped token can't call `me`; that's fine,
        # we just skip workspace enumeration and keep whatever we already have.
        workspaces = []

    for ws in workspaces:
        ws_id = ws.get("id")
        if not ws_id:
            continue
        try:
            ws_projects = await _railway_graphql(token, """
                query ($workspaceId: String!) {
                    projects(workspaceId: $workspaceId) {
                        edges { node { id name } }
                    }
                }
            """, {"workspaceId": ws_id})
        except HTTPException:
            continue
        for edge in ws_projects.get("projects", {}).get("edges", []):
            node = edge.get("node", {})
            if node.get("id") and node["id"] not in seen_ids:
                seen_ids.add(node["id"])
                projects.append({"id": node["id"], "name": node.get("name", "Unnamed")})

    return {"projects": projects}

async def _railway_resolve_service(token: str, project_id: str) -> dict:
    """Figures out which service in the project the volume should attach to.

    Railway limits each service to a single volume, and there's no reliable
    way to guess which of a project's services is "the panel" without extra
    input from the user - except that when this app is itself deployed on
    Railway, Railway automatically injects RAILWAY_SERVICE_ID into its own
    environment. We use that for a fully automatic match, and fall back to
    "only one service in the project" when it's not available or doesn't
    belong to this project.
    """
    data = await _railway_graphql(token, """
        query ($id: String!) {
            project(id: $id) {
                services { edges { node { id name } } }
            }
        }
    """, {"id": project_id})
    services = [e["node"] for e in ((data.get("project") or {}).get("services") or {}).get("edges", [])]
    if not services:
        raise HTTPException(status_code=400, detail="No services found in this project.")
    own_service_id = os.environ.get("RAILWAY_SERVICE_ID", "").strip()
    if own_service_id:
        match = next((s for s in services if s["id"] == own_service_id), None)
        if match:
            return match
    if len(services) == 1:
        return services[0]
    raise HTTPException(
        status_code=400,
        detail="Multiple services found in this project and the panel's own service couldn't be identified automatically. Make sure you're running this panel as a Railway service inside the selected project.",
    )

@app.post("/api/railway/volume-status")
async def railway_volume_status(request: Request, _=Depends(require_auth)):
    body = await request.json()
    token = body.get("token", "").strip()
    project_id = body.get("project_id", "").strip()
    if not token or not project_id:
        raise HTTPException(status_code=400, detail="Token and project_id are required")
    service = await _railway_resolve_service(token, project_id)
    data = await _railway_graphql(token, """
        query ($id: String!) {
            project(id: $id) {
                volumes {
                    edges {
                        node {
                            id
                            name
                            volumeInstances {
                                edges { node { id mountPath state serviceId environmentId } }
                            }
                        }
                    }
                }
            }
        }
    """, {"id": project_id})
    volumes = []
    for edge in ((data.get("project") or {}).get("volumes") or {}).get("edges", []):
        node = edge["node"]
        for vi_edge in (node.get("volumeInstances") or {}).get("edges", []):
            vi = vi_edge["node"]
            if vi.get("serviceId") == service["id"]:
                volumes.append({
                    "id": node["id"],
                    "name": node.get("name", ""),
                    "path": vi.get("mountPath", ""),
                    "state": vi.get("state", ""),
                })
    has_data_volume = any(v["path"] in ("data", "/data") for v in volumes) or bool(volumes)
    return {"volumes": volumes, "has_data_volume": has_data_volume, "service_name": service.get("name", "")}

@app.post("/api/railway/create-volume")
async def railway_create_volume(request: Request, _=Depends(require_auth)):
    body = await request.json()
    token = body.get("token", "").strip()
    project_id = body.get("project_id", "").strip()
    if not token or not project_id:
        raise HTTPException(status_code=400, detail="Token and project_id are required")
    service = await _railway_resolve_service(token, project_id)
    volume_input = {"projectId": project_id, "serviceId": service["id"], "mountPath": "/data"}
    env_id = os.environ.get("RAILWAY_ENVIRONMENT_ID", "").strip()
    if env_id:
        volume_input["environmentId"] = env_id
    data = await _railway_graphql(token, """
        mutation ($input: VolumeCreateInput!) {
            volumeCreate(input: $input) { id name }
        }
    """, {"input": volume_input})
    vol = data.get("volumeCreate") or {}
    if not vol.get("id"):
        raise HTTPException(status_code=502, detail="Failed to create volume")
    return {
        "id": vol["id"],
        "name": vol.get("name", ""),
        "path": "/data",
        "state": "creating",
    }

# Karasu dashboard: only per-minute totals; no user, peer or connection IDs.
# The application runs a single event loop and one Uvicorn worker.
_dashboard_minutes = {}
_dashboard_dirty = set()
_dashboard_stop = None
_dashboard_task = None


def record_dashboard_bytes(size: int, *, download: bool):
    minute = int(time.time() // 60)
    i = 0 if download else 1
    if minute not in _dashboard_minutes:
        _dashboard_minutes[minute] = [0, 0]
    _dashboard_minutes[minute][i] += size
    _dashboard_dirty.add(minute)


def _dashboard_restore():
    conn = get_db()
    try:
        with conn:
            conn.execute('CREATE TABLE IF NOT EXISTS dashboard_minutes (minute INTEGER PRIMARY KEY, down INTEGER NOT NULL, up INTEGER NOT NULL)')
            cutoff = int(time.time() // 60) - 10079
            conn.execute('DELETE FROM dashboard_minutes WHERE minute < ?', (cutoff,))
            for m, d, u in conn.execute('SELECT minute,down,up FROM dashboard_minutes'):
                _dashboard_minutes[m] = [d, u]
    finally:
        conn.close()


def _dashboard_write(rows, cutoff):
    conn = get_db()
    try:
        with conn:
            conn.executemany('INSERT OR REPLACE INTO dashboard_minutes(minute,down,up) VALUES(?,?,?)', rows)
            if cutoff is not None:
                conn.execute('DELETE FROM dashboard_minutes WHERE minute < ?', (cutoff,))
    finally:
        conn.close()


async def _dashboard_flush():
    now = int(time.time())
    cutoff = now // 60 - 10079
    expired = [m for m in _dashboard_minutes if m < cutoff]
    for m in expired:
        del _dashboard_minutes[m]
        _dashboard_dirty.discard(m)
    if not (_dashboard_dirty or expired):
        return
    # Snapshot before yielding. New traffic in this minute marks it dirty again.
    rows = [(m, *_dashboard_minutes[m]) for m in _dashboard_dirty]
    _dashboard_dirty.clear()
    try:
        await asyncio.to_thread(_dashboard_write, rows, cutoff if expired else None)
    except sqlite3.Error as exc:
        _dashboard_dirty.update(row[0] for row in rows)
        logger.warning('Dashboard history not saved: %s', exc)


async def _dashboard_writer():
    while not _dashboard_stop.is_set():
        try:
            await asyncio.wait_for(_dashboard_stop.wait(), timeout=15)
        except asyncio.TimeoutError:
            await _dashboard_flush()


def _dashboard_window(hours):
    # UTC minute keys; today's total starts at 00:00 Tehran (UTC+03:30).
    minute = int(time.time() // 60)
    step = {1: 1, 6: 5, 24: 15, 168: 120}.get(hours, 15)
    if hours not in (1, 6, 24, 168):
        hours = 24
    start = minute + 1 - hours * 60
    midnight = (minute + 210) // 1440 * 1440 - 210
    points = [[0, 0] for _ in range(hours * 60 // step)]
    today = 0
    for m, (down, up) in _dashboard_minutes.items():
        if midnight <= m <= minute:
            today += down + up
        if start <= m <= minute:
            point = points[(m - start) // step]
            point[0] += down
            point[1] += up
    return dict(hours=hours, start=start, step=step, points=points, today=today)


@app.get("/stats")
async def get_stats(_=Depends(require_auth), window_hours: int = 24):
    async with connections_lock:
        conn_count = len(connections)
    snapshot = await online_snapshot()
    unique_uids = len(snapshot) if snapshot is not None else None
    return {
        "active_connections": conn_count,
        "online_users": unique_uids,
        "total_traffic_mb": round(stats["total_bytes"] / (1024 * 1024), 2),
        "total_requests": stats["total_requests"],
        "total_errors": stats["total_errors"],
        "uptime": uptime(),
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "recent_errors": list(error_logs)[-10:],
        "links_count": len(LINKS),
        "domain": get_domain(),
        **{key: value for key, value in _kr_current().items() if key in ("cpu_percent", "memory_percent")},
        "hourly_traffic": dict(hourly_traffic),
        "dashboard": _dashboard_window(window_hours),
    }

@app.post("/api/links")
async def create_link(request: Request, _=Depends(require_auth)):
    body = await request.json()
    label = (body.get("label") or "New Link").strip()[:60]
    if not re.match(r'^[a-zA-Z0-9\-_. \u0600-\u06FF\u200c\u200d\U0001F1E6-\U0001F1FF\s]+$', label, re.UNICODE,):
        raise HTTPException(status_code=400, detail="Inbound name must contain only English letters, numbers, and characters: - _ . space")
    if not label:
        raise HTTPException(status_code=400, detail="Inbound name is required")
    async with LINKS_LOCK:
        if any(v["label"] == label for v in LINKS.values()):
            raise HTTPException(status_code=400, detail="An inbound with this name already exists")
    limit_value = float(body.get("limit_value") or 0)
    limit_unit = body.get("limit_unit") or "GB"
    limit_bytes = 0 if limit_value <= 0 else parse_size_to_bytes(limit_value, limit_unit)
    max_conn = ip_slots.limit_value(body.get("max_connections"))
    days_valid = body.get("days_valid")
    expires_at: str | None = None
    if days_valid is not None:
        try:
            days_valid = int(days_valid)
            if days_valid > 0:
                expires_at = (datetime.now(timezone.utc) + timedelta(days=days_valid)).isoformat()
        except (ValueError, TypeError):
            pass

    variants = variants_from_body(body)
    # پورت همیشه 443 است؛ هر مقدار دیگه‌ای که فرانت بفرسته نادیده گرفته می‌شه
    port = DEFAULT_PORT

    uid = str(uuid.uuid4())
    external_config = (body.get("external_config") or "").strip()

    async with LINKS_LOCK:
        LINKS[uid] = {
            "label": label,
            "limit_bytes": limit_bytes,
            "used_bytes": 0,
            "max_connections": max_conn,
            "created_at": datetime.now(timezone.utc).isoformat(),
            "active": True,
            "expires_at": expires_at,
            "variants": variants,
            "port": port,
            "external_config": external_config,
        }
    await save_db()
    
    # ⭐ پوش کردن کاربر جدید به همه نودها
    # اسم خالص رو بدون پرچم بفرست
    clean_label = re.sub(r'^[\U0001F1E6-\U0001F1FF]{2}\s+', '', label).strip()
    
    user_data_for_nodes = {
        "uuid": uid,
        "label": clean_label,
        "valid_from": LINKS[uid]["created_at"],
        "limit_bytes": limit_bytes,
        "used_bytes": 0,
        "expires_at": expires_at,
        "max_connections": max_conn,
        "variants": variants,
        "port": port,
    }
    asyncio.create_task(_ki_write(uid, push_user_to_all_nodes, user_data_for_nodes))
    
    return {
        "uuid": uid, "label": label, "limit_bytes": limit_bytes, "used_bytes": 0,
        "max_connections": max_conn, "active": True, "created_at": LINKS[uid]["created_at"],
        "expires_at": expires_at,
        "variants": variants, "port": port,
        "vless_links": links_for_all_variants(LINKS[uid], uid),
    }

@app.get("/api/links")
async def list_links(_=Depends(require_auth)):
    result = []
    ip_counts = await online_snapshot()
    local_counts = defaultdict(int)
    async with connections_lock:
        for connected in connections.values():
            local_counts[connected.get('uuid')] += 1
    async with LINKS_LOCK:
        items = list(LINKS.items())
    for uid, data in items:
        result.append({
            "uuid": uid,
            "label": data["label"],
            "limit_bytes": data["limit_bytes"],
            "used_bytes": await get_total_usage(uid),
            "max_connections": data.get("max_connections", 0),
            "active": data["active"],
            "created_at": data["created_at"],
            "expires_at": data.get("expires_at"),
            "variants": sanitize_variants(data.get("variants")),
            "port": data.get("port", DEFAULT_PORT),
            "current_connections": local_counts[uid],
            "active_ips": ip_counts.get(uid, 0) if ip_counts is not None else None,
            "external_config": data.get("external_config", ""),
            "vless_links": links_for_all_variants(data, uid),
        })
    result.sort(key=lambda x: x["created_at"], reverse=True)
    return {"links": result}

@app.patch("/api/links/{uid}")
async def toggle_link(uid: str, request: Request, _=Depends(require_auth)):
    body = await request.json()
    if 'max_connections' in body:
        body['max_connections'] = ip_slots.limit_value(body['max_connections'])
    async with LINKS_LOCK:
        if uid not in LINKS:
            raise HTTPException(status_code=404, detail="link not found")
        if "label" in body:
            raw_label = body["label"]
            new_label = raw_label.strip() if isinstance(raw_label, str) else ""
            if not (1 <= len(new_label) <= 60) or not all(
                c.isalnum() or c in "-_. \u200c\u200d" or "\U0001F1E6" <= c <= "\U0001F1FF"
                or "\u064b" <= c <= "\u065f" for c in new_label
            ) or not any(c.isalnum() or c in "-_." or "\U0001F1E6" <= c <= "\U0001F1FF" for c in new_label):
                raise HTTPException(status_code=400, detail="invalid_label")
            if any(other != uid and row["label"] == new_label for other, row in LINKS.items()):
                raise HTTPException(status_code=409, detail="duplicate_label")
        if "active" in body:
            LINKS[uid]["active"] = bool(body["active"])
        if "limit_value" in body:
            limit_value = float(body.get("limit_value") or 0)
            limit_unit = body.get("limit_unit") or "GB"
            LINKS[uid]["limit_bytes"] = 0 if limit_value <= 0 else parse_size_to_bytes(limit_value, limit_unit)
            notified_uids.discard(f"quota_{uid}")
        if "external_config" in body:
            LINKS[uid]["external_config"] = str(body.get("external_config") or "").strip()
        if "label" in body:
            LINKS[uid]["label"] = new_label
        if "max_connections" in body:
            mc = int(body["max_connections"] or 0)
            LINKS[uid]["max_connections"] = mc if mc >= 0 else 0
        variant_keys = ("vless_enabled", "vless_transport", "vless_fingerprint", "vless_alpn",
                        "trojan_enabled", "trojan_transport", "trojan_fingerprint", "trojan_alpn")
        if any(k in body for k in variant_keys):
            LINKS[uid]["variants"] = variants_from_body(body, base=sanitize_variants(LINKS[uid].get("variants")))
        # پورت همیشه 443 است — دیگه از ورودی کاربر خونده نمی‌شه
        if set(body) != {"label"}:
            LINKS[uid]["port"] = DEFAULT_PORT
        if "days_valid" in body:
            try:
                dv = int(body["days_valid"])
                if dv > 0:
                    now=datetime.now(timezone.utc)
                    current=parse_expires_at(LINKS[uid].get("expires_at"))
                    if not current or current<=now:
                        LINKS[uid]["valid_from"]=now.isoformat()
                    LINKS[uid]["expires_at"] = (max(current or now,now)+timedelta(days=dv)).isoformat()
                else:
                    LINKS[uid]["expires_at"] = None
                notified_uids.discard(f"expiry_{uid}")
            except (ValueError, TypeError):
                pass
    await save_db()
    
    waiting=await _reset_all(uid) if body.get('reset_usage') else []
    if set(body)=={'reset_usage'}:
        return {"ok":True,"pending_slots":waiting}
    # ⭐ sync کردن تغییرات کاربر با نودها
    async with LINKS_LOCK:
        if uid in LINKS:
            user_data = _ki_payload(uid, LINKS[uid])
            asyncio.create_task(_ki_write(uid, sync_user_to_all_nodes, user_data))
    
    return {"ok": True,"pending_slots":waiting}

@app.delete("/api/links/{uid}")
async def delete_link(uid: str, _=Depends(require_auth)):
    await _remove_link(uid)
    # ⭐ حذف کاربر از همه نودها
    asyncio.create_task(_ki_write(uid, delete_user_from_all_nodes, uid))
    
    return {"ok": True}

@app.get("/api/addresses")
async def list_addresses(_=Depends(require_auth)):
    async with CUSTOM_ADDRESSES_LOCK:
        return {"addresses": list(CUSTOM_ADDRESSES),"config_domain":CONFIG.get("config_domain","") if _selected_domain() else ""}

@app.put("/api/addresses/personal")
async def set_personal_domain(request: Request,_=Depends(require_auth)):
    from contextlib import closing
    if request.headers.get('x-karasu-action')!='domain' or request.headers.get('sec-fetch-site','same-origin') not in ('same-origin','none'):
        raise HTTPException(403,'درخواست نامعتبر')
    body=await request.json()
    name=body.get('address') if isinstance(body,dict) else None
    if name!='' and not _personal_hostname(name):
        raise HTTPException(400,'فقط نام دامنه را بدون https، پورت و مسیر وارد کن')
    async with DB_LOCK:
        async with CUSTOM_ADDRESSES_LOCK:
            new_name=name
            if name and name not in CUSTOM_ADDRESSES:
                if body.get('add') is not True:
                    raise HTTPException(409,'فهرست تغییر کرده، دوباره تلاش کن')
                normalized=_personal_hostname(name)
                new_name=next((a for a in CUSTOM_ADDRESSES if _personal_hostname(a)==normalized),normalized)
            with closing(get_db()) as db,db:
                if new_name:
                    db.execute('INSERT OR IGNORE INTO custom_addresses(address) VALUES(?)',(new_name,))
                db.execute("INSERT OR REPLACE INTO settings(key,value) VALUES('config_domain',?)",(new_name,))
            if new_name and new_name not in CUSTOM_ADDRESSES:
                CUSTOM_ADDRESSES.append(new_name)
            CONFIG['config_domain']=new_name
    return {'ok':True,'config_domain':new_name}


@app.post("/api/addresses")
async def add_address(request: Request, _=Depends(require_auth)):
    body = await request.json()
    address = (body.get("address") or "").strip()
    if not address:
        raise HTTPException(status_code=400, detail="Address is required")
    if not re.match(r'^[a-zA-Z0-9\-_. ]+$', address):
        raise HTTPException(status_code=400, detail="Address must contain only English letters, numbers, and characters: - _ .")
    async with CUSTOM_ADDRESSES_LOCK:
        if address in CUSTOM_ADDRESSES:
            raise HTTPException(status_code=400, detail="Address already exists")
        CUSTOM_ADDRESSES.append(address)
    await save_db()
    return {"ok": True, "addresses": list(CUSTOM_ADDRESSES)}

@app.delete("/api/addresses")
async def delete_all_addresses(_=Depends(require_auth)):
    async with CUSTOM_ADDRESSES_LOCK:
        CUSTOM_ADDRESSES.clear()
        CONFIG['config_domain']=''
    await save_db()
    return {"ok": True, "addresses": list(CUSTOM_ADDRESSES)}

@app.delete("/api/addresses/{index}")
async def delete_address(index: int, _=Depends(require_auth)):
    async with CUSTOM_ADDRESSES_LOCK:
        if 0 <= index < len(CUSTOM_ADDRESSES):
            removed=CUSTOM_ADDRESSES.pop(index)
            if CONFIG.get('config_domain')==removed:CONFIG['config_domain']=''
        else:
            raise HTTPException(status_code=404, detail="Address not found")
    await save_db()
    return {"ok": True, "addresses": list(CUSTOM_ADDRESSES)}

# فایل‌های آماده‌ی IP که کنار main.py قرار می‌گیرن و با یک کلیک، همه‌شون یکجا
# (بدون رفت‌وبرگشت جدا برای هر آی‌پی) به لیست Clean IP اضافه می‌شن.
IP_IMPORT_FILES = {
    "railway": "railway_ips.txt",
}

def _parse_ip_file(path: str) -> list[str]:
    if not os.path.isfile(path):
        return []
    out = []
    with open(path, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            if re.match(r'^[a-zA-Z0-9\-_.:/ ]+$', line):
                out.append(line)
    return out

@app.post("/api/addresses/import/{source}")
async def import_addresses(source: str, _=Depends(require_auth)):
    """همه‌ی آی‌پی‌های داخل railway_ips.txt رو یکجا (بدون تاخیر
    برای هرکدوم جدا) به لیست Clean IP اضافه می‌کنه."""
    filename = IP_IMPORT_FILES.get(source)
    if not filename:
        raise HTTPException(status_code=404, detail="unknown import source")
    file_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), filename)
    ips = _parse_ip_file(file_path)
    if not ips:
        raise HTTPException(status_code=404, detail=f"{filename} not found or empty next to main.py")
    added = 0
    async with CUSTOM_ADDRESSES_LOCK:
        existing = set(CUSTOM_ADDRESSES)
        for ip in ips:
            if ip not in existing:
                CUSTOM_ADDRESSES.append(ip)
                existing.add(ip)
                added += 1
    await save_db()
    return {"ok": True, "added": added, "total_in_file": len(ips), "addresses": list(CUSTOM_ADDRESSES)}

# ── Notifications API ────────────────────────────────────────────────────

@app.get("/api/notifications")
async def api_get_notifications(_=Depends(require_auth)):
    return {"notifications": await get_notifications()}

@app.get("/api/notifications/count")
async def api_notification_count(_=Depends(require_auth)):
    return {"count": await get_unread_notification_count()}

@app.post("/api/notifications/{nid}/seen")
async def api_mark_seen(nid: int, _=Depends(require_auth)):
    conn = get_db()
    try:
        conn.execute("UPDATE notifications SET seen = 1 WHERE id = ?", (nid,))
        conn.commit()
    finally:
        conn.close()
    return {"ok": True}

@app.post("/api/notifications/seen-all")
async def api_mark_all_seen(_=Depends(require_auth)):
    conn = get_db()
    try:
        conn.execute("UPDATE notifications SET seen = 1 WHERE seen = 0")
        conn.commit()
    finally:
        conn.close()
    return {"ok": True}

@app.delete("/api/notifications")
async def api_clear_notifications(_=Depends(require_auth)):
    conn = get_db()
    try:
        conn.execute("DELETE FROM notifications")
        conn.commit()
    finally:
        conn.close()
    return {"ok": True}

@app.get("/api/security/events")
async def security_events(_=Depends(require_auth)):
    """Snapshot of the existing bounded application log for the admin page."""
    events = list(log_queue)
    for key in ("telegram_token", "railway_token", "my_api_token", "master_token"):
        value = CONFIG.get(key)
        if value:
            events = [line.replace(str(value), "[hidden]") for line in events]
    return JSONResponse({
        "events": events,
        "bot_running": bool(bot_polling_task is not None and not bot_polling_task.done()),
    }, headers={"Cache-Control": "no-store"})


@app.websocket("/ws/live-logs")
async def ws_live_logs(websocket: WebSocket, token: str | None = None):
    await websocket.accept()
    if not token or not await is_valid_session(token):
        await websocket.close(code=1008, reason="Unauthorized")
        return
    for item in list(log_queue):
        await websocket.send_text(item)
    last_idx = len(log_queue)
    try:
        while True:
            await asyncio.sleep(0.5)
            curr = list(log_queue)
            if len(curr) > last_idx and not await is_valid_session(token):
                await websocket.close(code=1008, reason="Login required")
                return
            if len(curr) > last_idx:
                for idx in range(last_idx, len(curr)):
                    await websocket.send_text(curr[idx])
                last_idx = len(curr)
            elif len(curr) < last_idx:
                last_idx = len(curr)
    except WebSocketDisconnect:
        pass
    except Exception:
        pass

def _fmt_bytes(b: int) -> str:
    if b >= 1_073_741_824: return f"{b / 1_073_741_824:.1f}GB"
    if b >= 1_048_576: return f"{b / 1_048_576:.1f}MB"
    return f"{b / 1024:.1f}KB"

def _valid_days(link):
    start=parse_expires_at(link.get("valid_from") or link.get("created_at"))
    end=parse_expires_at(link.get("expires_at"))
    if start and end and end>start:
        return (end-start).total_seconds()/86400
    return 30

def _expiry_pct(secs_left, total_days=30):
    """درصد زمان باقی‌مانده برای پر کردن نوار زمان."""
    if secs_left is None:
        return 100.0
    if secs_left <= 0:
        return 0.0
    total_secs = total_days * 86400
    return min((secs_left / total_secs) * 100, 100.0)


from contextlib import closing as shared_close
from urllib.parse import urlsplit as shared_split, unquote as shared_unquote, parse_qsl as shared_query

def shared_state(db):
    r=db.execute('SELECT value FROM karasu_shared WHERE id=1').fetchone()
    return json.loads(r[0]) if r else {'lines':[], 'revision':'0'}

@app.get('/api/shared-external')
async def read_shared(_=Depends(require_auth)):
    with shared_close(get_db()) as db:
        return JSONResponse(shared_state(db),headers={'Cache-Control':'no-store'})

@app.put('/api/shared-external')
async def write_shared(request: Request,_=Depends(require_auth)):
    if request.headers.get('x-karasu-action')!='shared' or request.headers.get('sec-fetch-site','same-origin') not in ('same-origin','none'):
        raise HTTPException(403,'درخواست نامعتبر')
    b=await request.json()
    if not isinstance(b,dict) or not isinstance(b.get('text'),str) or len(b['text'])>500000:
        raise HTTPException(400,'متن معتبر وارد کن (حداکثر ۵۰۰ هزار نویسه)')
    lines={}
    for i,line in enumerate(b['text'].splitlines(),1):
        line=line.strip()
        if not line:continue
        try:
            p=shared_split(line)
            if not (line.startswith(('vless://','trojan://')) and p.username and p.hostname and p.port and len(line)<=8192 and not any(x.isspace() or x in '<>"' for x in line.partition('#')[0])):
                raise ValueError()
        except ValueError:
            raise HTTPException(400,f'خط {i} معتبر نیست. لینک تکی VLESS یا Trojan وارد کن.') from None
        lines.setdefault(line.partition('#')[0],line)
    if len(lines)>250: raise HTTPException(400,'حداکثر ۲۵۰ کانفیگ مشترک')
    state={'lines':list(lines.values()),'revision':secrets.token_hex(12)}
    with shared_close(get_db()) as db,db:
        db.execute('BEGIN IMMEDIATE')
        if shared_state(db)['revision']!=b.get('revision'):raise HTTPException(409,'فهرست تغییر کرده، دوباره بازش کن.')
        db.execute('INSERT OR REPLACE INTO karasu_shared(id,value) VALUES(1,?)',(json.dumps(state),))
    return {'count':len(lines)}

def shared_configs():
    try:
        with shared_close(get_db()) as db:
            lines=shared_state(db)['lines']
        out=[]
        for i,line in enumerate(lines,1):
            base,_,remark=line.partition('#')
            label=shared_unquote(remark).strip()
            if label.lower().startswith('cloudflare '):label=label[11:].strip()
            label=' '.join(label.split())[:100]
            out.append(base+'#'+quote(f'Cloudflare {i:02d}'+(' · '+label if label else ''),safe=''))
        return out
    except (ValueError,TypeError,KeyError,sqlite3.Error):
        logger.warning('Shared list unavailable, keeping original subscription')
        return []

def shared_merge(original,shared):
    keys={x.partition('#')[0] for x in shared}
    return [x for x in original if x.strip().partition('#')[0] not in keys]+shared

def shared_clash(uri):
    p=shared_split(uri)
    q=dict(shared_query(p.query))
    network=q.get('type','tcp')
    if network not in ('ws','tcp','grpc') or q.get('security')=='reality':return None
    name=shared_unquote(p.fragment).replace('"','').replace(chr(92),'').replace("'",'')
    item={'server':p.hostname,'port':p.port,'type':p.scheme,'network':network}
    if p.scheme=='vless':
        item.update(uuid=shared_unquote(p.username),tls=q.get('security')=='tls')
    else:
        item['password']=shared_unquote(p.username)
    if q.get('security')=='tls' or p.scheme=='trojan':
        item['servername' if p.scheme=='vless' else 'sni']=q.get('sni') or q.get('host') or p.hostname
        if q.get('fp'):item['client-fingerprint']=q['fp']
        if q.get('alpn'):item['alpn']=q['alpn'].split(',')
    if network=='ws':
        item['ws-opts']={'path':q.get('path') or '/', 'headers':{'Host':q.get('host') or p.hostname}}
    if network=='grpc':item['grpc-opts']={'grpc-service-name':q.get('serviceName','')}
    return '  - name: '+json.dumps(name,ensure_ascii=False)+'\n'+''.join('    '+k+': '+json.dumps(v,ensure_ascii=False)+'\n' for k,v in item.items())


_SHARED_QR='const qrPNG=(text)=>{const mods={};\nmods[\'./QR8bitByte\']=function(module,require){\nvar QRMode = require(\'./QRMode\');\n\nfunction QR8bitByte(data) {\n\tthis.mode = QRMode.MODE_8BIT_BYTE;\n\tthis.data = data;\n}\n\nQR8bitByte.prototype = {\n\n\tgetLength : function() {\n\t\treturn this.data.length;\n\t},\n\t\n\twrite : function(buffer) {\n\t\tfor (var i = 0; i < this.data.length; i++) {\n\t\t\t// not JIS ...\n\t\t\tbuffer.put(this.data.charCodeAt(i), 8);\n\t\t}\n\t}\n};\n\nmodule.exports = QR8bitByte;\n\n};\nmods[\'./QRBitBuffer\']=function(module,require){\nfunction QRBitBuffer() {\n\tthis.buffer = [];\n\tthis.length = 0;\n}\n\nQRBitBuffer.prototype = {\n\n\tget : function(index) {\n\t\tvar bufIndex = Math.floor(index / 8);\n\t\treturn ( (this.buffer[bufIndex] >>> (7 - index % 8) ) & 1) == 1;\n\t},\n\t\n\tput : function(num, length) {\n\t\tfor (var i = 0; i < length; i++) {\n\t\t\tthis.putBit( ( (num >>> (length - i - 1) ) & 1) == 1);\n\t\t}\n\t},\n\t\n\tgetLengthInBits : function() {\n\t\treturn this.length;\n\t},\n\t\n\tputBit : function(bit) {\n\t\n\t\tvar bufIndex = Math.floor(this.length / 8);\n\t\tif (this.buffer.length <= bufIndex) {\n\t\t\tthis.buffer.push(0);\n\t\t}\n\t\n\t\tif (bit) {\n\t\t\tthis.buffer[bufIndex] |= (0x80 >>> (this.length % 8) );\n\t\t}\n\t\n\t\tthis.length++;\n\t}\n};\n\nmodule.exports = QRBitBuffer;\n\n};\nmods[\'./QRErrorCorrectLevel\']=function(module,require){\nmodule.exports = {\n\tL : 1,\n\tM : 0,\n\tQ : 3,\n\tH : 2\n};\n\n\n};\nmods[\'./QRMaskPattern\']=function(module,require){\nmodule.exports = {\n\tPATTERN000 : 0,\n\tPATTERN001 : 1,\n\tPATTERN010 : 2,\n\tPATTERN011 : 3,\n\tPATTERN100 : 4,\n\tPATTERN101 : 5,\n\tPATTERN110 : 6,\n\tPATTERN111 : 7\n};\n\n};\nmods[\'./QRMath\']=function(module,require){\nvar QRMath = {\n\n\tglog : function(n) {\n\t\n\t\tif (n < 1) {\n\t\t\tthrow new Error("glog(" + n + ")");\n\t\t}\n\t\t\n\t\treturn QRMath.LOG_TABLE[n];\n\t},\n\t\n\tgexp : function(n) {\n\t\n\t\twhile (n < 0) {\n\t\t\tn += 255;\n\t\t}\n\t\n\t\twhile (n >= 256) {\n\t\t\tn -= 255;\n\t\t}\n\t\n\t\treturn QRMath.EXP_TABLE[n];\n\t},\n\t\n\tEXP_TABLE : new Array(256),\n\t\n\tLOG_TABLE : new Array(256)\n\n};\n\t\nfor (var i = 0; i < 8; i++) {\n\tQRMath.EXP_TABLE[i] = 1 << i;\n}\nfor (var i = 8; i < 256; i++) {\n\tQRMath.EXP_TABLE[i] = QRMath.EXP_TABLE[i - 4]\n\t\t^ QRMath.EXP_TABLE[i - 5]\n\t\t^ QRMath.EXP_TABLE[i - 6]\n\t\t^ QRMath.EXP_TABLE[i - 8];\n}\nfor (var i = 0; i < 255; i++) {\n\tQRMath.LOG_TABLE[QRMath.EXP_TABLE[i] ] = i;\n}\n\nmodule.exports = QRMath;\n\n};\nmods[\'./QRMode\']=function(module,require){\nmodule.exports = {\n    MODE_NUMBER :       1 << 0,\n    MODE_ALPHA_NUM :    1 << 1,\n    MODE_8BIT_BYTE :    1 << 2,\n    MODE_KANJI :        1 << 3\n};\n\n};\nmods[\'./QRPolynomial\']=function(module,require){\nvar QRMath = require(\'./QRMath\');\n\nfunction QRPolynomial(num, shift) {\n\tif (num.length === undefined) {\n\t\tthrow new Error(num.length + "/" + shift);\n\t}\n\n\tvar offset = 0;\n\n\twhile (offset < num.length && num[offset] === 0) {\n\t\toffset++;\n\t}\n\n\tthis.num = new Array(num.length - offset + shift);\n\tfor (var i = 0; i < num.length - offset; i++) {\n\t\tthis.num[i] = num[i + offset];\n\t}\n}\n\nQRPolynomial.prototype = {\n\n\tget : function(index) {\n\t\treturn this.num[index];\n\t},\n\t\n\tgetLength : function() {\n\t\treturn this.num.length;\n\t},\n\t\n\tmultiply : function(e) {\n\t\n\t\tvar num = new Array(this.getLength() + e.getLength() - 1);\n\t\n\t\tfor (var i = 0; i < this.getLength(); i++) {\n\t\t\tfor (var j = 0; j < e.getLength(); j++) {\n\t\t\t\tnum[i + j] ^= QRMath.gexp(QRMath.glog(this.get(i) ) + QRMath.glog(e.get(j) ) );\n\t\t\t}\n\t\t}\n\t\n\t\treturn new QRPolynomial(num, 0);\n\t},\n\t\n\tmod : function(e) {\n\t\n\t\tif (this.getLength() - e.getLength() < 0) {\n\t\t\treturn this;\n\t\t}\n\t\n\t\tvar ratio = QRMath.glog(this.get(0) ) - QRMath.glog(e.get(0) );\n\t\n\t\tvar num = new Array(this.getLength() );\n\t\t\n\t\tfor (var i = 0; i < this.getLength(); i++) {\n\t\t\tnum[i] = this.get(i);\n\t\t}\n\t\t\n\t\tfor (var x = 0; x < e.getLength(); x++) {\n\t\t\tnum[x] ^= QRMath.gexp(QRMath.glog(e.get(x) ) + ratio);\n\t\t}\n\t\n\t\t// recursive call\n\t\treturn new QRPolynomial(num, 0).mod(e);\n\t}\n};\n\nmodule.exports = QRPolynomial;\n\n};\nmods[\'./QRRSBlock\']=function(module,require){\nvar QRErrorCorrectLevel = require(\'./QRErrorCorrectLevel\');\n\nfunction QRRSBlock(totalCount, dataCount) {\n\tthis.totalCount = totalCount;\n\tthis.dataCount  = dataCount;\n}\n\nQRRSBlock.RS_BLOCK_TABLE = [\n\n\t// L\n\t// M\n\t// Q\n\t// H\n\n\t// 1\n\t[1, 26, 19],\n\t[1, 26, 16],\n\t[1, 26, 13],\n\t[1, 26, 9],\n\t\n\t// 2\n\t[1, 44, 34],\n\t[1, 44, 28],\n\t[1, 44, 22],\n\t[1, 44, 16],\n\n\t// 3\n\t[1, 70, 55],\n\t[1, 70, 44],\n\t[2, 35, 17],\n\t[2, 35, 13],\n\n\t// 4\t\t\n\t[1, 100, 80],\n\t[2, 50, 32],\n\t[2, 50, 24],\n\t[4, 25, 9],\n\t\n\t// 5\n\t[1, 134, 108],\n\t[2, 67, 43],\n\t[2, 33, 15, 2, 34, 16],\n\t[2, 33, 11, 2, 34, 12],\n\t\n\t// 6\n\t[2, 86, 68],\n\t[4, 43, 27],\n\t[4, 43, 19],\n\t[4, 43, 15],\n\t\n\t// 7\t\t\n\t[2, 98, 78],\n\t[4, 49, 31],\n\t[2, 32, 14, 4, 33, 15],\n\t[4, 39, 13, 1, 40, 14],\n\t\n\t// 8\n\t[2, 121, 97],\n\t[2, 60, 38, 2, 61, 39],\n\t[4, 40, 18, 2, 41, 19],\n\t[4, 40, 14, 2, 41, 15],\n\t\n\t// 9\n\t[2, 146, 116],\n\t[3, 58, 36, 2, 59, 37],\n\t[4, 36, 16, 4, 37, 17],\n\t[4, 36, 12, 4, 37, 13],\n\t\n\t// 10\t\t\n\t[2, 86, 68, 2, 87, 69],\n\t[4, 69, 43, 1, 70, 44],\n\t[6, 43, 19, 2, 44, 20],\n\t[6, 43, 15, 2, 44, 16],\n\n\t// 11\n\t[4, 101, 81],\n\t[1, 80, 50, 4, 81, 51],\n\t[4, 50, 22, 4, 51, 23],\n\t[3, 36, 12, 8, 37, 13],\n\n\t// 12\n\t[2, 116, 92, 2, 117, 93],\n\t[6, 58, 36, 2, 59, 37],\n\t[4, 46, 20, 6, 47, 21],\n\t[7, 42, 14, 4, 43, 15],\n\n\t// 13\n\t[4, 133, 107],\n\t[8, 59, 37, 1, 60, 38],\n\t[8, 44, 20, 4, 45, 21],\n\t[12, 33, 11, 4, 34, 12],\n\n\t// 14\n\t[3, 145, 115, 1, 146, 116],\n\t[4, 64, 40, 5, 65, 41],\n\t[11, 36, 16, 5, 37, 17],\n\t[11, 36, 12, 5, 37, 13],\n\n\t// 15\n\t[5, 109, 87, 1, 110, 88],\n\t[5, 65, 41, 5, 66, 42],\n\t[5, 54, 24, 7, 55, 25],\n\t[11, 36, 12],\n\n\t// 16\n\t[5, 122, 98, 1, 123, 99],\n\t[7, 73, 45, 3, 74, 46],\n\t[15, 43, 19, 2, 44, 20],\n\t[3, 45, 15, 13, 46, 16],\n\n\t// 17\n\t[1, 135, 107, 5, 136, 108],\n\t[10, 74, 46, 1, 75, 47],\n\t[1, 50, 22, 15, 51, 23],\n\t[2, 42, 14, 17, 43, 15],\n\n\t// 18\n\t[5, 150, 120, 1, 151, 121],\n\t[9, 69, 43, 4, 70, 44],\n\t[17, 50, 22, 1, 51, 23],\n\t[2, 42, 14, 19, 43, 15],\n\n\t// 19\n\t[3, 141, 113, 4, 142, 114],\n\t[3, 70, 44, 11, 71, 45],\n\t[17, 47, 21, 4, 48, 22],\n\t[9, 39, 13, 16, 40, 14],\n\n\t// 20\n\t[3, 135, 107, 5, 136, 108],\n\t[3, 67, 41, 13, 68, 42],\n\t[15, 54, 24, 5, 55, 25],\n\t[15, 43, 15, 10, 44, 16],\n\n\t// 21\n\t[4, 144, 116, 4, 145, 117],\n\t[17, 68, 42],\n\t[17, 50, 22, 6, 51, 23],\n\t[19, 46, 16, 6, 47, 17],\n\n\t// 22\n\t[2, 139, 111, 7, 140, 112],\n\t[17, 74, 46],\n\t[7, 54, 24, 16, 55, 25],\n\t[34, 37, 13],\n\n\t// 23\n\t[4, 151, 121, 5, 152, 122],\n\t[4, 75, 47, 14, 76, 48],\n\t[11, 54, 24, 14, 55, 25],\n\t[16, 45, 15, 14, 46, 16],\n\n\t// 24\n\t[6, 147, 117, 4, 148, 118],\n\t[6, 73, 45, 14, 74, 46],\n\t[11, 54, 24, 16, 55, 25],\n\t[30, 46, 16, 2, 47, 17],\n\n\t// 25\n\t[8, 132, 106, 4, 133, 107],\n\t[8, 75, 47, 13, 76, 48],\n\t[7, 54, 24, 22, 55, 25],\n\t[22, 45, 15, 13, 46, 16],\n\n\t// 26\n\t[10, 142, 114, 2, 143, 115],\n\t[19, 74, 46, 4, 75, 47],\n\t[28, 50, 22, 6, 51, 23],\n\t[33, 46, 16, 4, 47, 17],\n\n\t// 27\n\t[8, 152, 122, 4, 153, 123],\n\t[22, 73, 45, 3, 74, 46],\n\t[8, 53, 23, 26, 54, 24],\n\t[12, 45, 15, 28, 46, 16],\n\n\t// 28\n\t[3, 147, 117, 10, 148, 118],\n\t[3, 73, 45, 23, 74, 46],\n\t[4, 54, 24, 31, 55, 25],\n\t[11, 45, 15, 31, 46, 16],\n\n\t// 29\n\t[7, 146, 116, 7, 147, 117],\n\t[21, 73, 45, 7, 74, 46],\n\t[1, 53, 23, 37, 54, 24],\n\t[19, 45, 15, 26, 46, 16],\n\n\t// 30\n\t[5, 145, 115, 10, 146, 116],\n\t[19, 75, 47, 10, 76, 48],\n\t[15, 54, 24, 25, 55, 25],\n\t[23, 45, 15, 25, 46, 16],\n\n\t// 31\n\t[13, 145, 115, 3, 146, 116],\n\t[2, 74, 46, 29, 75, 47],\n\t[42, 54, 24, 1, 55, 25],\n\t[23, 45, 15, 28, 46, 16],\n\n\t// 32\n\t[17, 145, 115],\n\t[10, 74, 46, 23, 75, 47],\n\t[10, 54, 24, 35, 55, 25],\n\t[19, 45, 15, 35, 46, 16],\n\n\t// 33\n\t[17, 145, 115, 1, 146, 116],\n\t[14, 74, 46, 21, 75, 47],\n\t[29, 54, 24, 19, 55, 25],\n\t[11, 45, 15, 46, 46, 16],\n\n\t// 34\n\t[13, 145, 115, 6, 146, 116],\n\t[14, 74, 46, 23, 75, 47],\n\t[44, 54, 24, 7, 55, 25],\n\t[59, 46, 16, 1, 47, 17],\n\n\t// 35\n\t[12, 151, 121, 7, 152, 122],\n\t[12, 75, 47, 26, 76, 48],\n\t[39, 54, 24, 14, 55, 25],\n\t[22, 45, 15, 41, 46, 16],\n\n\t// 36\n\t[6, 151, 121, 14, 152, 122],\n\t[6, 75, 47, 34, 76, 48],\n\t[46, 54, 24, 10, 55, 25],\n\t[2, 45, 15, 64, 46, 16],\n\n\t// 37\n\t[17, 152, 122, 4, 153, 123],\n\t[29, 74, 46, 14, 75, 47],\n\t[49, 54, 24, 10, 55, 25],\n\t[24, 45, 15, 46, 46, 16],\n\n\t// 38\n\t[4, 152, 122, 18, 153, 123],\n\t[13, 74, 46, 32, 75, 47],\n\t[48, 54, 24, 14, 55, 25],\n\t[42, 45, 15, 32, 46, 16],\n\n\t// 39\n\t[20, 147, 117, 4, 148, 118],\n\t[40, 75, 47, 7, 76, 48],\n\t[43, 54, 24, 22, 55, 25],\n\t[10, 45, 15, 67, 46, 16],\n\n\t// 40\n\t[19, 148, 118, 6, 149, 119],\n\t[18, 75, 47, 31, 76, 48],\n\t[34, 54, 24, 34, 55, 25],\n\t[20, 45, 15, 61, 46, 16]\n];\n\nQRRSBlock.getRSBlocks = function(typeNumber, errorCorrectLevel) {\n\t\n\tvar rsBlock = QRRSBlock.getRsBlockTable(typeNumber, errorCorrectLevel);\n\t\n\tif (rsBlock === undefined) {\n\t\tthrow new Error("bad rs block @ typeNumber:" + typeNumber + "/errorCorrectLevel:" + errorCorrectLevel);\n\t}\n\n\tvar length = rsBlock.length / 3;\n\t\n\tvar list = [];\n\t\n\tfor (var i = 0; i < length; i++) {\n\n\t\tvar count = rsBlock[i * 3 + 0];\n\t\tvar totalCount = rsBlock[i * 3 + 1];\n\t\tvar dataCount  = rsBlock[i * 3 + 2];\n\n\t\tfor (var j = 0; j < count; j++) {\n\t\t\tlist.push(new QRRSBlock(totalCount, dataCount) );\t\n\t\t}\n\t}\n\t\n\treturn list;\n};\n\nQRRSBlock.getRsBlockTable = function(typeNumber, errorCorrectLevel) {\n\n\tswitch(errorCorrectLevel) {\n\tcase QRErrorCorrectLevel.L :\n\t\treturn QRRSBlock.RS_BLOCK_TABLE[(typeNumber - 1) * 4 + 0];\n\tcase QRErrorCorrectLevel.M :\n\t\treturn QRRSBlock.RS_BLOCK_TABLE[(typeNumber - 1) * 4 + 1];\n\tcase QRErrorCorrectLevel.Q :\n\t\treturn QRRSBlock.RS_BLOCK_TABLE[(typeNumber - 1) * 4 + 2];\n\tcase QRErrorCorrectLevel.H :\n\t\treturn QRRSBlock.RS_BLOCK_TABLE[(typeNumber - 1) * 4 + 3];\n\tdefault :\n\t\treturn undefined;\n\t}\n};\n\nmodule.exports = QRRSBlock;\n\n};\nmods[\'./QRUtil\']=function(module,require){\nvar QRMode = require(\'./QRMode\');\nvar QRPolynomial = require(\'./QRPolynomial\');\nvar QRMath = require(\'./QRMath\');\nvar QRMaskPattern = require(\'./QRMaskPattern\');\n\nvar QRUtil = {\n\n    PATTERN_POSITION_TABLE : [\n        [],\n        [6, 18],\n        [6, 22],\n        [6, 26],\n        [6, 30],\n        [6, 34],\n        [6, 22, 38],\n        [6, 24, 42],\n        [6, 26, 46],\n        [6, 28, 50],\n        [6, 30, 54],        \n        [6, 32, 58],\n        [6, 34, 62],\n        [6, 26, 46, 66],\n        [6, 26, 48, 70],\n        [6, 26, 50, 74],\n        [6, 30, 54, 78],\n        [6, 30, 56, 82],\n        [6, 30, 58, 86],\n        [6, 34, 62, 90],\n        [6, 28, 50, 72, 94],\n        [6, 26, 50, 74, 98],\n        [6, 30, 54, 78, 102],\n        [6, 28, 54, 80, 106],\n        [6, 32, 58, 84, 110],\n        [6, 30, 58, 86, 114],\n        [6, 34, 62, 90, 118],\n        [6, 26, 50, 74, 98, 122],\n        [6, 30, 54, 78, 102, 126],\n        [6, 26, 52, 78, 104, 130],\n        [6, 30, 56, 82, 108, 134],\n        [6, 34, 60, 86, 112, 138],\n        [6, 30, 58, 86, 114, 142],\n        [6, 34, 62, 90, 118, 146],\n        [6, 30, 54, 78, 102, 126, 150],\n        [6, 24, 50, 76, 102, 128, 154],\n        [6, 28, 54, 80, 106, 132, 158],\n        [6, 32, 58, 84, 110, 136, 162],\n        [6, 26, 54, 82, 110, 138, 166],\n        [6, 30, 58, 86, 114, 142, 170]\n    ],\n\n    G15 : (1 << 10) | (1 << 8) | (1 << 5) | (1 << 4) | (1 << 2) | (1 << 1) | (1 << 0),\n    G18 : (1 << 12) | (1 << 11) | (1 << 10) | (1 << 9) | (1 << 8) | (1 << 5) | (1 << 2) | (1 << 0),\n    G15_MASK : (1 << 14) | (1 << 12) | (1 << 10)    | (1 << 4) | (1 << 1),\n\n    getBCHTypeInfo : function(data) {\n        var d = data << 10;\n        while (QRUtil.getBCHDigit(d) - QRUtil.getBCHDigit(QRUtil.G15) >= 0) {\n            d ^= (QRUtil.G15 << (QRUtil.getBCHDigit(d) - QRUtil.getBCHDigit(QRUtil.G15) ) );    \n        }\n        return ( (data << 10) | d) ^ QRUtil.G15_MASK;\n    },\n\n    getBCHTypeNumber : function(data) {\n        var d = data << 12;\n        while (QRUtil.getBCHDigit(d) - QRUtil.getBCHDigit(QRUtil.G18) >= 0) {\n            d ^= (QRUtil.G18 << (QRUtil.getBCHDigit(d) - QRUtil.getBCHDigit(QRUtil.G18) ) );    \n        }\n        return (data << 12) | d;\n    },\n\n    getBCHDigit : function(data) {\n\n        var digit = 0;\n\n        while (data !== 0) {\n            digit++;\n            data >>>= 1;\n        }\n\n        return digit;\n    },\n\n    getPatternPosition : function(typeNumber) {\n        return QRUtil.PATTERN_POSITION_TABLE[typeNumber - 1];\n    },\n\n    getMask : function(maskPattern, i, j) {\n        \n        switch (maskPattern) {\n            \n        case QRMaskPattern.PATTERN000 : return (i + j) % 2 === 0;\n        case QRMaskPattern.PATTERN001 : return i % 2 === 0;\n        case QRMaskPattern.PATTERN010 : return j % 3 === 0;\n        case QRMaskPattern.PATTERN011 : return (i + j) % 3 === 0;\n        case QRMaskPattern.PATTERN100 : return (Math.floor(i / 2) + Math.floor(j / 3) ) % 2 === 0;\n        case QRMaskPattern.PATTERN101 : return (i * j) % 2 + (i * j) % 3 === 0;\n        case QRMaskPattern.PATTERN110 : return ( (i * j) % 2 + (i * j) % 3) % 2 === 0;\n        case QRMaskPattern.PATTERN111 : return ( (i * j) % 3 + (i + j) % 2) % 2 === 0;\n\n        default :\n            throw new Error("bad maskPattern:" + maskPattern);\n        }\n    },\n\n    getErrorCorrectPolynomial : function(errorCorrectLength) {\n\n        var a = new QRPolynomial([1], 0);\n\n        for (var i = 0; i < errorCorrectLength; i++) {\n            a = a.multiply(new QRPolynomial([1, QRMath.gexp(i)], 0) );\n        }\n\n        return a;\n    },\n\n    getLengthInBits : function(mode, type) {\n\n        if (1 <= type && type < 10) {\n\n            // 1 - 9\n\n            switch(mode) {\n            case QRMode.MODE_NUMBER     : return 10;\n            case QRMode.MODE_ALPHA_NUM  : return 9;\n            case QRMode.MODE_8BIT_BYTE  : return 8;\n            case QRMode.MODE_KANJI      : return 8;\n            default :\n                throw new Error("mode:" + mode);\n            }\n\n        } else if (type < 27) {\n\n            // 10 - 26\n\n            switch(mode) {\n            case QRMode.MODE_NUMBER     : return 12;\n            case QRMode.MODE_ALPHA_NUM  : return 11;\n            case QRMode.MODE_8BIT_BYTE  : return 16;\n            case QRMode.MODE_KANJI      : return 10;\n            default :\n                throw new Error("mode:" + mode);\n            }\n\n        } else if (type < 41) {\n\n            // 27 - 40\n\n            switch(mode) {\n            case QRMode.MODE_NUMBER     : return 14;\n            case QRMode.MODE_ALPHA_NUM  : return 13;\n            case QRMode.MODE_8BIT_BYTE  : return 16;\n            case QRMode.MODE_KANJI      : return 12;\n            default :\n                throw new Error("mode:" + mode);\n            }\n\n        } else {\n            throw new Error("type:" + type);\n        }\n    },\n\n    getLostPoint : function(qrCode) {\n        \n        var moduleCount = qrCode.getModuleCount();\n        var lostPoint = 0;\n        var row = 0; \n        var col = 0;\n\n        \n        // LEVEL1\n        \n        for (row = 0; row < moduleCount; row++) {\n\n            for (col = 0; col < moduleCount; col++) {\n\n                var sameCount = 0;\n                var dark = qrCode.isDark(row, col);\n\n                for (var r = -1; r <= 1; r++) {\n\n                    if (row + r < 0 || moduleCount <= row + r) {\n                        continue;\n                    }\n\n                    for (var c = -1; c <= 1; c++) {\n\n                        if (col + c < 0 || moduleCount <= col + c) {\n                            continue;\n                        }\n\n                        if (r === 0 && c === 0) {\n                            continue;\n                        }\n\n                        if (dark === qrCode.isDark(row + r, col + c) ) {\n                            sameCount++;\n                        }\n                    }\n                }\n\n                if (sameCount > 5) {\n                    lostPoint += (3 + sameCount - 5);\n                }\n            }\n        }\n\n        // LEVEL2\n\n        for (row = 0; row < moduleCount - 1; row++) {\n            for (col = 0; col < moduleCount - 1; col++) {\n                var count = 0;\n                if (qrCode.isDark(row,     col    ) ) count++;\n                if (qrCode.isDark(row + 1, col    ) ) count++;\n                if (qrCode.isDark(row,     col + 1) ) count++;\n                if (qrCode.isDark(row + 1, col + 1) ) count++;\n                if (count === 0 || count === 4) {\n                    lostPoint += 3;\n                }\n            }\n        }\n\n        // LEVEL3\n\n        for (row = 0; row < moduleCount; row++) {\n            for (col = 0; col < moduleCount - 6; col++) {\n                if (qrCode.isDark(row, col) && \n                        !qrCode.isDark(row, col + 1) && \n                         qrCode.isDark(row, col + 2) && \n                         qrCode.isDark(row, col + 3) && \n                         qrCode.isDark(row, col + 4) && \n                        !qrCode.isDark(row, col + 5) && \n                         qrCode.isDark(row, col + 6) ) {\n                    lostPoint += 40;\n                }\n            }\n        }\n\n        for (col = 0; col < moduleCount; col++) {\n            for (row = 0; row < moduleCount - 6; row++) {\n                if (qrCode.isDark(row, col) &&\n                        !qrCode.isDark(row + 1, col) &&\n                         qrCode.isDark(row + 2, col) &&\n                         qrCode.isDark(row + 3, col) &&\n                         qrCode.isDark(row + 4, col) &&\n                        !qrCode.isDark(row + 5, col) &&\n                         qrCode.isDark(row + 6, col) ) {\n                    lostPoint += 40;\n                }\n            }\n        }\n\n        // LEVEL4\n        \n        var darkCount = 0;\n\n        for (col = 0; col < moduleCount; col++) {\n            for (row = 0; row < moduleCount; row++) {\n                if (qrCode.isDark(row, col) ) {\n                    darkCount++;\n                }\n            }\n        }\n        \n        var ratio = Math.abs(100 * darkCount / moduleCount / moduleCount - 50) / 5;\n        lostPoint += ratio * 10;\n\n        return lostPoint;       \n    }\n\n};\n\nmodule.exports = QRUtil;\n\n};\nmods[\'./index\']=function(module,require){\n//---------------------------------------------------------------------\n// QRCode for JavaScript\n//\n// Copyright (c) 2009 Kazuhiko Arase\n//\n// URL: http://www.d-project.com/\n//\n// Licensed under the MIT license:\n//   http://www.opensource.org/licenses/mit-license.php\n//\n// The word "QR Code" is registered trademark of \n// DENSO WAVE INCORPORATED\n//   http://www.denso-wave.com/qrcode/faqpatent-e.html\n//\n//---------------------------------------------------------------------\n// Modified to work in node for this project (and some refactoring)\n//---------------------------------------------------------------------\n\nvar QR8bitByte = require(\'./QR8bitByte\');\nvar QRUtil = require(\'./QRUtil\');\nvar QRPolynomial = require(\'./QRPolynomial\');\nvar QRRSBlock = require(\'./QRRSBlock\');\nvar QRBitBuffer = require(\'./QRBitBuffer\');\n\nfunction QRCode(typeNumber, errorCorrectLevel) {\n\tthis.typeNumber = typeNumber;\n\tthis.errorCorrectLevel = errorCorrectLevel;\n\tthis.modules = null;\n\tthis.moduleCount = 0;\n\tthis.dataCache = null;\n\tthis.dataList = [];\n}\n\nQRCode.prototype = {\n\t\n\taddData : function(data) {\n\t\tvar newData = new QR8bitByte(data);\n\t\tthis.dataList.push(newData);\n\t\tthis.dataCache = null;\n\t},\n\t\n\tisDark : function(row, col) {\n\t\tif (row < 0 || this.moduleCount <= row || col < 0 || this.moduleCount <= col) {\n\t\t\tthrow new Error(row + "," + col);\n\t\t}\n\t\treturn this.modules[row][col];\n\t},\n\n\tgetModuleCount : function() {\n\t\treturn this.moduleCount;\n\t},\n\t\n\tmake : function() {\n\t\t// Calculate automatically typeNumber if provided is < 1\n\t\tif (this.typeNumber < 1 ){\n\t\t\tvar typeNumber = 1;\n\t\t\tfor (typeNumber = 1; typeNumber < 40; typeNumber++) {\n\t\t\t\tvar rsBlocks = QRRSBlock.getRSBlocks(typeNumber, this.errorCorrectLevel);\n\n\t\t\t\tvar buffer = new QRBitBuffer();\n\t\t\t\tvar totalDataCount = 0;\n\t\t\t\tfor (var i = 0; i < rsBlocks.length; i++) {\n\t\t\t\t\ttotalDataCount += rsBlocks[i].dataCount;\n\t\t\t\t}\n\n\t\t\t\tfor (var x = 0; x < this.dataList.length; x++) {\n\t\t\t\t\tvar data = this.dataList[x];\n\t\t\t\t\tbuffer.put(data.mode, 4);\n\t\t\t\t\tbuffer.put(data.getLength(), QRUtil.getLengthInBits(data.mode, typeNumber) );\n\t\t\t\t\tdata.write(buffer);\n\t\t\t\t}\n\t\t\t\tif (buffer.getLengthInBits() <= totalDataCount * 8)\n\t\t\t\t\tbreak;\n\t\t\t}\n\t\t\tthis.typeNumber = typeNumber;\n\t\t}\n\t\tthis.makeImpl(false, this.getBestMaskPattern() );\n\t},\n\t\n\tmakeImpl : function(test, maskPattern) {\n\t\t\n\t\tthis.moduleCount = this.typeNumber * 4 + 17;\n\t\tthis.modules = new Array(this.moduleCount);\n\t\t\n\t\tfor (var row = 0; row < this.moduleCount; row++) {\n\t\t\t\n\t\t\tthis.modules[row] = new Array(this.moduleCount);\n\t\t\t\n\t\t\tfor (var col = 0; col < this.moduleCount; col++) {\n\t\t\t\tthis.modules[row][col] = null;//(col + row) % 3;\n\t\t\t}\n\t\t}\n\t\n\t\tthis.setupPositionProbePattern(0, 0);\n\t\tthis.setupPositionProbePattern(this.moduleCount - 7, 0);\n\t\tthis.setupPositionProbePattern(0, this.moduleCount - 7);\n\t\tthis.setupPositionAdjustPattern();\n\t\tthis.setupTimingPattern();\n\t\tthis.setupTypeInfo(test, maskPattern);\n\t\t\n\t\tif (this.typeNumber >= 7) {\n\t\t\tthis.setupTypeNumber(test);\n\t\t}\n\t\n\t\tif (this.dataCache === null) {\n\t\t\tthis.dataCache = QRCode.createData(this.typeNumber, this.errorCorrectLevel, this.dataList);\n\t\t}\n\t\n\t\tthis.mapData(this.dataCache, maskPattern);\n\t},\n\n\tsetupPositionProbePattern : function(row, col)  {\n\t\t\n\t\tfor (var r = -1; r <= 7; r++) {\n\t\t\t\n\t\t\tif (row + r <= -1 || this.moduleCount <= row + r) continue;\n\t\t\t\n\t\t\tfor (var c = -1; c <= 7; c++) {\n\t\t\t\t\n\t\t\t\tif (col + c <= -1 || this.moduleCount <= col + c) continue;\n\t\t\t\t\n\t\t\t\tif ( (0 <= r && r <= 6 && (c === 0 || c === 6) ) || \n                     (0 <= c && c <= 6 && (r === 0 || r === 6) ) || \n                     (2 <= r && r <= 4 && 2 <= c && c <= 4) ) {\n\t\t\t\t\tthis.modules[row + r][col + c] = true;\n\t\t\t\t} else {\n\t\t\t\t\tthis.modules[row + r][col + c] = false;\n\t\t\t\t}\n\t\t\t}\t\t\n\t\t}\t\t\n\t},\n\t\n\tgetBestMaskPattern : function() {\n\t\n\t\tvar minLostPoint = 0;\n\t\tvar pattern = 0;\n\t\n\t\tfor (var i = 0; i < 8; i++) {\n\t\t\t\n\t\t\tthis.makeImpl(true, i);\n\t\n\t\t\tvar lostPoint = QRUtil.getLostPoint(this);\n\t\n\t\t\tif (i === 0 || minLostPoint >  lostPoint) {\n\t\t\t\tminLostPoint = lostPoint;\n\t\t\t\tpattern = i;\n\t\t\t}\n\t\t}\n\t\n\t\treturn pattern;\n\t},\n\t\n\tcreateMovieClip : function(target_mc, instance_name, depth) {\n\t\n\t\tvar qr_mc = target_mc.createEmptyMovieClip(instance_name, depth);\n\t\tvar cs = 1;\n\t\n\t\tthis.make();\n\n\t\tfor (var row = 0; row < this.modules.length; row++) {\n\t\t\t\n\t\t\tvar y = row * cs;\n\t\t\t\n\t\t\tfor (var col = 0; col < this.modules[row].length; col++) {\n\t\n\t\t\t\tvar x = col * cs;\n\t\t\t\tvar dark = this.modules[row][col];\n\t\t\t\n\t\t\t\tif (dark) {\n\t\t\t\t\tqr_mc.beginFill(0, 100);\n\t\t\t\t\tqr_mc.moveTo(x, y);\n\t\t\t\t\tqr_mc.lineTo(x + cs, y);\n\t\t\t\t\tqr_mc.lineTo(x + cs, y + cs);\n\t\t\t\t\tqr_mc.lineTo(x, y + cs);\n\t\t\t\t\tqr_mc.endFill();\n\t\t\t\t}\n\t\t\t}\n\t\t}\n\t\t\n\t\treturn qr_mc;\n\t},\n\n\tsetupTimingPattern : function() {\n\t\t\n\t\tfor (var r = 8; r < this.moduleCount - 8; r++) {\n\t\t\tif (this.modules[r][6] !== null) {\n\t\t\t\tcontinue;\n\t\t\t}\n\t\t\tthis.modules[r][6] = (r % 2 === 0);\n\t\t}\n\t\n\t\tfor (var c = 8; c < this.moduleCount - 8; c++) {\n\t\t\tif (this.modules[6][c] !== null) {\n\t\t\t\tcontinue;\n\t\t\t}\n\t\t\tthis.modules[6][c] = (c % 2 === 0);\n\t\t}\n\t},\n\t\n\tsetupPositionAdjustPattern : function() {\n\t\n\t\tvar pos = QRUtil.getPatternPosition(this.typeNumber);\n\t\t\n\t\tfor (var i = 0; i < pos.length; i++) {\n\t\t\n\t\t\tfor (var j = 0; j < pos.length; j++) {\n\t\t\t\n\t\t\t\tvar row = pos[i];\n\t\t\t\tvar col = pos[j];\n\t\t\t\t\n\t\t\t\tif (this.modules[row][col] !== null) {\n\t\t\t\t\tcontinue;\n\t\t\t\t}\n\t\t\t\t\n\t\t\t\tfor (var r = -2; r <= 2; r++) {\n\t\t\t\t\n\t\t\t\t\tfor (var c = -2; c <= 2; c++) {\n\t\t\t\t\t\n\t\t\t\t\t\tif (Math.abs(r) === 2 || \n                            Math.abs(c) === 2 ||\n                            (r === 0 && c === 0) ) {\n\t\t\t\t\t\t\tthis.modules[row + r][col + c] = true;\n\t\t\t\t\t\t} else {\n\t\t\t\t\t\t\tthis.modules[row + r][col + c] = false;\n\t\t\t\t\t\t}\n\t\t\t\t\t}\n\t\t\t\t}\n\t\t\t}\n\t\t}\n\t},\n\t\n\tsetupTypeNumber : function(test) {\n\t\n\t\tvar bits = QRUtil.getBCHTypeNumber(this.typeNumber);\n        var mod;\n\t\n\t\tfor (var i = 0; i < 18; i++) {\n\t\t\tmod = (!test && ( (bits >> i) & 1) === 1);\n\t\t\tthis.modules[Math.floor(i / 3)][i % 3 + this.moduleCount - 8 - 3] = mod;\n\t\t}\n\t\n\t\tfor (var x = 0; x < 18; x++) {\n\t\t\tmod = (!test && ( (bits >> x) & 1) === 1);\n\t\t\tthis.modules[x % 3 + this.moduleCount - 8 - 3][Math.floor(x / 3)] = mod;\n\t\t}\n\t},\n\t\n\tsetupTypeInfo : function(test, maskPattern) {\n\t\n\t\tvar data = (this.errorCorrectLevel << 3) | maskPattern;\n\t\tvar bits = QRUtil.getBCHTypeInfo(data);\n        var mod;\n\t\n\t\t// vertical\t\t\n\t\tfor (var v = 0; v < 15; v++) {\n\t\n\t\t\tmod = (!test && ( (bits >> v) & 1) === 1);\n\t\n\t\t\tif (v < 6) {\n\t\t\t\tthis.modules[v][8] = mod;\n\t\t\t} else if (v < 8) {\n\t\t\t\tthis.modules[v + 1][8] = mod;\n\t\t\t} else {\n\t\t\t\tthis.modules[this.moduleCount - 15 + v][8] = mod;\n\t\t\t}\n\t\t}\n\t\n\t\t// horizontal\n\t\tfor (var h = 0; h < 15; h++) {\n\t\n\t\t\tmod = (!test && ( (bits >> h) & 1) === 1);\n\t\t\t\n\t\t\tif (h < 8) {\n\t\t\t\tthis.modules[8][this.moduleCount - h - 1] = mod;\n\t\t\t} else if (h < 9) {\n\t\t\t\tthis.modules[8][15 - h - 1 + 1] = mod;\n\t\t\t} else {\n\t\t\t\tthis.modules[8][15 - h - 1] = mod;\n\t\t\t}\n\t\t}\n\t\n\t\t// fixed module\n\t\tthis.modules[this.moduleCount - 8][8] = (!test);\n\t\n\t},\n\t\n\tmapData : function(data, maskPattern) {\n\t\t\n\t\tvar inc = -1;\n\t\tvar row = this.moduleCount - 1;\n\t\tvar bitIndex = 7;\n\t\tvar byteIndex = 0;\n\t\t\n\t\tfor (var col = this.moduleCount - 1; col > 0; col -= 2) {\n\t\n\t\t\tif (col === 6) col--;\n\t\n\t\t\twhile (true) {\n\t\n\t\t\t\tfor (var c = 0; c < 2; c++) {\n\t\t\t\t\t\n\t\t\t\t\tif (this.modules[row][col - c] === null) {\n\t\t\t\t\t\t\n\t\t\t\t\t\tvar dark = false;\n\t\n\t\t\t\t\t\tif (byteIndex < data.length) {\n\t\t\t\t\t\t\tdark = ( ( (data[byteIndex] >>> bitIndex) & 1) === 1);\n\t\t\t\t\t\t}\n\t\n\t\t\t\t\t\tvar mask = QRUtil.getMask(maskPattern, row, col - c);\n\t\n\t\t\t\t\t\tif (mask) {\n\t\t\t\t\t\t\tdark = !dark;\n\t\t\t\t\t\t}\n\t\t\t\t\t\t\n\t\t\t\t\t\tthis.modules[row][col - c] = dark;\n\t\t\t\t\t\tbitIndex--;\n\t\n\t\t\t\t\t\tif (bitIndex === -1) {\n\t\t\t\t\t\t\tbyteIndex++;\n\t\t\t\t\t\t\tbitIndex = 7;\n\t\t\t\t\t\t}\n\t\t\t\t\t}\n\t\t\t\t}\n\t\t\t\t\t\t\t\t\n\t\t\t\trow += inc;\n\t\n\t\t\t\tif (row < 0 || this.moduleCount <= row) {\n\t\t\t\t\trow -= inc;\n\t\t\t\t\tinc = -inc;\n\t\t\t\t\tbreak;\n\t\t\t\t}\n\t\t\t}\n\t\t}\n\t\t\n\t}\n\n};\n\nQRCode.PAD0 = 0xEC;\nQRCode.PAD1 = 0x11;\n\nQRCode.createData = function(typeNumber, errorCorrectLevel, dataList) {\n\t\n\tvar rsBlocks = QRRSBlock.getRSBlocks(typeNumber, errorCorrectLevel);\n\t\n\tvar buffer = new QRBitBuffer();\n\t\n\tfor (var i = 0; i < dataList.length; i++) {\n\t\tvar data = dataList[i];\n\t\tbuffer.put(data.mode, 4);\n\t\tbuffer.put(data.getLength(), QRUtil.getLengthInBits(data.mode, typeNumber) );\n\t\tdata.write(buffer);\n\t}\n\n\t// calc num max data.\n\tvar totalDataCount = 0;\n\tfor (var x = 0; x < rsBlocks.length; x++) {\n\t\ttotalDataCount += rsBlocks[x].dataCount;\n\t}\n\n\tif (buffer.getLengthInBits() > totalDataCount * 8) {\n\t\tthrow new Error("code length overflow. (" + \n            buffer.getLengthInBits() + \n            ">" +  \n            totalDataCount * 8 + \n            ")");\n\t}\n\n\t// end code\n\tif (buffer.getLengthInBits() + 4 <= totalDataCount * 8) {\n\t\tbuffer.put(0, 4);\n\t}\n\n\t// padding\n\twhile (buffer.getLengthInBits() % 8 !== 0) {\n\t\tbuffer.putBit(false);\n\t}\n\n\t// padding\n\twhile (true) {\n\t\t\n\t\tif (buffer.getLengthInBits() >= totalDataCount * 8) {\n\t\t\tbreak;\n\t\t}\n\t\tbuffer.put(QRCode.PAD0, 8);\n\t\t\n\t\tif (buffer.getLengthInBits() >= totalDataCount * 8) {\n\t\t\tbreak;\n\t\t}\n\t\tbuffer.put(QRCode.PAD1, 8);\n\t}\n\n\treturn QRCode.createBytes(buffer, rsBlocks);\n};\n\nQRCode.createBytes = function(buffer, rsBlocks) {\n\n\tvar offset = 0;\n\t\n\tvar maxDcCount = 0;\n\tvar maxEcCount = 0;\n\t\n\tvar dcdata = new Array(rsBlocks.length);\n\tvar ecdata = new Array(rsBlocks.length);\n\t\n\tfor (var r = 0; r < rsBlocks.length; r++) {\n\n\t\tvar dcCount = rsBlocks[r].dataCount;\n\t\tvar ecCount = rsBlocks[r].totalCount - dcCount;\n\n\t\tmaxDcCount = Math.max(maxDcCount, dcCount);\n\t\tmaxEcCount = Math.max(maxEcCount, ecCount);\n\t\t\n\t\tdcdata[r] = new Array(dcCount);\n\t\t\n\t\tfor (var i = 0; i < dcdata[r].length; i++) {\n\t\t\tdcdata[r][i] = 0xff & buffer.buffer[i + offset];\n\t\t}\n\t\toffset += dcCount;\n\t\t\n\t\tvar rsPoly = QRUtil.getErrorCorrectPolynomial(ecCount);\n\t\tvar rawPoly = new QRPolynomial(dcdata[r], rsPoly.getLength() - 1);\n\n\t\tvar modPoly = rawPoly.mod(rsPoly);\n\t\tecdata[r] = new Array(rsPoly.getLength() - 1);\n\t\tfor (var x = 0; x < ecdata[r].length; x++) {\n            var modIndex = x + modPoly.getLength() - ecdata[r].length;\n\t\t\tecdata[r][x] = (modIndex >= 0)? modPoly.get(modIndex) : 0;\n\t\t}\n\n\t}\n\t\n\tvar totalCodeCount = 0;\n\tfor (var y = 0; y < rsBlocks.length; y++) {\n\t\ttotalCodeCount += rsBlocks[y].totalCount;\n\t}\n\n\tvar data = new Array(totalCodeCount);\n\tvar index = 0;\n\n\tfor (var z = 0; z < maxDcCount; z++) {\n\t\tfor (var s = 0; s < rsBlocks.length; s++) {\n\t\t\tif (z < dcdata[s].length) {\n\t\t\t\tdata[index++] = dcdata[s][z];\n\t\t\t}\n\t\t}\n\t}\n\n\tfor (var xx = 0; xx < maxEcCount; xx++) {\n\t\tfor (var t = 0; t < rsBlocks.length; t++) {\n\t\t\tif (xx < ecdata[t].length) {\n\t\t\t\tdata[index++] = ecdata[t][xx];\n\t\t\t}\n\t\t}\n\t}\n\n\treturn data;\n\n};\n\nmodule.exports = QRCode;\n\n};\n\nfunction get(k){let m={};mods[k](m,get);return m.exports}\nconst QR=get(\'./index\'),q=new QR(0,1);q.addData(text);q.make();\nconst c=document.createElement(\'canvas\'),n=q.getModuleCount();c.width=c.height=(n+8)*6;\nconst g=c.getContext(\'2d\');g.fillStyle=\'white\';g.fillRect(0,0,c.width,c.height);g.fillStyle=\'black\';\nfor(let x=0;x<n;x++)for(let y=0;y<n;y++)if(q.isDark(y,x))g.fillRect((x+4)*6,(y+4)*6,6,6);\nreturn c.toDataURL(\'image/png\')};\n'
async def _sub_nodes(uid):
    from nodes import get_config_from_node
    capacity=asyncio.Semaphore(8)
    async def fetch(n):
        try:
            async with capacity:
                config=await get_config_from_node(n['slot'],uid)
                if config and _ki_same_node(n):
                    return n,config
        except Exception:
            logger.warning("Config unavailable for slot %s",n['slot'])
    jobs=[asyncio.create_task(fetch(n)) for n in _active_nodes() if n.get('status')=='online']
    if not jobs:
        return []
    try:
        await asyncio.wait(jobs,timeout=8)
        return [job.result() for job in jobs if job.done() and not job.cancelled() and job.result()]
    finally:
        for job in jobs:
            if not job.done():
                job.cancel()
        await asyncio.gather(*jobs,return_exceptions=True)

# Subscription-only label. No inbound, user credential or usage counter.
_SUB_NOTICE = "اگه قطع شدی اشتراک رو بروزرسانی کن"
_SUB_NOTICE_HOST = "update-subscription.invalid"
_SUB_NOTICE_ID = "63ac134c-4c54-4756-8eb9-2ae83ced5450"
_SUB_NOTICE_URI = (f"vless://{_SUB_NOTICE_ID}@{_SUB_NOTICE_HOST}:443"
                   "?encryption=none&security=none&type=tcp#" + quote(_SUB_NOTICE, safe=""))

async def generate_landing_page(link: dict, uid: str, addresses: list[str]) -> str:
    used = await get_total_usage(uid)
    limit = link["limit_bytes"]
    expires_at_str = link.get("expires_at")

    usage_str = f"{_fmt_bytes(used)} / Unlimited" if limit == 0 else f"{_fmt_bytes(used)} / {_fmt_bytes(limit)}"
    pct = round((used / limit) * 100, 1) if limit > 0 else 0
    rem = limit - used if limit > 0 else -1
    rem_str = _fmt_bytes(max(0,rem)) if limit>0 else "Unlimited"

    secs_left = seconds_until_expiry(expires_at_str)
    if secs_left is None:
        expiry_str = "بی‌نهایت"
        expiry_days = None
    elif secs_left == 0:
        expiry_str = "منقضی شده"
        expiry_days = 0
    else:
        days = secs_left // 86400
        hours = (secs_left % 86400) // 3600
        expiry_str = f"{days}d {hours}h"
        expiry_days = days

    # Parse expiry date string for display
    expiry_date_str = ""
    if expires_at_str:
        exp_dt = parse_expires_at(expires_at_str)
        if exp_dt:
            expiry_date_str = exp_dt.strftime("%d %b %Y").upper()

    # ═══ ساخت HTML پرچم‌ها (Master + Slave) ═══
    flags_html = ""
    seen_codes = set()

    # ۱) پرچم پنل Master (همیشه)
    try:
        master_cc = (CONFIG.get("panel_country") or "").lower().strip()
        if master_cc and len(master_cc) == 2 and master_cc != "xx":
            flag_img_url = f"https://flagcdn.com/w40/{master_cc}.png"
            flags_html += f'<div class="flag-item" title="Master"><img src="{flag_img_url}" alt="{master_cc.upper()}" loading="lazy"></div>'
            seen_codes.add(master_cc)
    except Exception as _e:
        logger.warning(f"[LANDING] failed to build master flag: {_e}")

    # ۲) پرچم نودهای Slave (فقط اون‌هایی که آدرس دارن و تکراری نیستن)
    try:
        all_nodes = get_all_nodes()
        for n in all_nodes:
            if not n.get("address"):
                continue
            cc = (n.get("country_code") or "").lower().strip()
            if not cc or cc == "xx" or len(cc) != 2:
                continue
            if cc in seen_codes:
                continue
            flag_img_url = f"https://flagcdn.com/w40/{cc}.png"
            flags_html += f'<div class="flag-item"><img src="{flag_img_url}" alt="{cc.upper()}" loading="lazy"></div>'
            seen_codes.add(cc)
    except Exception as _e:
        logger.warning(f"[LANDING] failed to build node flags: {_e}")

    if not flags_html:
        flags_html = '<div class="flags-empty">پرچمی تنظیم نشده</div>'
        
    configs = links_for_all_variants(link, uid)
    for addr in ([] if _selected_domain() else addresses):
        configs.extend(links_for_all_variants(link, uid, address=addr))
        
    # ⭐ کانفیگ‌های نودها (فقط online ها)
    configs.extend(config for _,config in await _sub_nodes(uid))
    external = (link.get("external_config") or "").strip()
    if external:
        for line in external.split("\n"):
            line = line.strip()
            if line and (line.startswith("vless://") or line.startswith("trojan://")):
                configs.append(line)
    # Sub URL for QR
    sub_url = f"https://{get_domain()}/sub/{uid}"
    shared=shared_configs()
    configs=shared_merge(configs,shared)
    shared_start=len(configs)-len(shared)
    configs_json = json.dumps(configs).replace("<",r"\u003c")

    is_active = link["active"]
    status_text = "فعال" if is_active else "غیرفعال"
    
    # Color based on usage percentage
    if pct >= 90:
        ring_color1 = "#f87171"
        ring_color2 = "#ef4444"
    elif pct >= 70:
        ring_color1 = "#fbbf24"
        ring_color2 = "#f59e0b"
    else:
        ring_color1 = "#3b82f6"
        ring_color2 = "#60a5fa"

    html = f"""<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>エムエムディー - {link['label']}</title>
    <link href="https://fonts.googleapis.com/css2?family=Vazirmatn:wght@300;400;500;600;700;800;900&family=Inter:wght@300;400;500;600;700;800;900&display=swap" rel="stylesheet">
    <style>
        *{{margin:0;padding:0;box-sizing:border-box}}
        :root{{--mint:0,235,151;--violet:151,69,255;--green-dim:#102b23;
            --gold:#79efc9;--gold2:#caf8ef;--gold3:#b892ff;
            --gold-dim:rgba(118,237,199,0.15);--gold-glow:0 0 24px rgba(118,237,199,0.3);
            --bg:#08080b;--bg2:#0e0e12;--bg3:#191920;
            --surface:rgba(11,11,16,0.55);--surface2:rgba(28,27,35,0.45);
            --border:rgba(185,160,230,0.18);--border2:rgba(185,160,230,0.35);
            --text:rgba(255,255,255,0.94);--text2:rgba(222,213,241,0.85);--text3:#aba9b6;
            --green:#4ade80;--red:#f87171;--yellow:#fbbf24;
        }}
        html,body{{height:100%;background:var(--bg);font-family:'Vazirmatn','Inter',sans-serif;color:var(--text)}}
        body{{padding:0;display:flex;flex-direction:column;align-items:center;min-height:100vh;overflow-x:hidden}}

        
        .bg-glow,.starfield{{position:fixed;top:0;bottom:0;left:0;right:0;overflow:hidden;pointer-events:none;z-index:0}}
        .blue-orb,.shooting-stars{{display:none}}
        .starfield .s{{position:absolute;border-radius:50%;background:#fff;opacity:.25;animation:loginTwinkle 3s ease-in-out infinite;box-shadow:0 0 6px #cac0ff80}}
        @keyframes loginTwinkle{{0%,100%{{opacity:.1}}50%{{opacity:.48}}}}
.grid-bg{{
  content:"";position:fixed;top:0;bottom:0;left:0;right:0;pointer-events:none;z-index:0;
  --pitch:clamp(23px,3.85vmin,44px);
  background:repeating-radial-gradient(circle at 103% -4%,
    transparent 0,rgba(196,210,231,.12) .85px,transparent 1.8px,transparent var(--pitch));
  --fade:radial-gradient(circle farthest-corner at 103% -4%,#000 0%,rgba(0,0,0,.88) 32%,rgba(0,0,0,.38) 61%,transparent 85%);
  -webkit-mask-image:var(--fade);mask-image:var(--fade);
}}
.bg-glow::before,.bg-glow::after{{
  content:'';position:absolute;z-index:0;pointer-events:none;border-radius:50%;
  width:clamp(310px,65vmax,1080px);height:clamp(310px,65vmax,1080px);
  background:radial-gradient(closest-side,rgba(var(--orb),var(--peak)),rgba(var(--orb),var(--mid)) 35%,rgba(var(--orb),.035) 66%,rgba(var(--orb),0) 100%);
  animation:loginDrift 19s ease-in-out infinite alternate;
}}
.bg-glow::before{{
  --orb:var(--mint);--peak:.25;--mid:.115;--dx:4%;--dy:3%;
  top:10%;left:8%;margin:-32.5vmax 0 0 -32.5vmax;margin:clamp(-540px,-32.5vmax,-155px) 0 0 clamp(-540px,-32.5vmax,-155px);
}}
.bg-glow::after{{
  --orb:var(--violet);--peak:.39;--mid:.185;--dx:-4%;--dy:-3%;
  bottom:10%;right:8%;margin:0 clamp(-540px,-32.5vmax,-155px) clamp(-540px,-32.5vmax,-155px) 0;animation-duration:23s;
}}
@keyframes loginDrift{{
  from{{transform:translate(0,0) scale(.98);opacity:.90}}
  to{{transform:translate(var(--dx),var(--dy)) scale(1.06);opacity:1}}
}}
@media (prefers-reduced-motion: reduce){{
            .bg-glow::before,.bg-glow::after{{animation:none}}
            .starfield .s{{animation:none;opacity:.4}}
        }}


        .container{{width:100%;max-width:420px;padding:20px 16px 40px;position:relative;z-index:1}}

        /* Header */
        .header{{text-align:center;padding:24px 0 20px}}
        .header-logo{{display:inline-flex;align-items:center;gap:10px;margin-bottom:8px}}
        .header-title{{display:block;width:84px;height:70px;font-size:0;letter-spacing:0;background:center/contain no-repeat url(data:image/svg+xml;base64,PHN2ZyB4bWxucz0iaHR0cDovL3d3dy53My5vcmcvMjAwMC9zdmciIHZpZXdCb3g9IjAgMCAxNDQgMTIwIiB3aWR0aD0iMTQ0IiBoZWlnaHQ9IjEyMCIgY2xhc3M9ImthcmFzdS1tYXJrIiBhcmlhLWhpZGRlbj0idHJ1ZSIgZm9jdXNhYmxlPSJmYWxzZSI+CiAgPGRlZnM+CiAgICA8bGluZWFyR3JhZGllbnQgaWQ9ImtyLWVkZ2UiIGdyYWRpZW50VW5pdHM9InVzZXJTcGFjZU9uVXNlIiB4MT0iMzgiIHkxPSIxNyIgeDI9Ijc5IiB5Mj0iMTAyIj4KICAgICAgPHN0b3Agc3RvcC1jb2xvcj0iIzY0ZWZiYyIvPjxzdG9wIG9mZnNldD0iLjQzIiBzdG9wLWNvbG9yPSIjY2FmOGVmIi8+PHN0b3Agb2Zmc2V0PSIuNzUiIHN0b3AtY29sb3I9IiNiYzliZmYiLz48c3RvcCBvZmZzZXQ9IjEiIHN0b3AtY29sb3I9IiM5OTUyZWQiLz4KICAgIDwvbGluZWFyR3JhZGllbnQ+CiAgICA8bGluZWFyR3JhZGllbnQgaWQ9ImtyLWluayIgZ3JhZGllbnRVbml0cz0idXNlclNwYWNlT25Vc2UiIHgxPSI0MiIgeTE9IjEwIiB4Mj0iNjciIHkyPSIxMDQiPgogICAgICA8c3RvcCBzdG9wLWNvbG9yPSIjMTk0ODNmIi8+PHN0b3Agb2Zmc2V0PSIuMzMiIHN0b3AtY29sb3I9IiMxMDFiMjIiLz48c3RvcCBvZmZzZXQ9Ii41OSIgc3RvcC1jb2xvcj0iIzBiMGIxMyIvPjxzdG9wIG9mZnNldD0iMSIgc3RvcC1jb2xvcj0iIzI4MTY0MSIvPgogICAgPC9saW5lYXJHcmFkaWVudD4KICAgIDxsaW5lYXJHcmFkaWVudCBpZD0ia3ItcXVpbGwiIHgxPSIwIiB5MT0iMSIgeDI9Ii44IiB5Mj0iLjIiPgogICAgICA8c3RvcCBzdG9wLWNvbG9yPSIjYWY3NGZmIi8+PHN0b3Agb2Zmc2V0PSIxIiBzdG9wLWNvbG9yPSIjOTI3MWVkIiBzdG9wLW9wYWNpdHk9IjAiLz4KICAgIDwvbGluZWFyR3JhZGllbnQ+CiAgPC9kZWZzPgogIDxwYXRoIGZpbGw9InVybCgja3ItaW5rKSIgc3Ryb2tlPSJ1cmwoI2tyLWVkZ2UpIiBzdHJva2Utd2lkdGg9IjIuNSIgc3Ryb2tlLWxpbmVqb2luPSJyb3VuZCIgZD0iTTcgODBDMjAgNjMgMjAgMzkgMzMgMjRDNDkgNSA3NiA0IDk0IDMwQzExNyAzNSAxMzIgNDQgMTM4IDYxUTEyNiA1NSAxMDUgNTdMODggNjBRNzkgNjkgODEgODVMNzQgODBRNzEgOTggNTQgMTEyTDU3IDk0TDM0IDEwNUw0NCA4NEwxNyA5NUwyOSA3MVoiLz4KICA8cGF0aCBmaWxsPSIjNmJlZWMzIiBkPSJNMjIgNThRMzYgNSA3MiAxN0M0OCAxNSAzNyAzOCAyMiA1OFoiLz4KICA8cGF0aCBmaWxsPSIjNWZiZGFkIiBvcGFjaXR5PSIuNTgiIGQ9Ik0zMCA1OVE0NSAyMyA2NyAyMlE0OCAyOCAzMCA1OVoiLz4KICA8cGF0aCBmaWxsPSJ1cmwoI2tyLXF1aWxsKSIgZD0iTTE5IDkwTDY0IDQyUTUyIDcyIDE5IDkwTTM3IDEwMEw3NCA1M1E2NSA4MyAzNyAxMDBNNTYgMTA4TDc2IDY3UTcyIDk1IDU2IDEwOCIvPgogIDxwYXRoIGZpbGw9IiMwYTBjMTIiIGQ9Ik00OSA0MlE3MyAyNiA5NCAzMEw4NiA1Mkw1NCA1NEw2NCA0M1oiLz4KICA8cGF0aCBmaWxsPSJ1cmwoI2tyLWVkZ2UpIiBkPSJNOTIgMzJRMTE5IDM3IDEzNCA1NlExMTEgNDQgODQgNDdaIi8+CiAgPHBhdGggZmlsbD0iIzM1NTQ1OSIgZD0iTTg4IDQ0TDk4IDM2TDEwNCAzOEw5NiAzOVoiLz4KICA8cGF0aCBmaWxsPSIjYWNhNGNjIiBkPSJNODQgNTFRMTA4IDQ4IDEyOSA1NFExMDkgNTIgODggNThaIi8+CiAgPHBhdGggZmlsbD0iIzY4ZmFjMSIgZD0iTTYxIDM2UTcyIDM2IDgyIDQxUTY5IDUxIDYxIDM2WiIvPgogIDxjaXJjbGUgY3g9IjcyIiBjeT0iNDAiIHI9IjMiIGZpbGw9IiMwOTEzMTUiLz48Y2lyY2xlIGN4PSI3My40IiBjeT0iMzkuNCIgcj0iMS4xNSIgZmlsbD0id2hpdGUiLz4KPC9zdmc+);filter:drop-shadow(-5px -3px 13px #00eb971f) drop-shadow(5px 7px 14px #9745ff2b)}}
        .header-sub{{font-size:11px;color:var(--text3);letter-spacing:2px;text-transform:uppercase}}

    /* Usage card (new) */
    .ring-card{{
      background:rgba(17,17,22,0.5);border:1px solid rgba(185,160,230,0.22);border-radius:20px;
      padding:20px 18px;margin-bottom:14px;
      backdrop-filter:blur(20px);-webkit-backdrop-filter:blur(20px);
      box-shadow:0 8px 32px rgba(0,0,0,0.35),inset 0 1px 0 rgba(255,255,255,0.06);
      display:flex;flex-direction:column;gap:12px}}
    .usage-inner-box{{
      background:rgba(11,11,16,0.55);border:1px solid rgba(185,160,230,0.15);
      border-radius:14px;padding:14px 16px;
      transition:border-color .2s,background .2s}}
    .usage-inner-box:hover{{
      border-color:rgba(185,160,230,0.35);background:rgba(28,27,35,0.6)}}
    .usage-inner-head{{
      display:flex;align-items:center;justify-content:space-between;
      margin-bottom:10px}}
    .usage-inner-title{{
      font-size:12px;font-weight:700;color:rgba(222,213,241,0.9);letter-spacing:.3px}}
    .usage-inner-icon{{font-size:16px;opacity:.9}}
    .usage-inner-val{{
      display:flex;align-items:baseline;gap:6px;
      margin-bottom:10px;min-height:24px}}
    .usage-num{{
      font-size:19px;font-weight:800;color:#fff;letter-spacing:-.3px}}
    .usage-sep{{
      font-size:14px;color:rgba(255,255,255,0.35);font-weight:400}}
    .usage-lim{{
      font-size:14px;color:rgba(222,213,241,0.85);font-weight:600}}
    .usage-bar{{
      height:8px;background:rgba(185,160,230,0.12);
      border-radius:4px;overflow:hidden;margin-bottom:8px}}
    .usage-bar-fill{{
      height:100%;border-radius:4px;
      transition:width .6s ease,background .4s ease,box-shadow .4s ease}}
    .usage-bar-time{{
      background:linear-gradient(90deg,#a855f7,#c084fc);
      box-shadow:0 0 4px #a855f7,0 0 10px #a855f7,0 0 20px #a855f799,0 0 35px #a855f755}}
    .usage-inner-foot{{
      display:flex;align-items:center;justify-content:space-between;
      font-size:10.5px;color:#aba9b6;font-weight:500}}
      
        /* QR card */
        .qr-card{{background:rgba(17,17,22,0.45);border:1px solid rgba(185,160,230,0.2);border-radius:20px;
            padding:24px;margin-bottom:14px;text-align:center;
            backdrop-filter:blur(20px);-webkit-backdrop-filter:blur(20px);
            box-shadow:0 8px 32px rgba(0,0,0,0.35),inset 0 1px 0 rgba(255,255,255,0.06)}}
            .sub-link-row{{
            display:flex;flex-direction:column;gap:8px;
            padding:12px 0;border-bottom:1px solid rgba(185,160,230,0.1)}}
           .sub-link-row:last-child{{border-bottom:none;padding-bottom:0}}
           .sub-link-row:first-child{{padding-top:0}}    
    .flags-display{{
      display:flex;flex-wrap:wrap;gap:8px;justify-content:center;
      padding:6px 0}}
    .flag-item{{
      background:rgba(185,160,230,0.08);
      border:1px solid rgba(185,160,230,0.18);
      border-radius:8px;
      padding:5px;
      display:flex;align-items:center;justify-content:center;
      transition:all .2s}}
    .flag-item:hover{{
      background:rgba(185,160,230,0.15);
      border-color:rgba(185,160,230,0.4);
      transform:translateY(-2px)}}
    .flag-item img{{
      width:34px;height:auto;border-radius:4px;display:block}}
    .flags-empty{{
      font-size:12px;color:#aba9b6;
      padding:8px;text-align:center;width:100%}}           
        .qr-wrap{{background:#fff;border-radius:12px;padding:12px;display:inline-block;
            box-shadow:0 0 24px rgba(118,237,199,0.2);margin-bottom:14px}}
        .qr-wrap img{{width:180px;height:180px;display:block;border-radius:4px}}
        .qr-label{{font-size:9px;letter-spacing:2px;color:var(--text3);text-transform:uppercase;margin-bottom:4px}}
        .sub-link-display{{font-size:11px;color:var(--gold);font-weight:600;
            background:var(--gold-dim);border:1px solid var(--border);border-radius:8px;
            padding:8px 12px;word-break:break-all;cursor:pointer;transition:all .2s}}
        .sub-link-display:hover{{background:rgba(118,237,199,0.15);border-color:var(--border2)}}
        .copy-sub-btn{{display:flex;align-items:center;justify-content:center;gap:8px;width:100%;
            padding:12px;border-radius:10px;margin-top:10px;cursor:pointer;border:none;font-family:inherit;
            font-size:14px;font-weight:700;
            background:linear-gradient(135deg,var(--gold),var(--gold2));color:#fff;
            box-shadow:0 0 20px rgba(118,237,199,0.25);transition:all .2s}}
        .copy-sub-btn:hover{{filter:brightness(1.1);box-shadow:0 0 30px rgba(118,237,199,0.4)}}

        /* Platform chips */
        .section-label{{font-size:9px;font-weight:800;letter-spacing:2px;color:var(--text3);
            text-transform:uppercase;margin:20px 0 10px}}
        .platform-chips{{display:flex;gap:6px;flex-wrap:wrap;margin-bottom:14px}}
        .chip{{padding:7px 14px;border-radius:20px;border:1px solid var(--border);
            background:var(--surface2);color:var(--text3);font-size:11px;font-weight:600;
            cursor:pointer;transition:all .2s;display:flex;align-items:center;gap:5px}}
        .chip:hover,.chip.active{{background:var(--gold-dim);border-color:var(--border2);color:var(--gold)}}

        /* App cards */
.apps-grid{{display:none;grid-template-columns:1fr 1fr;gap:10px;margin-bottom:14px;animation:pgIn .3s ease}}
.apps-grid.show{{display:grid}}
    .app-card{{background:var(--surface2);border:1px solid var(--border);border-radius:14px;
        padding:14px;transition:all .2s;display:flex;flex-direction:column;gap:10px}}
    .app-card:hover{{border-color:var(--border2);background:rgba(25,23,32,0.98);
        box-shadow:0 0 16px rgba(118,237,199,0.1);transform:translateY(-2px)}}
    .app-card-head{{display:flex;align-items:center;gap:10px;cursor:pointer}}
    .app-card-actions{{display:flex;gap:6px}}
    .app-btn{{flex:1;padding:8px 10px;border-radius:8px;font-size:11px;font-weight:700;
        text-align:center;text-decoration:none;cursor:pointer;border:none;font-family:inherit;transition:all .2s}}
    .app-btn-dl{{background:var(--gold-dim);color:var(--gold);border:1px solid var(--border)}}
    .app-btn-dl:hover{{background:rgba(118,237,199,0.2)}}
    .app-btn-connect{{background:var(--green-dim);color:var(--green);border:1px solid rgba(74,222,128,0.2)}}
    .app-btn-connect:hover{{background:rgba(74,222,128,0.2)}}
        .app-icon{{width:36px;height:36px;border-radius:8px;margin-bottom:8px;
            display:flex;align-items:center;justify-content:center;font-size:20px}}
        .app-name{{font-size:13px;font-weight:700;color:var(--text);margin-bottom:2px}}
        .app-action{{font-size:10.5px;color:var(--text3)}}

        /* Config list */
        .configs-card{{background:rgba(17,17,22,0.45);border:1px solid rgba(185,160,230,0.2);border-radius:20px;
            padding:18px;margin-bottom:14px;backdrop-filter:blur(20px);-webkit-backdrop-filter:blur(20px);
            box-shadow:0 8px 32px rgba(0,0,0,0.3),inset 0 1px 0 rgba(255,255,255,0.05)}}
        .configs-header{{display:flex;align-items:center;justify-content:space-between;margin-bottom:14px}}
        .configs-title{{font-size:12px;font-weight:700;color:var(--text);letter-spacing:.5px}}
        .configs-count{{font-size:10px;color:var(--text3);background:var(--gold-dim);
            border:1px solid var(--border);border-radius:6px;padding:2px 8px}}
        .config-item{{display:flex;align-items:center;justify-content:space-between;
            background:rgba(118,237,199,0.04);border:1px solid rgba(118,237,199,0.08);
            border-radius:10px;padding:11px 12px;margin-bottom:8px;gap:8px}}
        .config-icon{{width:32px;height:32px;border-radius:8px;background:var(--gold-dim);
            display:flex;align-items:center;justify-content:center;flex-shrink:0;font-size:14px}}
        .config-info{{flex:1;min-width:0}}
        .config-name{{font-size:12.5px;font-weight:600;color:var(--text);
            overflow:hidden;text-overflow:ellipsis;white-space:nowrap}}
        .config-type{{font-size:10px;color:var(--text3);margin-top:1px}}
        .ping-badge{{margin-left:8px;font-weight:700}}
        .config-actions{{display:flex;gap:5px;flex-shrink:0}}
        .btn-copy{{padding:5px 10px;border-radius:7px;border:1px solid rgba(118,237,199,0.2);
            background:var(--gold-dim);color:var(--gold);font-size:10.5px;font-weight:700;
            cursor:pointer;transition:all .2s;font-family:inherit}}
        .btn-copy:hover{{background:rgba(118,237,199,0.2)}}
        .btn-qr{{padding:5px 10px;border-radius:7px;border:1px solid rgba(167,139,250,0.2);
            background:rgba(167,139,250,0.08);color:#a78bfa;font-size:10.5px;font-weight:700;
            cursor:pointer;transition:all .2s;font-family:inherit}}
        .btn-qr:hover{{background:rgba(167,139,250,0.15)}}

        /* Ping all btn */
        .ping-btn{{width:100%;padding:14px;border-radius:12px;border:1px solid rgba(74,222,128,0.2);
            background:rgba(74,222,128,0.08);color:var(--green);font-size:14px;font-weight:700;
            cursor:pointer;display:flex;align-items:center;justify-content:center;gap:8px;
            font-family:inherit;transition:all .2s;margin-bottom:14px}}
        .ping-btn:hover{{background:rgba(74,222,128,0.15);box-shadow:0 0 20px rgba(74,222,128,0.1)}}
        .ping-btn:disabled{{opacity:0.6;cursor:wait}}

        /* QR modal */
        .mo{{position:fixed;inset:0;background:rgba(0,0,0,0.8);z-index:200;display:none;
            align-items:center;justify-content:center;backdrop-filter:blur(8px)}}
        .mo.show{{display:flex}}
        .mo-box{{background:var(--surface2);border:1px solid var(--border2);border-radius:20px;
            padding:24px;width:90%;max-width:300px;text-align:center;position:relative;
            box-shadow:var(--gold-glow)}}
        .mo-box img{{max-width:200px;border-radius:8px;border:3px solid var(--border);margin:12px 0}}
        .mo-close{{position:absolute;top:12px;right:12px;background:var(--surface2);
            border:1px solid var(--border);color:var(--text3);width:28px;height:28px;
            border-radius:6px;cursor:pointer;display:flex;align-items:center;justify-content:center;font-size:14px}}
        .mo-title{{font-size:12px;font-weight:700;color:var(--gold);letter-spacing:1px;margin-bottom:4px}}

        /* Toast */
        .toast{{position:fixed;bottom:20px;left:50%;transform:translateX(-50%) translateY(16px);
            background:var(--bg2);color:var(--gold);border:1px solid var(--border2);
            border-radius:10px;padding:10px 18px;font-size:13px;font-weight:600;
            opacity:0;transition:all .3s;z-index:999;backdrop-filter:blur(20px);
            box-shadow:var(--gold-glow)}}
        .toast.show{{opacity:1;transform:translateX(-50%) translateY(0)}}

        /* footer links */
        .footer-links{{display:flex;justify-content:center;gap:16px;padding:20px 0 10px}}
        .footer-link{{display:flex;align-items:center;gap:5px;color:var(--text3);
            font-size:11px;font-weight:600;text-decoration:none;transition:color .2s}}
        .footer-link:hover{{color:var(--gold)}}

        .ring-card,.qr-card,.configs-card{{border-color:transparent;
  background:
    radial-gradient(ellipse 78% 72% at 0% 0%,rgba(var(--mint),.095),transparent 85%) padding-box,
    radial-gradient(ellipse 82% 76% at 100% 100%,rgba(var(--violet),.16),transparent 85%) padding-box,
    linear-gradient(150deg,#131316,#0e0e12 62%) padding-box,
    linear-gradient(145deg,#316457,#29292f 29%,#24242b 67%,#533977) border-box;
  box-shadow:0 22px 68px #0008,inset 0 1px 0 #ffffff05;

        }}
        .usage-inner-box:first-child .usage-inner-title{{color:#80ebcb}}
        .usage-inner-box:last-child .usage-inner-title{{color:#d3b4ff}}
        .copy-sub-btn{{background:#f4f4f6;color:#101014;box-shadow:none}}
        .copy-sub-btn:hover{{background:white;box-shadow:0 3px 14px #ab8fff1f}}
        .mo-box{{background:#15141c}}
        .mo-box button[onclick="downloadQR()"]{{background:#c9a8ff!important}}
    </style>
</head>
<body>
<div class="bg-glow"></div>
<div class="grid-bg"></div>
<div class="starfield" id="starfield"></div>
<div class="shooting-stars"><span class="star"></span><span class="star"></span><span class="star"></span><span class="star"></span><span class="star"></span></div>
<div class="blue-orb orb-1"></div>
<div class="blue-orb orb-2"></div>
<div class="blue-orb orb-3"></div>
<div class="blue-orb orb-4"></div>
<div class="toast" id="toast"></div>

<div class="container">

    <!-- Header -->
    <div class="header">
        <div class="header-logo">
            <span class="header-title">エムエムディー</span>
        </div>
        <div class="header-sub">{link['label']} · وضعیت اتصال</div>
    </div>

    <!-- Usage & Time Card -->
    <div class="ring-card">
        <!-- حجم مصرفی -->
        <div class="usage-inner-box">
            <div class="usage-inner-head">
                <span class="usage-inner-title">حجم مصرفی</span>
 
            </div>
            <div class="usage-inner-val">
                <span class="usage-num">{_fmt_bytes(used) if used > 0 else '0 MB'}</span>
                <span class="usage-sep">/</span>
                <span class="usage-lim">{_fmt_bytes(limit) if limit > 0 else 'نامحدود'}</span>
            </div>
            <div class="usage-bar">
                <div class="usage-bar-fill" style="width:{min(pct, 100):.1f}%;background:linear-gradient(90deg,{'#22c55e,#4ade80' if pct < 70 else ('#facc15,#fde047' if pct < 90 else '#ef4444,#f87171')});box-shadow:0 0 4px {'#22c55e' if pct < 70 else ('#facc15' if pct < 90 else '#ef4444')},0 0 10px {'#22c55e' if pct < 70 else ('#facc15' if pct < 90 else '#ef4444')},0 0 20px {'#22c55e' if pct < 70 else ('#facc15' if pct < 90 else '#ef4444')}99,0 0 35px {'#22c55e' if pct < 70 else ('#facc15' if pct < 90 else '#ef4444')}55"></div>
            </div>
            <div class="usage-inner-foot">
                <span>{rem_str if limit > 0 else 'نامحدود'}</span>
                <span>{_fmt_bytes(limit) if limit > 0 else 'نامحدود'}</span>
            </div>
        </div>

        <!-- زمان باقی‌مانده -->
        <div class="usage-inner-box">
            <div class="usage-inner-head">
                <span class="usage-inner-title">زمان باقی‌مانده</span>
  
            </div>
            <div class="usage-inner-val">
                <span class="usage-num">{expiry_str if expiry_str != '∞' else 'نامحدود'}</span>
            </div>
            <div class="usage-bar">
                <div class="usage-bar-fill usage-bar-time" style="width:{_expiry_pct(secs_left,_valid_days(link)):.1f}%"></div>
            </div>
            <div class="usage-inner-foot">
                <span>{expiry_date_str if expiry_date_str else 'نامحدود'}</span>
                <span>{'منقضی شده' if secs_left == 0 else ('نامحدود' if secs_left is None else 'فعال')}</span>
            </div>
        </div>
    </div>

    <!-- Subscription Links Card -->
    <div class="qr-card">
        <!-- باکس اول: لینک اشتراک اصلی -->
        <div class="sub-link-row">
            <div class="flags-display">{flags_html}</div>
            <button class="copy-sub-btn" onclick="copyAllConfigs()">
                <svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.5"><rect x="9" y="9" width="13" height="13" rx="2"/><path d="M5 15H4a2 2 0 01-2-2V4a2 2 0 012-2h9a2 2 0 012 2v1"/></svg>
                کپی همه کانفیگ‌ها
            </button>
        </div>

        <!-- باکس دوم: لینک اشتراک (تکراری - بعداً عوض می‌شه) -->
        <div class="sub-link-row">
            <div class="sub-link-display" onclick="copySub()">{get_domain()}/sub/{uid}</div>
            <button class="copy-sub-btn" onclick="copySub()">
                <svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.5"><rect x="9" y="9" width="13" height="13" rx="2"/><path d="M5 15H4a2 2 0 01-2-2V4a2 2 0 012-2h9a2 2 0 012 2v1"/></svg>
                کپی لینک اشتراک
            </button>
        </div>
    </div>

    <!-- Easy Import Section -->
    <div class="section-label">نصب برنامه</div>
    <div class="platform-chips" id="platform-chips">
        <div class="chip" onclick="setPlatform('Android',this)"><svg width="15" height="15" viewBox="0 0 24 24" fill="currentColor" fill-rule="evenodd" style="vertical-align:-2px;margin-right:3px"><path d="M7.2 8h9.6a5 5 0 0 0-2-3.5l1-1.7a.35.35 0 0 0-.6-.35l-1.05 1.8A5.6 5.6 0 0 0 12 3.7c-.78 0-1.5.15-2.15.4L8.8 2.3a.35.35 0 0 0-.6.35l1 1.7A5 5 0 0 0 7.2 8zm2.55-1.6a.8.8 0 1 1 0-1.6.8.8 0 0 1 0 1.6zm4.5 0a.8.8 0 1 1 0-1.6.8.8 0 0 1 0 1.6zM6.5 9.2h11v8.3a1 1 0 0 1-1 1h-1.2v2.8a1.3 1.3 0 0 1-2.6 0v-2.8h-1.4v2.8a1.3 1.3 0 0 1-2.6 0v-2.8H7.5a1 1 0 0 1-1-1V9.2zM4 9.2a1.3 1.3 0 0 1 1.3 1.3v4.8a1.3 1.3 0 0 1-2.6 0v-4.8A1.3 1.3 0 0 1 4 9.2zm16 0a1.3 1.3 0 0 1 1.3 1.3v4.8a1.3 1.3 0 0 1-2.6 0v-4.8A1.3 1.3 0 0 1 20 9.2z"/></svg> Android</div>
        <div class="chip" onclick="setPlatform('iOS',this)"><svg width="12" height="15" viewBox="0 0 384 512" fill="currentColor" style="vertical-align:-2px;margin-right:3px"><path d="M318.7 268.7c-.2-36.7 16.4-64.4 50-84.8-18.8-26.9-47.2-41.7-84.7-44.6-35.5-2.8-74.3 20.7-88.5 20.7-15 0-49.4-19.7-76.4-19.7C63.3 141.2 4 184.8 4 273.5q0 39.3 14.4 81.2c12.8 36.7 59 126.7 107.2 125.2 25.2-.6 43-17.9 75.8-17.9 31.8 0 48.3 17.9 76.4 17.9 48.6-.7 90.4-82.5 102.6-119.3-65.2-30.7-61.7-90-61.7-91.9zm-56.6-164.2c27.3-32.4 24.8-61.9 24-72.5-24.1 1.4-52 16.4-67.9 34.9-17.5 19.8-27.8 44.3-25.6 71.9 26.1 2 49.9-11.4 69.5-34.3z"/></svg> iOS</div>
        <div class="chip" onclick="setPlatform('Windows',this)"><svg width="14" height="14" viewBox="0 0 448 512" fill="currentColor" style="vertical-align:-2px;margin-right:3px"><path d="M0 93.7l183.6-25.3v177.4H0V93.7zm0 324.6l183.6 25.3V268.4H0v149.9zm203.8 28L448 480V268.4H203.8v177.9zm0-380.6v180.1H448V32L203.8 65.7z"/></svg> Windows</div>
</div>

    <div id="apps-container" class="apps-grid"></div>

    <!-- Configs -->
    <div class="configs-card">
        <div class="configs-header">
            <div class="configs-title">کانفیگ‌ها</div>
            <div class="configs-count" id="configs-count">0 configs</div>
        </div>
        <div role="note" dir="rtl" style="border:1px solid #53deb445;background:#45e7ba0d;color:#81efd2;font-size:13px;font-weight:600;line-height:1.9;text-align:center;padding:11px 8px;border-radius:11px;margin:0 0 10px">{_SUB_NOTICE}</div>
        <div id="config-list"></div>
    </div>



</div>

<!-- QR Modal -->
<div class="mo" id="qr-modal" onclick="if(event.target===this)this.classList.remove('show')">
    <div class="mo-box">
        <button class="mo-close" onclick="document.getElementById('qr-modal').classList.remove('show')">✕</button>
        <div class="mo-title">QR CODE</div>
        <img id="qr-modal-img" src="" alt="QR">
        <div id="qr-modal-name" style="font-size:11px;color:rgba(255,255,255,0.4);margin-bottom:8px"></div>
        <button onclick="downloadQR()" style="width:100%;padding:10px;border-radius:8px;background:linear-gradient(135deg,#3b82f6,#60a5fa);border:none;color:#000;font-weight:700;font-size:13px;cursor:pointer;font-family:inherit">Download QR</button>
    </div>
</div>

<script>
    const configs = {configs_json};
    const subUrl = "https://{get_domain()}/sub/{uid}";
    (function(){{
        var sf=document.getElementById('starfield');
        if(!sf)return;
        var n=window.innerWidth<600?70:130;
        var h='';
        for(var i=0;i<n;i++){{
            var sz=(Math.random()*2.5+1).toFixed(2);
            h+='<span class="s" style="width:'+sz+'px;height:'+sz+'px;top:'+(Math.random()*100).toFixed(2)+'%;left:'+(Math.random()*100).toFixed(2)+'%;animation-duration:'+(Math.random()*3+1.8).toFixed(2)+'s;animation-delay:'+(Math.random()*4).toFixed(2)+'s;opacity:'+(Math.random()*0.5+0.3).toFixed(2)+'"></span>';
        }}
        sf.innerHTML=h;
    }})();
    // Hiddify's own URL Scheme spec is: hiddify://import/<sublink>#<name>
    // The #name fragment is what Hiddify shows as the profile name before
    // it even fetches the sublink, and is used as a fallback if the
    // content's own #profile-title header is missing or fails to parse.
    const hiddifyProfileName = encodeURIComponent("エムエムディー-{link['label']}");
    const hiddifyImportUrl = "hiddify://import/" + subUrl + "#" + hiddifyProfileName;

    // Returns URL to the PNG icon for the given app name.
    // Falls back to SVG initials if the PNG file does not exist.
    function appIcon(name, bg) {{
        const encoded = encodeURIComponent(name) + '.png';
        return '/client/' + encoded;
    }}

    function appIconFallback(name, bg) {{
        const initials = name.replace(/[^A-Za-z0-9 ]/g,'').trim().split(/\\s+/).map(w => w[0]).join('').substring(0,2).toUpperCase();
        const svg = `<svg xmlns="http://www.w3.org/2000/svg" width="72" height="72">`
            + `<rect width="72" height="72" rx="18" fill="${{bg}}"/>`
            + `<text x="36" y="47" font-family="Arial,Helvetica,sans-serif" font-size="26" font-weight="700" fill="#fff" text-anchor="middle">${{initials}}</text>`
            + `</svg>`;
        return 'data:image/svg+xml;utf8,' + encodeURIComponent(svg);
    }}

    const APPS = {{
        Android: [
            {{name:"Hiddify", color:"#2F6FED", action:"Tap to open", url:hiddifyImportUrl, downloadUrl:"https://play.google.com/store/apps/details?id=app.hiddify.com"}},
            {{name:"v2rayNG", color:"#16A34A", action:"Tap to open", url:"v2rayng://install-sub?url=" + encodeURIComponent(subUrl), downloadUrl:"https://github.com/2dust/v2rayNG/releases/download/2.2.6/v2rayNG_2.2.6-fdroid_arm64-v8a.apk"}},
            {{name:"V2Box", color:"#F97316", action:"Tap to open", url:"v2box://install-sub?url=" + encodeURIComponent(subUrl), downloadUrl:"https://play.google.com/store/apps/details?id=dev.hexasoftware.v2box"}},
            {{name:"Happ", color:"#7C3AED", action:"Tap to open", url:"happ://add/" + encodeURIComponent(subUrl), downloadUrl:"https://play.google.com/store/apps/details?id=com.happproxy"}},
            {{name:"NPV Tunnel", color:"#475569", action:"Tap to open", url:"npvtunnel://install-sub?url=" + encodeURIComponent(subUrl), downloadUrl:"https://play.google.com/store/apps/details?id=com.napsternetlabs.napsternetv"}},
        ],
        iOS: [
            {{name:"Hiddify", color:"#2F6FED", action:"Tap to open", url:hiddifyImportUrl, downloadUrl:"https://apps.apple.com/us/app/hiddify-proxy-vpn/id6596777532"}},
            {{name:"Happ", color:"#7C3AED", action:"Tap to open", url:"happ://add/" + encodeURIComponent(subUrl), downloadUrl:"https://apps.apple.com/us/app/happ-proxy-utility/id6504287215"}},
        ],
        Windows: [
            {{name:"Hiddify", color:"#2F6FED", action:"Tap to open", url:hiddifyImportUrl, downloadUrl:"https://github.com/hiddify/hiddify-app/releases"}},
            {{name:"v2rayN", color:"#16A34A", action:"Tap to copy link", url:null, downloadUrl:"https://en.v2rayn.org/download/"}},
        ],
    }};

    let currentPlatform = null;

    function setPlatform(p, el) {{
        const grid = document.getElementById('apps-container');
        // اگه روی همون چیپ کلیک شد، بسته شو
        if(currentPlatform === p && el && el.classList.contains('active')) {{
            el.classList.remove('active');
            currentPlatform = null;
            grid.classList.remove('show');
            return;
        }}
        currentPlatform = p;
        document.querySelectorAll('.chip').forEach(c => c.classList.remove('active'));
        if(el) el.classList.add('active');
        renderApps();
        grid.classList.add('show');
    }}

    function renderApps() {{
        const apps = APPS[currentPlatform] || [];
        const container = document.getElementById('apps-container');
        container.innerHTML = apps.map(a => `
            <div class="app-card">
                <div class="app-card-head" onclick="openApp('${{a.url || ''}}', '${{a.name}}', '${{a.fallbackUrl || ''}}')">
                    <img src="${{appIcon(a.name, a.color)}}" alt="app"
                        onerror="this.onerror=null;this.src=appIconFallback('${{a.name}}','${{a.color}}')"
                        style="width:36px;height:36px;border-radius:8px;display:block">
                    <div class="app-name">${{a.name}}</div>
                </div>
                <div class="app-card-actions">
                    ${{a.downloadUrl ? `<a class="app-btn app-btn-dl" href="${{a.downloadUrl}}" target="_blank" onclick="event.stopPropagation()">⬇️ دانلود</a>` : ''}}
                    <button class="app-btn app-btn-connect" onclick="event.stopPropagation();openApp('${{a.url || ''}}', '${{a.name}}', '${{a.fallbackUrl || ''}}')">🔗 اتصال</button>
                </div>
            </div>
        `).join('');
    }}

    // Tries to open an app via custom URL scheme. If the app doesn't take over
    // the page within a short window (meaning it isn't installed or the scheme
    // didn't register), tries a fallback scheme, and if that also fails,
    // copies the subscription link so the user can paste it manually.
    function tryOpenScheme(url, onFail) {{
        let didHide = false;
        const onVisibilityChange = () => {{ if (document.hidden) didHide = true; }};
        document.addEventListener('visibilitychange', onVisibilityChange);
        window.addEventListener('blur', onVisibilityChange, {{ once: true }});

        window.location.href = url;

        setTimeout(() => {{
            document.removeEventListener('visibilitychange', onVisibilityChange);
            if (!didHide) {{
                onFail();
            }}
        }}, 1500);
    }}

    function fallbackCopy(text) {{
        try {{
            var ta = document.createElement('textarea');
            ta.value = text; ta.style.position = 'fixed'; ta.style.left = '-9999px';
            document.body.appendChild(ta); ta.focus(); ta.select();
            document.execCommand('copy'); document.body.removeChild(ta);
        }} catch (e) {{}}
    }}
    function safeCopy(text) {{
        try {{
            if (navigator.clipboard && window.isSecureContext) {{
                navigator.clipboard.writeText(text).catch(() => fallbackCopy(text));
                return;
            }}
        }} catch (e) {{}}
        fallbackCopy(text);
    }}
    function openApp(url, name, fallbackUrl) {{
        if(!url) {{
            safeCopy(subUrl);
            showToast('لینک اشتراک کپی شد - ' + name + ' را باز کن و لینک را در آن پیست کن');
            return;
        }}

        safeCopy(subUrl);
        showToast('در حال باز کردن ' + name + ' - اگر خودکار اضافه نشد، لینک کپی شده؛ داخل اپ پیستش کن');

        tryOpenScheme(url, () => {{
            if (fallbackUrl) {{
                tryOpenScheme(fallbackUrl, () => {{
                    safeCopy(subUrl);
                    showToast(name + ' not detected - subscription link copied, paste it inside the app');
                }});
            }} else {{
                safeCopy(subUrl);
                showToast(name + ' not detected - subscription link copied, paste it inside the app');
            }}
        }});
    }}

    // از خودِ رشته‌ی share-link (vless:// یا trojan://) نوع پروتکل/ترابرد/امنیت واقعی رو تشخیص می‌ده
    // استخراج پرچم از اسم کانفیگ (اگه داشته باشه)
    function extractFlag(label) {{
        if(!label) return null;
        const m = label.match(/^([\\uD83C][\\uDDE6-\\uDDFF][\\uD83C][\\uDDE6-\\uDDFF])/);
        return m ? m[0] : null;
    }}

    function configBadge(cfg) {{
        try {{
            const scheme = cfg.split('://')[0].toUpperCase();
            const qIdx = cfg.indexOf('?');
            const hIdx = cfg.indexOf('#');
            const query = cfg.substring(qIdx + 1, hIdx === -1 ? undefined : hIdx);
            const params = new URLSearchParams(query);
            const type = (params.get('type') || 'ws').toLowerCase();
            const mode = (params.get('mode') || '').toLowerCase();
            const security = (params.get('security') || '').toLowerCase();
            let transportLabel = type === 'xhttp' ? ('XHTTP' + (mode ? ' (' + mode + ')' : '')) : type.toUpperCase();
            let secLabel = security === 'tls' ? 'TLS' : (security ? security.toUpperCase() : '');
            return [scheme, transportLabel, secLabel].filter(Boolean).join(' · ');
        }} catch (e) {{
            return 'VLESS · WS · TLS';
        }}
    }}

    // Render configs
    function subRemark(i) {{
        let raw=configs[i].split('#').slice(1).join('#');
        try {{raw=decodeURIComponent(raw)}}catch{{}}
        return raw||'Config '+(i+1);
    }}
    function renderConfigs() {{
        const list = document.getElementById('config-list');
        document.getElementById('configs-count').textContent = configs.length + ' کانفیگ';
        list.innerHTML = configs.map((cfg, i) => {{
            const cf=i>={shared_start};
            const remark=subRemark(i);
            const safe=x=>String(x).replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;');
            return `
                <div class="config-item" ${{cf?'style="border:1px solid #ff95283d;background:#fa8b110a"':''}}>
                    <div class="config-icon" ${{cf?'style="background:#ff871619"':''}}>${{cf?'<svg viewBox="0 0 48 26" width="25" height="22" aria-label="Cloudflare" role="img"><path fill="#ff8516" d="M1 24a8 8 0 0 1 8-9 6 6 0 0 1 9-6A12 12 0 0 1 40 16l-6 8Z"/><path fill="#ffb139" d="M31 24l4-8a7 7 0 0 1 12 8Z"/><path fill="white" d="M10 19l18-1 4-4-2 5 9 1-10 1-3 3 1-4Z"/></svg>':safe(extractFlag(remark)||'🌐')}}</div>
                    <div class="config-info">
                        <div class="config-name" dir="auto" ${{cf?'style="color:#ffa948"':''}}>${{safe(remark)}}</div>
                        <div class="config-type">${{safe(configBadge(cfg))}}</div>
                    </div>
                    <div class="config-actions">
                        <button class="btn-copy" onclick="copyConfig(configs[${{i}}])">کپی</button>
                        <button class="btn-qr" onclick="showQR(configs[${{i}}],subRemark(${{i}}))">QR</button>
                    </div>
                </div>
            `;
        }}).join('');
    }}

    function copyAllConfigs() {{
        if(!configs || configs.length === 0) {{
            showToast('کانفیگی برای کپی وجود ندارد');
            return;
        }}
        const allText = configs.join('\\n');
        safeCopy(allText);
        showToast(configs.length + ' کانفیگ کپی شد!');
    }}

    function copySub() {{
        safeCopy(subUrl);
        showToast('لینک اشتراک کپی شد!');
    }}

    function copyConfig(txt) {{
        safeCopy(txt);
        showToast('کانفیگ کپی شد!');
    }}

    {_SHARED_QR}
    function showQR(txt, name) {{
        try {{document.getElementById('qr-modal-img').src=qrPNG(txt)}}catch{{showToast('لینک را کپی کن، برای QR طولانی است');return}}
        document.getElementById('qr-modal-name').textContent = name || '';
        document.getElementById('qr-modal').classList.add('show');
    }}

    function downloadQR() {{
        const a = document.createElement('a');
        a.href = document.getElementById('qr-modal-img').src;
        a.download = 'エムエムディー-config-qr.png';
        a.click();
    }}

    // Extracts host:port from a vless:// config link
    function parseHostPort(cfg) {{
        const m = cfg.match(/@([^:/?#]+):(\\d+)/);
        return m ? {{host: m[1], port: m[2]}} : null;
    }}

    // Asks the panel's own server to test connectivity to a config's host,
    // so the ping result reflects the server's real network path (and isn't
    // limited/blocked by the visitor's browser CORS rules).
    async function pingHost(host, port) {{
        try {{
            const r = await fetch('/api/ping-check?host=' + encodeURIComponent(host) + '&port=' + encodeURIComponent(port));
            if (!r.ok) return null;
            const d = await r.json();
            return d.reachable ? d.ms : null;
        }} catch (e) {{
            return null;
        }}
    }}

    async function pingAll() {{
        const btn = document.getElementById('ping-all-btn');
        if (btn) {{ btn.disabled = true; btn.textContent = '⏳ Testing...'; }}
        showToast('Testing ping for all configs...');

        await Promise.all(configs.map(async (cfg, i) => {{
            const badge = document.getElementById('ping-badge-' + i);
            if (badge) {{ badge.textContent = '...'; badge.style.color = 'var(--text3)'; }}
            const hp = parseHostPort(cfg);
            if (!hp) {{
                if (badge) {{ badge.textContent = 'N/A'; badge.style.color = 'var(--text3)'; }}
                return;
            }}
            const ms = await pingHost(hp.host, hp.port);
            if (!badge) return;
            if (ms === null) {{
                badge.textContent = 'Timeout';
                badge.style.color = 'var(--red)';
            }} else {{
                badge.textContent = ms + ' ms';
                badge.style.color = ms < 150 ? 'var(--green)' : ms < 400 ? 'var(--yellow)' : 'var(--red)';
            }}
        }}));

        if (btn) {{ btn.disabled = false; btn.textContent = '⚡ تست پینگ همه'; }}
        showToast('Ping test complete');
    }}

    function showToast(msg) {{
        const t = document.getElementById('toast');
        t.textContent = msg;
        t.className = 'toast show';
        clearTimeout(t._t);
        t._t = setTimeout(() => t.className = 'toast', 2500);
    }}

    renderConfigs();
</script>
</body>
</html>"""
    return html


async def generate_subscription_content(link: dict, uid: str, addresses: list[str]) -> str:
    used = await get_total_usage(uid)
    limit = link["limit_bytes"]
    expires_at_str = link.get("expires_at")
    usage_str = f"{_fmt_bytes(used)} / ∞" if limit == 0 else f"{_fmt_bytes(used)} / {_fmt_bytes(limit)}"
    secs_left = seconds_until_expiry(expires_at_str)
    if secs_left is None:
        expiry_str = "∞"
    elif secs_left == 0:
        expiry_str = "Expired"
    else:
        expiry_str = f"{secs_left // 86400} Days Left"
    
    links_out = links_for_all_variants(link, uid)
    for addr in ([] if _selected_domain() else addresses):
        links_out.extend(links_for_all_variants(link, uid, address=addr))

    external = (link.get("external_config") or "").strip()
    if external:
        for line in external.split("\n"):
            line = line.strip()
            if line and (line.startswith("vless://") or line.startswith("trojan://")):
                links_out.append(line)

    return "\n".join(links_out)

def generate_singbox_config(link: dict, uid: str, addresses: list[str]) -> str:
    """Hiddify's engine is sing-box, so give it sing-box's own native
    outbound JSON instead of the generic base64 vless list - removes any
    dependency on Hiddify's vless://-URL parser entirely."""
    chosen=_selected_domain()
    domain=chosen or get_domain()
    if chosen:addresses=[]

    def _vless_outbound(tag: str, server: str, port: int = DEFAULT_PORT) -> dict:
        return {
            "type": "vless",
            "tag": tag,
            "server": server,
            "server_port": port,
            "uuid": uid,
            "flow": "",
            "tls": {
                "enabled": True,
                "server_name": domain,
                "utls": {"enabled": True, "fingerprint": "chrome"},
            },
            "transport": {
                "type": "ws",
                "path": f"/ws/vless/{uid}?ed=2048",
                "headers": {"Host": domain},
            },
        }

    tags = [f"{link['label']}"]
    outbounds = [_vless_outbound(tags[0], domain)]
    for i, addr in enumerate(addresses):
        tag = f"エムエムディー-{link['label']}-IP{i+1}"
        tags.append(tag)
        outbounds.append(_vless_outbound(tag, addr))

    outbounds.append({"type": "direct", "tag": "direct"})
    outbounds.append({"type": "block", "tag": "block"})
    outbounds.append({
        "type": "selector",
        "tag": "proxy",
        "outbounds": tags + ["direct"],
        "default": tags[0],
    })

    config = {
        "log": {"level": "warn"},
        "dns": {"servers": [{"tag": "dns-remote", "address": "https://1.1.1.1/dns-query"}]},
        "outbounds": outbounds,
        "route": {"final": "proxy", "auto_detect_interface": True},
    }
    return json.dumps(config, ensure_ascii=False, indent=2)

def _build_clash_proxy_from_vless(vless_url: str, slot: int, node: dict) -> str | None:
    """یه vless:// link رو به فرمت YAML Clash تبدیل می‌کنه."""
    try:
        import urllib.parse as _up
        line = vless_url.strip()
        if not line.startswith("vless://"):
            return None

        body = line[8:]
        if "#" in body:
            body, remark = body.split("#", 1)
            remark = _up.unquote(remark)
        else:
            remark = f"{node.get('name', 'Node')}-{slot}"

        if "?" in body:
            body, query = body.split("?", 1)
        else:
            query = ""

        if "@" in body:
            cred, addr = body.split("@", 1)
        else:
            cred, addr = "", body

        if ":" in addr:
            host, port = addr.rsplit(":", 1)
        else:
            host, port = addr, "443"

        params = dict(_up.parse_qsl(query))
        if params.get("type","ws")!="ws":
            return None
        sni = params.get("sni", params.get("host", host))
        fp = params.get("fp", "chrome")
        ws_path = params.get("path", "/")
        host_hdr = params.get("host", host)

        # نام نمایشی (پرچم دار)
        flag = node.get("flag", "🌐")
        proxy_name = f"{flag} {remark}"

        return (
            f'  - name: "{proxy_name}"\n'
            f'    type: vless\n'
            f'    server: {host}\n'
            f'    port: {port}\n'
            f'    uuid: {cred}\n'
            f'    udp: false\n'
            f'    tls: true\n'
            f'    skip-cert-verify: false\n'
            f'    servername: {sni}\n'
            f'    client-fingerprint: {fp}\n'
            f'    network: ws\n'
            f'    ws-opts:\n'
            f'      path: {ws_path}\n'
            f'      headers:\n'
            f'        Host: {host_hdr}\n'
        )
    except Exception as e:
        logger.warning(f"[CLASH] Failed to build proxy from vless: {e}")
        return None


def _append_proxies_to_clash(clash_yaml: str, new_proxies: list[str]) -> str:
    """کانفیگ‌های جدید رو به Clash YAML اضافه می‌کنه."""
    try:
        lines = clash_yaml.split("\n")

        # پیدا کردن محل proxies:
        proxies_idx = None
        for i, line in enumerate(lines):
            if line.strip() == "proxies:":
                proxies_idx = i
                break

        if proxies_idx is None:
            logger.warning("[CLASH] Could not find 'proxies:' in clash yaml")
            return clash_yaml

        # اضافه کردن proxies جدید بعد از proxies:
        insert_at = proxies_idx + 1
        lines = lines[:insert_at] + new_proxies + lines[insert_at:]

        # استخراج اسم‌های جدید
        new_names = []
        for p in new_proxies:
            for line in p.split("\n"):
                if line.strip().startswith("- name:"):
                    name = line.split(":", 1)[1].strip().strip('"').strip("'")
                    new_names.append(name)
                    break

        # اضافه کردن به Proxy Group ها (Proxy و Auto)
        new_yaml = "\n".join(lines)
        
        # اضافه کردن هر اسم به گروه Proxy
        import re
        def add_to_group(match):
            group_content = match.group(0)
            for name in new_names:
                # چک کن اگه اسم قبلاً هست، دوباره اضافه نکن
                if f'"{name}"' not in group_content and f"'{name}'" not in group_content:
                    group_content = group_content + f'      - "{name}"\n'
            return group_content
        
        # Pattern: proxies:\n (چند تا خط با - "xxx"\n) تا خط بعدی که خالی یا ست
        pattern = r'(    proxies:\n(?:      - "[^"]+"\n)*)'
        new_yaml = re.sub(pattern, add_to_group, new_yaml)

        return new_yaml
    except Exception as e:
        logger.warning(f"[CLASH] Failed to append proxies: {e}")
        return clash_yaml


async def generate_clash_config(link: dict, uid: str, addresses: list[str]) -> str:
    chosen=_selected_domain()
    domain=chosen or get_domain()
    if chosen:addresses=[]
    used = await get_total_usage(uid)
    limit = link["limit_bytes"]
    expires_at_str = link.get("expires_at")
    usage_str = f"{_fmt_bytes(used)} / ∞" if limit == 0 else f"{_fmt_bytes(used)} / {_fmt_bytes(limit)}"
    secs_left = seconds_until_expiry(expires_at_str)
    if secs_left is None:
        expiry_str = "∞"
    elif secs_left == 0:
        expiry_str = "Expired"
    else:
        expiry_str = f"{secs_left // 86400} Days Left"

    variants = sanitize_variants(link.get("variants"))

    def _proxy_entry(auth: str, fp: str, name: str, server: str, port: int = DEFAULT_PORT) -> str:
        cred_line = f'    uuid: {uid}\n' if auth == "vless" else f'    password: {uid}\n'
        return (
            f'  - name: "{name}"\n'
            f'    type: {auth}\n'
            f'    server: {server}\n'
            f'    port: {port}\n'
            f'{cred_line}'
            f'    udp: false\n'
            f'    tls: true\n'
            f'    skip-cert-verify: false\n'
            f'    servername: {domain}\n'
            f'    client-fingerprint: {fp}\n'
            f'    network: ws\n'
            f'    ws-opts:\n'
            f'      path: /ws/{auth}/{uid}\n'
            f'      headers:\n'
            f'        Host: {domain}\n'
        )

    # فقط auth هایی که فعالن و ترابردشون ws هست رو کلش می‌سازیم (محدودیت خودِ این export)
    active_auths = [a for a in AUTH_TYPES if variants[a]["enabled"] and variants[a]["transport"] == "ws"]

    proxies = []
    proxy_name_list = []
    for auth in active_auths:
        fp = variants[auth]["fingerprint"]
        suffix = "" if len(active_auths) == 1 else f"-{auth.upper()}"
        name0 = f"{link['label']}{suffix}"
        proxies.append(_proxy_entry(auth, fp, name0, domain))
        proxy_name_list.append(name0)
        for i, addr in enumerate(addresses):
            name_i = f"{link['label']}{suffix}-IP{i+1}"
            proxies.append(_proxy_entry(auth, fp, name_i, addr))
            proxy_name_list.append(name_i)

      # اضافه کردن کانفیگ‌های خارجی (vless://)
    common_urls={x.partition('#')[0] for x in shared_configs()}
    external = (link.get("external_config") or "").strip()
    if external:
        import urllib.parse as _up
        for line in external.split("\n"):
            line = line.strip()
            if not line or line.partition('#')[0] in common_urls:
                continue
            if line.startswith("vless://"):
                try:
                    # parse vless://uuid@host:port?query#remark
                    body = line[8:]
                    if "#" in body:
                        body, remark = body.split("#", 1)
                        remark = _up.unquote(remark)
                    else:
                        remark = "External"
                    if "?" in body:
                        body, query = body.split("?", 1)
                    else:
                        query = ""
                    if "@" in body:
                        cred, addr = body.split("@", 1)
                    else:
                        cred, addr = "", body
                    if ":" in addr:
                        host, port = addr.rsplit(":", 1)
                    else:
                        host, port = addr, "443"
                    params = dict(_up.parse_qsl(query))
                    if params.get("type","ws")!="ws":
                        continue
                    sni = params.get("sni", params.get("host", host))
                    fp = params.get("fp", "chrome")
                    ws_path = params.get("path", "/")
                    host_hdr = params.get("host", host)
                    ext_yaml = (
                        f'  - name: "{remark}"\n'
                        f'    type: vless\n'
                        f'    server: {host}\n'
                        f'    port: {port}\n'
                        f'    uuid: {cred}\n'
                        f'    udp: true\n'
                        f'    tls: true\n'
                        f'    skip-cert-verify: false\n'
                        f'    servername: {sni}\n'
                        f'    client-fingerprint: {fp}\n'
                        f'    network: ws\n'
                        f'    ws-opts:\n'
                        f'      path: {ws_path}\n'
                        f'      headers:\n'
                        f'        Host: {host_hdr}\n'
                    )
                    proxies.append(ext_yaml)
                    proxy_name_list.append(remark)
                except Exception as e:
                    logger.warning(f"Failed to parse external config for Clash: {e}")
    # Manual selector only. Never include the placeholder in Auto / url-test.
    if proxies and _SUB_NOTICE not in proxy_name_list:
        proxies.append(f'  - name: "{_SUB_NOTICE}"\n'
                       f'    type: vless\n    server: {_SUB_NOTICE_HOST}\n'
                       f'    port: 443\n    uuid: {_SUB_NOTICE_ID}\n'
                       '    network: tcp\n    tls: false\n')
        notice_selector=f'      - "{_SUB_NOTICE}"\n'
    else:
        notice_selector=''
    proxies_yaml = "\n".join(proxies)
    proxy_names = "\n".join(f'      - "{p}"' for p in proxy_name_list)

    return (
        f"# エムエムディー Panel - {link['label']}\n"
        f"# {usage_str} | {expiry_str}\n"
        f"port: 7890\n"
        f"socks-port: 7891\n"
        f"mode: rule\n"
        f"log-level: info\n"
        f"external-controller: 127.0.0.1:9090\n"
        f"ipv6: true\n"
        f"allow-lan: false\n"
        f"find-process-mode: strict\n"
        f"\n"
        f"proxies:\n"
        f"{proxies_yaml}\n"
        f"\n"
        f"proxy-groups:\n"
        f'  - name: Proxy\n'
        f'    type: select\n'
        f'    proxies:\n'
        f'{proxy_names}\n'
        f'{notice_selector}'
        f'  - name: Auto\n'
        f'    type: url-test\n'
        f'    url: http://www.gstatic.com/generate_204\n'
        f'    interval: 300\n'
        f'    tolerance: 50\n'
        f'    proxies:\n'
        f'{proxy_names}\n'
        f"\n"
        f"rules:\n"
        f"  - DOMAIN-SUFFIX,google.com,Proxy\n"
        f"  - DOMAIN-SUFFIX,youtube.com,Proxy\n"
        f"  - DOMAIN-SUFFIX,github.com,Proxy\n"
        f"  - DOMAIN-SUFFIX,telegram.org,Proxy\n"
        f"  - DOMAIN-KEYWORD,netflix,Proxy\n"
        f"  - GEOIP,IR,DIRECT\n"
        f"  - GEOSITE,cn,DIRECT\n"
        f"  - MATCH,Proxy\n"
    )

@app.get("/sub/{uid}")
async def subscription_endpoint(uid: str, request: Request):
    async with LINKS_LOCK:
        link = LINKS.get(uid)
        if link is None:
            raise HTTPException(status_code=404, detail="link not found")
        link = dict(link)
        
    if not link["active"]:
        raise HTTPException(status_code=403, detail="link disabled")
        
    expires_at = parse_expires_at(link.get("expires_at"))
    if expires_at is not None and expires_at < datetime.now(timezone.utc):
        raise HTTPException(status_code=403, detail="link expired")

    async with CUSTOM_ADDRESSES_LOCK:
        addresses = list(CUSTOM_ADDRESSES)

    ua = request.headers.get("user-agent", "").lower()
    accept = request.headers.get("accept", "").lower()

    # Many VPN client apps (Hiddify, NapsternetV, v2rayNG, sing-box front-ends,
    # etc.) use HTTP libraries (Dio/OkHttp/etc.) that sometimes send a
    # browser-like User-Agent and/or a permissive Accept header for
    # compatibility with CDNs. If we only check for "mozilla"+"text/html" we
    # misclassify these real clients as browsers and hand them the HTML
    # landing page, which they can't parse ("unable to determine config
    # format"). So known client fingerprints are checked FIRST and always
    # win, regardless of what Accept/UA otherwise look like.
    known_client_markers = [
        "hiddify", "napsternet", "v2rayng", "v2box", "nekoray", "nekobox",
        "sing-box", "singbox", "streisand", "karing", "shadowrocket",
        "quantumult", "surge", "loon", "matsuri", "husi", "clash", "stash",
        "verge", "clashx", "clashmeta", "cfw", "dart", "okhttp",
    ]
    is_known_client = any(x in ua for x in known_client_markers)

    is_browser = (
        not is_known_client
        and any(x in ua for x in ["mozilla", "chrome", "safari", "opera", "edge"])
        and "text/html" in accept
    )

    if is_browser:
        return HTMLResponse(content=await generate_landing_page(link, uid, addresses))

    is_clash = ("hiddify" not in ua) and any(x in ua for x in ["clash", "stash", "verge", "clashx", "clashmeta", "cfw"])

    total_bytes = link["limit_bytes"] if link["limit_bytes"] > 0 else UNLIMITED_QUOTA_BYTES
    expire_ts = 0
    if expires_at is not None:
        expire_ts = int(expires_at.timestamp())

    if is_clash:
        clash_content = await generate_clash_config(link, uid, addresses)

        # ⭐ اضافه کردن کانفیگ‌های نودها به Clash
        node_proxies = [item for uri in shared_configs() if (item:=shared_clash(uri))]
        for node,node_config in await _sub_nodes(uid):
            node_proxy=_build_clash_proxy_from_vless(node_config,node['slot'],node)
            if node_proxy:
                node_proxies.append(node_proxy)

        # اگه Node داشتیم، به Clash config اضافه کن
        if node_proxies:
            clash_content = _append_proxies_to_clash(clash_content, node_proxies)
            logger.info(f"[CLASH] Added {len(node_proxies)} node(s) to clash config")

        headers = {
            "Content-Type": "text/yaml; charset=utf-8",
            "Content-Disposition": 'attachment; filename="clash.yaml"',
            "profile-update-interval": "6",
            "subscription-userinfo": f"upload={await get_total_usage(uid)}; download=0; total={total_bytes}; expire={expire_ts}",
        }
        return Response(content=clash_content, headers=headers)

    # ⭐ کانفیگ مستر
    sub_content = await generate_subscription_content(link, uid, addresses)
    
    # ⭐ کانفیگ‌های نودها (فقط online ها)
    for _,node_config in await _sub_nodes(uid):
        sub_content+="\n"+node_config
    headers = {
        "Content-Type": "text/plain; charset=utf-8",
        "profile-update-interval": "6",
        "profile-title": "base64:" + base64.b64encode(f"エムエムディー-{link['label']}".encode()).decode(),
        "subscription-userinfo": f"upload={await get_total_usage(uid)}; download=0; total={total_bytes}; expire={expire_ts}",
    }

    shared=shared_configs()
    if shared:
        sub_content="\n".join(shared_merge(sub_content.splitlines(),shared))
    # Keep the first real profile first for clients that auto-select it.
    if sub_content.strip() and _SUB_NOTICE_URI not in sub_content.splitlines():
        sub_content=sub_content.rstrip("\n")+"\n"+_SUB_NOTICE_URI
    encoded = base64.b64encode(sub_content.encode()).decode()
    return Response(content=encoded, headers=headers)

RELAY_BUF = 128 * 1024

async def parse_vless_header(first_chunk: bytes):
    if len(first_chunk) < 24:
        raise ValueError("chunk too small")
    pos = 1 + 16
    addon_len = first_chunk[pos]
    pos += 1 + addon_len
    command = first_chunk[pos]
    pos += 1
    port = int.from_bytes(first_chunk[pos:pos + 2], "big")
    pos += 2
    addr_type = first_chunk[pos]
    pos += 1
    if addr_type == 1:
        addr_bytes = first_chunk[pos:pos + 4]
        pos += 4
        address = ".".join(str(b) for b in addr_bytes)
    elif addr_type == 2:
        domain_len = first_chunk[pos]
        pos += 1
        address = first_chunk[pos:pos + domain_len].decode("utf-8", errors="ignore")
        pos += domain_len
    elif addr_type == 3:
        addr_bytes = first_chunk[pos:pos + 16]
        pos += 16
        address = ":".join(f"{addr_bytes[i]:02x}{addr_bytes[i+1]:02x}" for i in range(0, 16, 2))
    else:
        raise ValueError(f"unknown address type: {addr_type}")
    return command, address, port, first_chunk[pos:]

async def parse_trojan_header(first_chunk: bytes):
    """پارس هدر Trojan: hex(SHA224(password))[56] + CRLF + (CMD+ATYP+DST.ADDR+DST.PORT) + CRLF + payload.
    مقدار hash پسورد اعتبارسنجی نمی‌شه چون احراز هویت واقعی همون uid مخفیِ توی
    مسیر URL هست (دقیقاً مثل رفتار فعلیِ پنل برای VLESS)."""
    if len(first_chunk) < 56 + 2 + 1 + 1 + 2 + 2:
        raise ValueError("chunk too small")
    pos = 56
    if first_chunk[pos:pos + 2] != b"\r\n":
        raise ValueError("invalid trojan header (missing CRLF after hash)")
    pos += 2
    command = first_chunk[pos]
    pos += 1
    addr_type = first_chunk[pos]
    pos += 1
    if addr_type == 1:
        addr_bytes = first_chunk[pos:pos + 4]
        pos += 4
        address = ".".join(str(b) for b in addr_bytes)
    elif addr_type == 3:
        domain_len = first_chunk[pos]
        pos += 1
        address = first_chunk[pos:pos + domain_len].decode("utf-8", errors="ignore")
        pos += domain_len
    elif addr_type == 4:
        addr_bytes = first_chunk[pos:pos + 16]
        pos += 16
        address = ":".join(f"{addr_bytes[i]:02x}{addr_bytes[i+1]:02x}" for i in range(0, 16, 2))
    else:
        raise ValueError(f"unknown trojan address type: {addr_type}")
    port = int.from_bytes(first_chunk[pos:pos + 2], "big")
    pos += 2
    if first_chunk[pos:pos + 2] != b"\r\n":
        raise ValueError("invalid trojan header (missing trailing CRLF)")
    pos += 2
    return command, address, port, first_chunk[pos:]

async def parse_proxy_header(auth: str, first_chunk: bytes):
    """بر اساس auth گرفته‌شده از مسیر URL (vless یا trojan)، هدر رو با پارسر درست می‌خونه."""
    if auth == "trojan":
        return await parse_trojan_header(first_chunk)
    return await parse_vless_header(first_chunk)

def response_prefix_for_protocol(auth: str) -> bytes:
    """VLESS یک پاسخ ۲ بایتی (version=0 + no addons) قبل از اولین چانک دیتای برگشتی
    می‌فرسته؛ Trojan چنین چیزی نداره و کاملاً raw pass-through هست."""
    return b"" if auth == "trojan" else b"\x00\x00"

async def check_quota(uid: str, extra_bytes: int) -> bool:
    async with LINKS_LOCK:
        link = LINKS.get(uid)
        if link is None or not link["active"]:
            return False
        expires_at = parse_expires_at(link.get("expires_at"))
        if expires_at is not None and expires_at < datetime.now(timezone.utc):
            return False
        if link["limit_bytes"] == 0:
            return True
        return (link["used_bytes"] + get_cached_node_usage(uid) + extra_bytes) <= link["limit_bytes"]

async def add_usage(uid: str, n: int):
    async with LINKS_LOCK:
        if uid in LINKS:
            LINKS[uid]["used_bytes"] += n

async def check_and_add_usage(uid: str, extra_bytes: int) -> bool:
    """Atomically check quota/expiry/active state and commit usage in a
    single lock acquisition. Doing this as two separate locked calls
    (check_quota then add_usage) let concurrent chunks - e.g. the upload
    and download directions of the same connection racing each other -
    both pass the check before either had committed, which could push a
    link's used_bytes past its limit. It also doubled lock contention on
    every single packet relayed, which was a real throughput bottleneck
    under load. This does both in one step."""
    async with LINKS_LOCK:
        link = LINKS.get(uid)
        if link is None or not link["active"]:
            return False
        expires_at = parse_expires_at(link.get("expires_at"))
        if expires_at is not None and expires_at < datetime.now(timezone.utc):
            return False
        if link["limit_bytes"] != 0:
            total_used = link["used_bytes"] + get_cached_node_usage(uid)
            if (total_used + extra_bytes) > link["limit_bytes"]:
                return False
        link["used_bytes"] += extra_bytes
        return True

async def ws_to_tcp(websocket, writer, conn_id, link_uid):
    try:
        while True:
            msg = await websocket.receive()
            if msg["type"] == "websocket.disconnect":
                break
            data = msg.get("bytes") or (msg.get("text") or "").encode()
            if not data:
                continue
            size = len(data)
            if not await check_and_add_usage(link_uid, size):
                await websocket.close(code=1008, reason="quota exceeded")
                break
            record_dashboard_bytes(size, download=False)
            stats["total_bytes"] += size
            stats["total_requests"] += 1
            async with connections_lock:
                if conn_id in connections:
                    connections[conn_id]["bytes"] += size
                    connections[conn_id]["last_seen"] = time.time()
            now = datetime.now(timezone.utc)
            hourly_traffic[now.strftime("%Y-%m-%d %H:00")] += size
            daily_traffic[now.strftime("%Y-%m-%d")] += size
            try:
                writer.write(data)
                await writer.drain()
                presence.traffic(connections.get(conn_id), size)
            except Exception:
                break
    except WebSocketDisconnect:
        pass
    except Exception:
        pass
    finally:
        try:
            if not writer.is_closing():
                writer.write_eof()
        except Exception:
            pass

async def tcp_to_ws(websocket, reader, conn_id, link_uid, resp_prefix: bytes = b"\x00\x00"):
    first = True
    try:
        while True:
            data = await reader.read(RELAY_BUF)
            if not data:
                break
            size = len(data)
            if not await check_and_add_usage(link_uid, size):
                await websocket.close(code=1008, reason="quota exceeded")
                break
            record_dashboard_bytes(size, download=True)
            stats["total_bytes"] += size
            async with connections_lock:
                if conn_id in connections:
                    connections[conn_id]["bytes"] += size
                    connections[conn_id]["last_seen"] = time.time()
            now = datetime.now(timezone.utc)
            hourly_traffic[now.strftime("%Y-%m-%d %H:00")] += size
            daily_traffic[now.strftime("%Y-%m-%d")] += size
            try:
                await websocket.send_bytes((resp_prefix + data) if (first and resp_prefix) else data)
                presence.traffic(connections.get(conn_id), size)
                first = False
            except Exception:
                break
    except Exception:
        pass

@app.websocket("/ws/{auth}/{uuid}")
async def websocket_tunnel(websocket: WebSocket, auth: str, uuid: str):
    await ensure_default_link()

    if auth not in AUTH_TYPES:
        await websocket.close(code=1008)
        return

    async with LINKS_LOCK:
        link_data = LINKS.get(uuid)
        if link_data is None or not link_data["active"]:
            await websocket.close(code=1008)
            return
        variant = link_data.get("variants", {}).get(auth)
        if not variant or not variant.get("enabled") or variant.get("transport") != "ws":
            await websocket.close(code=1008)
            return
        link_data_copy = dict(link_data)

    expires_at = parse_expires_at(link_data_copy.get("expires_at"))
    if expires_at is not None and expires_at < datetime.now(timezone.utc):
        await websocket.close(code=1008)
        return

    try:
        client_ip = ip_slots.peer_ip(websocket)
        leave_ip = await ip_seats.join(uuid, client_ip, lambda: websocket.close(code=1008))
    except HTTPException:
        await websocket.close(code=1008)
        return

    # Xray/V2Ray clients that request early data (ws ?ed=... in the link)
    # smuggle the first chunk of the VLESS request inside the
    # Sec-WebSocket-Protocol header of the upgrade request itself, so it
    # arrives in the same TCP packet as the handshake instead of a separate
    # round trip after accept(). Echoing the header back keeps the handshake
    # spec-compliant for clients that check it.
    early_data_hdr = websocket.headers.get("sec-websocket-protocol")
    early_data = b""
    if early_data_hdr:
        try:
            padded = early_data_hdr + "=" * (-len(early_data_hdr) % 4)
            early_data = base64.urlsafe_b64decode(padded)
        except Exception:
            early_data = b""
    writer = None
    conn_id = None
    try:
        await websocket.accept(subprotocol=early_data_hdr if early_data_hdr else None)
        if early_data:
            first_chunk = early_data
        else:
            first_msg = await asyncio.wait_for(websocket.receive(), timeout=15.0)
            if first_msg["type"] == "websocket.disconnect":
                return
            first_chunk = first_msg.get("bytes") or (first_msg.get("text") or "").encode()
            if not first_chunk:
                return

        try:
            command, address, port, initial_payload = await parse_proxy_header(auth, first_chunk)
        except ValueError as e:
            logger.warning(f"Invalid proxy header: {e}")
            await websocket.close(code=1008, reason="invalid header")
            return

        conn_id = secrets.token_urlsafe(8)
        async with connections_lock:
            connections[conn_id] = {
                "uuid": uuid, "ip": client_ip,
                "connected_at": datetime.now(timezone.utc).isoformat(),
                "last_seen": time.time(),
                "bytes": 0,
            }
            connection_sockets[conn_id] = websocket
            link_ip_map[uuid].add(client_ip)

        await _log_connection_event("connect", link_data_copy.get("label", uuid), uuid, client_ip)

        size = len(first_chunk)
        if not await check_and_add_usage(uuid, size):
            await websocket.close(code=1008, reason="quota exceeded")
            return
        record_dashboard_bytes(size, download=False)
        stats["total_bytes"] += size
        stats["total_requests"] += 1
        async with connections_lock:
            if conn_id in connections:
                connections[conn_id]["bytes"] += size
        now = datetime.now(timezone.utc)
        hourly_traffic[now.strftime("%Y-%m-%d %H:00")] += size
        daily_traffic[now.strftime("%Y-%m-%d")] += size

        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(address, port), timeout=10.0
        )
        # Disable Nagle's algorithm on the backend TCP socket. Without this,
        # small proxied packets (the common case for interactive/streaming
        # traffic) can sit buffered for up to ~40ms waiting to be coalesced,
        # which is felt as real added latency/slowness on every config.
        try:
            backend_sock = writer.get_extra_info("socket")
            if backend_sock is not None:
                backend_sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        except (OSError, AttributeError):
            pass

        if initial_payload and not await check_and_add_usage(uuid, len(initial_payload)):
            await websocket.close(code=1008, reason="quota exceeded")
            return

        if initial_payload:
            p_size = len(initial_payload)
            stats["total_bytes"] += p_size
            async with connections_lock:
                if conn_id in connections:
                    connections[conn_id]["bytes"] += p_size
            now = datetime.now(timezone.utc)
            hourly_traffic[now.strftime("%Y-%m-%d %H:00")] += p_size
            daily_traffic[now.strftime("%Y-%m-%d")] += p_size
            try:
                writer.write(initial_payload)
                await writer.drain()
                presence.traffic(connections.get(conn_id), p_size)
            except Exception:
                pass

        task_up = asyncio.create_task(ws_to_tcp(websocket, writer, conn_id, uuid))
        task_down = asyncio.create_task(tcp_to_ws(websocket, reader, conn_id, uuid, resp_prefix=response_prefix_for_protocol(auth)))
        done, pending = await asyncio.wait({task_up, task_down}, return_when=asyncio.FIRST_COMPLETED)
        for t in pending:
            t.cancel()
            try:
                await t
            except asyncio.CancelledError:
                pass

    except WebSocketDisconnect:
        pass
    except Exception as exc:
        stats["total_errors"] += 1
        error_logs.append({"error": str(exc), "time": datetime.now(timezone.utc).isoformat()})
        logger.exception("WebSocket error")
        try:
            await websocket.close(code=1011)
        except Exception:
            pass
    finally:
        leave_ip()
        if writer:
            try:
                writer.close()
                await asyncio.wait_for(writer.wait_closed(), 2)
            except Exception:
                pass
        if conn_id:
            async with connections_lock:
                info = connections.pop(conn_id, None)
                connection_sockets.pop(conn_id, None)
                if info:
                    uid = info.get("uuid")
                    ip = info.get("ip")
                    if uid and ip:
                        has_other = any(
                            c.get("uuid") == uid and c.get("ip") == ip
                            for c in connections.values()
                        )
                        if not has_other:
                            if uid in link_ip_map:
                                link_ip_map[uid].discard(ip)
                                if not link_ip_map[uid]:
                                    link_ip_map.pop(uid, None)
            if info:
                try:
                    connected_at = datetime.fromisoformat(info["connected_at"])
                    duration_s = max(0, int((datetime.now(timezone.utc) - connected_at).total_seconds()))
                except Exception:
                    duration_s = 0
                async with LINKS_LOCK:
                    label = LINKS.get(info.get("uuid"), {}).get("label", info.get("uuid", uuid))
                extra = f"duration {duration_s}s, {_fmt_bytes(info.get('bytes', 0))}"
                await _log_connection_event("disconnect", label, info.get("uuid", uuid), info.get("ip", client_ip), extra)

# ══════════════════════════════════════════════════════════════════════════════
# XHTTP transport (packet-up / stream-up) — جدا شده به xhttp_transport.py
# ══════════════════════════════════════════════════════════════════════════════
from xhttp_transport import router as xhttp_router
app.include_router(xhttp_router)
# ═══════════════════════════════════════════════════════════════════════
# Node System — فایل nodes.py رو import کن
# ═══════════════════════════════════════════════════════════════════════
from nodes import (
    init_default_slots,
    get_all_nodes,
    get_node_by_slot,
    update_node,
    clear_node,
    update_node_status,
    test_node_connection,
    test_all_nodes,
    push_user_to_node,
    push_user_to_all_nodes,
    node_health_check_loop,
    DEFAULT_SLOTS,
    delete_user_from_all_nodes,
    sync_user_to_all_nodes,
    reset_usage_on_all_nodes,
    get_config_from_node, 
    report_usage_to_master_loop,
)

# ── HTML Panel (Gold/Neon Theme) ─────────────────────────────────────────
PANEL_HTML = r"""<!DOCTYPE html>
<html lang="en" class="login-scene">
<head>
<meta charset="UTF-8">
<style>
html.login-scene,html.login-scene body{background:#08080b;transition:none}
html.login-scene .bg-fixed,html.login-scene .grid-fixed,html.login-scene .panel-stars{display:none}
#login-page.login-pending .login-box{visibility:hidden}
html.idle-check{background:#08080b}
html.idle-check body,html.login-scene .mo,html.login-scene .toast{visibility:hidden!important}
</style>
<meta name="viewport" content="width=device-width, initial-scale=1.0, maximum-scale=1.0, user-scalable=no">
<title>カラス</title>
<link rel="icon" type="image/svg+xml" sizes="any" href="data:image/svg+xml;base64,PHN2ZyB4bWxucz0iaHR0cDovL3d3dy53My5vcmcvMjAwMC9zdmciIHZpZXdCb3g9IjAgLTEyIDE0NCAxNDQiIHdpZHRoPSIxNDQiIGhlaWdodD0iMTQ0Ij48ZGVmcz48bGluZWFyR3JhZGllbnQgaWQ9ImtyLWVkZ2UiIGdyYWRpZW50VW5pdHM9InVzZXJTcGFjZU9uVXNlIiB4MT0iMzgiIHkxPSIxNyIgeDI9Ijc5IiB5Mj0iMTAyIj48c3RvcCBzdG9wLWNvbG9yPSIjNjRlZmJjIi8+PHN0b3Agb2Zmc2V0PSIuNDMiIHN0b3AtY29sb3I9IiNjYWY4ZWYiLz48c3RvcCBvZmZzZXQ9Ii43NSIgc3RvcC1jb2xvcj0iI2JjOWJmZiIvPjxzdG9wIG9mZnNldD0iMSIgc3RvcC1jb2xvcj0iIzk5NTJlZCIvPjwvbGluZWFyR3JhZGllbnQ+PGxpbmVhckdyYWRpZW50IGlkPSJrci1pbmsiIGdyYWRpZW50VW5pdHM9InVzZXJTcGFjZU9uVXNlIiB4MT0iNDIiIHkxPSIxMCIgeDI9IjY3IiB5Mj0iMTA0Ij48c3RvcCBzdG9wLWNvbG9yPSIjMTk0ODNmIi8+PHN0b3Agb2Zmc2V0PSIuMzMiIHN0b3AtY29sb3I9IiMxMDFiMjIiLz48c3RvcCBvZmZzZXQ9Ii41OSIgc3RvcC1jb2xvcj0iIzBiMGIxMyIvPjxzdG9wIG9mZnNldD0iMSIgc3RvcC1jb2xvcj0iIzI4MTY0MSIvPjwvbGluZWFyR3JhZGllbnQ+PGxpbmVhckdyYWRpZW50IGlkPSJrci1xdWlsbCIgeDE9IjAiIHkxPSIxIiB4Mj0iLjgiIHkyPSIuMiI+PHN0b3Agc3RvcC1jb2xvcj0iI2FmNzRmZiIvPjxzdG9wIG9mZnNldD0iMSIgc3RvcC1jb2xvcj0iIzkyNzFlZCIgc3RvcC1vcGFjaXR5PSIwIi8+PC9saW5lYXJHcmFkaWVudD48L2RlZnM+PHBhdGggZmlsbD0idXJsKCNrci1pbmspIiBzdHJva2U9InVybCgja3ItZWRnZSkiIHN0cm9rZS13aWR0aD0iNSIgc3Ryb2tlLWxpbmVqb2luPSJyb3VuZCIgZD0iTTcgODBDMjAgNjMgMjAgMzkgMzMgMjRDNDkgNSA3NiA0IDk0IDMwQzExNyAzNSAxMzIgNDQgMTM4IDYxUTEyNiA1NSAxMDUgNTdMODggNjBRNzkgNjkgODEgODVMNzQgODBRNzEgOTggNTQgMTEyTDU3IDk0TDM0IDEwNUw0NCA4NEwxNyA5NUwyOSA3MVoiLz48cGF0aCBmaWxsPSIjNmJlZWMzIiBkPSJNMjIgNThRMzYgNSA3MiAxN0M0OCAxNSAzNyAzOCAyMiA1OFoiLz48cGF0aCBmaWxsPSIjNWZiZGFkIiBvcGFjaXR5PSIuNTgiIGQ9Ik0zMCA1OVE0NSAyMyA2NyAyMlE0OCAyOCAzMCA1OVoiLz48cGF0aCBmaWxsPSJ1cmwoI2tyLXF1aWxsKSIgZD0iTTE5IDkwTDY0IDQyUTUyIDcyIDE5IDkwTTM3IDEwMEw3NCA1M1E2NSA4MyAzNyAxMDBNNTYgMTA4TDc2IDY3UTcyIDk1IDU2IDEwOCIvPjxwYXRoIGZpbGw9IiMwYTBjMTIiIGQ9Ik00OSA0MlE3MyAyNiA5NCAzMEw4NiA1Mkw1NCA1NEw2NCA0M1oiLz48cGF0aCBmaWxsPSJ1cmwoI2tyLWVkZ2UpIiBkPSJNOTIgMzJRMTE5IDM3IDEzNCA1NlExMTEgNDQgODQgNDdaIi8+PHBhdGggZmlsbD0iIzM1NTQ1OSIgZD0iTTg4IDQ0TDk4IDM2TDEwNCAzOEw5NiAzOVoiLz48cGF0aCBmaWxsPSIjYWNhNGNjIiBkPSJNODQgNTFRMTA4IDQ4IDEyOSA1NFExMDkgNTIgODggNThaIi8+PHBhdGggZmlsbD0iIzY4ZmFjMSIgZD0iTTYxIDM2UTcyIDM2IDgyIDQxUTY5IDUxIDYxIDM2WiIvPjxjaXJjbGUgY3g9IjcyIiBjeT0iNDAiIHI9IjMiIGZpbGw9IiMwOTEzMTUiLz48Y2lyY2xlIGN4PSI3My40IiBjeT0iMzkuNCIgcj0iMS4xNSIgZmlsbD0id2hpdGUiLz48L3N2Zz4=">
<link href="https://fonts.googleapis.com/css2?family=Cinzel:wght@700;900&family=Inter:wght@300;400;500;600;700&family=Vazirmatn:wght@400;600;700;800&display=swap" rel="stylesheet">
<script src="https://cdnjs.cloudflare.com/ajax/libs/Chart.js/4.4.1/chart.umd.js"></script>
<style>
*{margin:0;padding:0;box-sizing:border-box}
:root{
  --gold:#3b82f6;--gold2:#60a5fa;--gold3:#2563eb;--gold-dim:rgba(59,130,246,0.18);
  --black:#060b16;--black2:#0a1220;--black3:#111b2e;
  --surface:rgba(12,22,42,0.65);--surface2:rgba(18,32,58,0.55);--surface3:rgba(28,45,75,0.5);
  --border:rgba(96,165,250,0.18);--border2:rgba(96,165,250,0.35);
  --text:rgba(255,255,255,0.94);--text2:rgba(147,197,253,0.85);--text3:rgba(255,255,255,0.42);
  --gold-glow:0 0 28px rgba(59,130,246,0.35);
  --green:#4ade80;--green-dim:rgba(74,222,128,0.12);
  --red:#f87171;--red-dim:rgba(248,113,113,0.12);
  --yellow:#fbbf24;
  --nav-w:64px;
}
body.light-mode{
  --black:#F8FAFC;--black2:#FFFFFF;--black3:#F1F5F9;
  --surface:rgba(255,255,255,0.95);--surface2:#FFFFFF;--surface3:#F1F5F9;
  --border:rgba(15,23,42,0.08);--border2:rgba(15,23,42,0.18);
  --text:#0F172A;--text2:#0891B2;--text3:#64748B;
  --gold:#0891B2;--gold2:#06B6D4;--gold3:#0E7490;
  --gold-dim:rgba(8,145,178,0.1);--gold-dim2:rgba(8,145,178,0.06);
  --gold-glow:0 4px 14px rgba(8,145,178,0.15);
  --green:#16A34A;--green-dim:rgba(22,163,74,0.1);
  --red:#DC2626;--red-dim:rgba(220,38,38,0.1);
  --yellow:#CA8A04;
}
html,body{height:100%;background:var(--black);transition:background .3s,color .3s}
body{font-family:'Inter','Vazirmatn',sans-serif;color:var(--text);display:flex;min-height:100vh;overflow-x:hidden}
body[dir="rtl"]{direction:rtl;text-align:right}
::-webkit-scrollbar{width:4px}::-webkit-scrollbar-thumb{background:rgba(59,130,246,0.2);border-radius:4px}
.bg-fixed{position:fixed;inset:0;z-index:0;pointer-events:none;overflow:hidden;
  background:
    radial-gradient(ellipse 80% 55% at 5% 15%,rgba(37,99,235,0.4),transparent 50%),
    radial-gradient(ellipse 55% 45% at 95% 5%,rgba(59,130,246,0.28),transparent 45%),
    radial-gradient(ellipse 65% 50% at 75% 90%,rgba(29,78,216,0.32),transparent 50%),
    radial-gradient(ellipse 45% 35% at 15% 85%,rgba(96,165,250,0.18),transparent 45%),
    linear-gradient(165deg,#060b16 0%,#0a1628 45%,#0c1a30 100%)}
.bg-fixed::before{content:"";position:absolute;width:480px;height:480px;border-radius:50%;
  top:-100px;left:-80px;background:radial-gradient(circle,rgba(59,130,246,0.45),transparent 68%);
  filter:blur(50px);animation:orbFloat 14s ease-in-out infinite}
.bg-fixed::after{content:"";position:absolute;width:400px;height:400px;border-radius:50%;
  bottom:-60px;right:-50px;background:radial-gradient(circle,rgba(37,99,235,0.38),transparent 68%);
  filter:blur(55px);animation:orbFloat 18s ease-in-out infinite reverse}
@keyframes orbFloat{0%,100%{transform:translate(0,0) scale(1)}50%{transform:translate(40px,25px) scale(1.1)}}
.light-mode .bg-fixed{background:none}
.light-mode .bg-fixed::before,.light-mode .bg-fixed::after{display:none}
.grid-fixed{position:fixed;inset:0;z-index:0;pointer-events:none;opacity:0.35;
  background-image:linear-gradient(rgba(96,165,250,0.05) 1px,transparent 1px),
                   linear-gradient(90deg,rgba(96,165,250,0.05) 1px,transparent 1px);
  background-size:56px 56px}
  .panel-stars{position:fixed;inset:0;pointer-events:none;z-index:0;overflow:hidden}
.panel-stars .ps{position:absolute;border-radius:50%;background:#fff;
  box-shadow:0 0 6px rgba(147,197,253,0.9),0 0 12px rgba(59,130,246,0.6);
  animation:panelStarBlink 3s ease-in-out infinite}
@keyframes panelStarBlink{
  0%,100%{opacity:0.15;transform:scale(0.85)}
  50%{opacity:0.9;transform:scale(1.15)}
}
.light-mode .grid-fixed{opacity:.25}

/* Sidebar */
.sidebar{position:fixed;left:10px;top:90px;width:var(--nav-w);height:auto;max-height:calc(100vh - 106px);background:rgba(10,18,35,0.55);
  border-radius:22px;border:1px solid rgba(96,165,250,0.15);display:flex;flex-direction:column;z-index:100;
  transition:all .3s cubic-bezier(.4,0,.2,1);backdrop-filter:blur(24px);-webkit-backdrop-filter:blur(24px);
  box-shadow:0 8px 32px rgba(0,0,0,0.35);overflow-y:auto;overflow-x:hidden}
.sb-theme-top{display:flex;justify-content:center;padding:14px 0;flex-shrink:0}
.sb-theme-top .theme-toggle{font-size:14px;padding:0;margin:0;border-radius:0;background:transparent;border:none;color:var(--text);cursor:pointer;transition:transform .2s;box-shadow:none}
.sb-theme-top .theme-toggle:hover{background:transparent;border:none;box-shadow:none;transform:scale(1.15)}
.sb-brand{padding:16px 0;display:flex;flex-direction:column;align-items:center;gap:2px;
  border-bottom:1px solid var(--border);flex-shrink:0}
.sb-hat{filter:drop-shadow(0 0 10px rgba(59,130,246,.5));transition:filter .3s}
.sb-hat:hover{filter:drop-shadow(0 0 18px rgba(59,130,246,.9))}
.sb-title{font-family:'Cinzel',serif;font-size:8px;letter-spacing:.18em;color:rgba(59,130,246,.6);
  text-transform:uppercase;white-space:nowrap;overflow:hidden}
.sb-nav{flex:1;display:flex;flex-direction:column;justify-content:flex-start;padding:12px 8px;
  gap:2px}
.nav-item{display:flex;flex-direction:column;align-items:center;justify-content:center;gap:3px;
  padding:10px 6px;border-radius:12px;color:var(--text3);cursor:pointer;
  transition:all .2s cubic-bezier(.4,0,.2,1);border:1px solid transparent;position:relative;
  overflow:hidden;text-decoration:none;background:none;width:100%;font-family:inherit}
.nav-item::before{content:'';position:absolute;inset:0;border-radius:12px;
  background:linear-gradient(135deg,var(--gold-dim),transparent);opacity:0;transition:opacity .2s}
.nav-item:hover{color:var(--gold);border-color:rgba(59,130,246,.12)}
.nav-item:hover::before{opacity:1}
.nav-item.active{color:#fff;border-color:rgba(59,130,246,.4);background:linear-gradient(135deg,rgba(59,130,246,0.45),rgba(37,99,235,0.35));
  box-shadow:0 0 20px rgba(59,130,246,.25),inset 0 1px 0 rgba(255,255,255,.1)}
.nav-item.active::before{opacity:1}
.nav-icon{width:18px;height:18px;flex-shrink:0;transition:transform .2s}
.nav-item:hover .nav-icon,.nav-item.active .nav-icon{transform:scale(1.1)}
.nav-label{font-size:8.5px;font-weight:600;letter-spacing:.05em;white-space:nowrap;overflow:hidden}
.nav-badge{position:absolute;top:5px;right:5px;background:var(--gold);color:#000;font-size:8px;
  font-weight:800;min-width:14px;height:14px;border-radius:7px;display:flex;align-items:center;
  justify-content:center;padding:0 3px}
.sb-bottom{display:none !important}
.lang-row{display:flex;gap:4px}
.lang-btn{flex:1;padding:5px 2px;border:1px solid var(--border);border-radius:7px;background:none;
  color:var(--text3);font-size:9px;font-weight:700;cursor:pointer;transition:all .2s;
  font-family:inherit;letter-spacing:.05em}
.lang-btn.active{background:var(--gold-dim);border-color:var(--gold);color:var(--gold)}
.lang-btn:hover:not(.active){border-color:rgba(59,130,246,.15);color:rgba(59,130,246,.5)}
.logout-float{position:fixed;left:10px;top:calc(60px + 500px);width:var(--nav-w);
  display:flex;align-items:center;justify-content:center;gap:4px;
  padding:10px 6px;border-radius:14px;
  border:1px solid rgba(248,113,113,0.25);background:rgba(248,113,113,0.08);
  color:rgba(248,113,113,0.8);cursor:pointer;transition:all .2s;
  font-size:10px;font-weight:600;font-family:inherit;z-index:100}
.logout-float:hover{background:rgba(248,113,113,0.18);border-color:rgba(248,113,113,0.5);color:var(--red)}
.logout-float svg{flex-shrink:0}
.logout-btn{display:flex;align-items:center;justify-content:center;padding:7px;
  border:1px solid rgba(248,113,113,.15);border-radius:8px;background:rgba(248,113,113,.06);
  color:rgba(248,113,113,.6);cursor:pointer;transition:all .2s;font-size:10px;gap:4px;
  font-weight:600;font-family:inherit}
.logout-btn:hover{background:rgba(248,113,113,.12);border-color:rgba(248,113,113,.3);color:var(--red)}
.theme-toggle{background:transparent;border:1px solid var(--border);color:var(--text3);
  border-radius:7px;padding:4px;cursor:pointer;display:flex;align-items:center;justify-content:center;
  transition:all .2s}
.theme-toggle:hover{background:var(--surface3);color:var(--gold);border-color:var(--gold)}

/* Social links in sidebar */
.sb-social{display:flex;gap:4px;margin-bottom:2px}
.sb-social-btn{flex:1;display:flex;align-items:center;justify-content:center;padding:7px 4px;
  border:1px solid var(--border);border-radius:8px;color:var(--text3);cursor:pointer;
  transition:all .2s;text-decoration:none;background:none}
.sb-social-btn:hover{border-color:var(--border2);color:var(--gold);background:var(--gold-dim);
  box-shadow:0 0 10px rgba(59,130,246,0.1)}
.sb-social-btn svg{width:14px;height:14px}
.mob-social{display:none;gap:8px;align-items:center}
.mob-social .sb-social-btn{padding:7px}
.mob-social .sb-social-btn svg{width:16px;height:16px}

/* Main */
.main{margin-left:calc(var(--nav-w) + 20px);flex:1;padding:24px 28px 48px;min-height:100vh;position:relative;z-index:1}
.page{display:none;animation:pgIn .35s ease}
.page.active{display:block}
@keyframes pgIn{from{opacity:0;transform:translateY(10px)}to{opacity:1;transform:none}}
.page-header{margin-bottom:20px;display:flex;align-items:center;justify-content:space-between;flex-wrap:wrap;gap:10px}
.page-title{font-family:'Cinzel',serif;font-size:16px;font-weight:700;color:var(--text);letter-spacing:.04em}
.page-sub{font-size:11px;color:var(--text3);margin-top:3px;letter-spacing:.02em}
.stats-row{display:grid;grid-template-columns:repeat(4,1fr);gap:10px;margin-bottom:14px}
/* DASHBOARD NEW LAYOUT */
.dash-stats{display:grid;grid-template-columns:1fr 280px;gap:14px;margin-bottom:14px;align-items:center}
.dash-info-card{background:var(--surface2);border:1px solid var(--border);border-radius:14px;
  padding:20px;display:flex;align-items:center;justify-content:space-around;gap:12px;
  box-shadow:0 4px 24px rgba(0,0,0,0.25),inset 0 1px 0 rgba(255,255,255,0.05)}
.dash-info-item{flex:1;text-align:center}
.di-label{font-size:11px;color:var(--text3);font-weight:600;margin-bottom:6px;letter-spacing:.03em}
.di-val{font-size:22px;font-weight:800;color:var(--text);letter-spacing:-.02em}
.dash-info-divider{width:1px;height:40px;background:var(--border)}
.dash-circles{display:flex;align-items:center;justify-content:center;gap:18px}
.circle-stat{position:relative;width:95px;height:95px}
.circle-stat svg{width:100%;height:100%;transform:rotate(-90deg)}
.cs-bg{fill:none;stroke:rgba(96,165,250,0.1);stroke-width:8}
.cs-fill{fill:none;stroke-width:8;stroke-linecap:round;
  stroke-dasharray:264;stroke-dashoffset:264;
  transition:stroke-dashoffset .8s ease;
  filter:drop-shadow(0 0 6px currentColor)}
.circle-center{position:absolute;inset:0;display:flex;flex-direction:column;
  align-items:center;justify-content:center;gap:2px}
.circle-val{font-size:16px;font-weight:800;color:var(--text)}
.circle-label{font-size:10px;font-weight:700;color:var(--text3);letter-spacing:.5px}
.stat-card{background:rgba(18,32,58,0.5);border:1px solid rgba(96,165,250,0.18);border-radius:16px;
  padding:16px;position:relative;overflow:hidden;transition:all .25s;animation:cIn .5s ease both;
  backdrop-filter:blur(16px);-webkit-backdrop-filter:blur(16px);
  box-shadow:0 4px 24px rgba(0,0,0,0.25),inset 0 1px 0 rgba(255,255,255,0.05)}
.stat-card::before{content:'';position:absolute;top:0;left:0;right:0;height:1px;
  background:linear-gradient(90deg,transparent,rgba(59,130,246,0.4),transparent)}
.light-mode .stat-card::before{display:none}
.stat-card:hover{border-color:var(--border2);transform:translateY(-2px);box-shadow:var(--gold-glow)}
@keyframes cIn{from{opacity:0;transform:translateY(12px)}to{opacity:1;transform:none}}
.stat-label{font-size:9.5px;color:var(--text3);font-weight:700;text-transform:uppercase;letter-spacing:.08em;margin-bottom:8px}
.stat-val{font-size:20px;font-weight:700;color:var(--text);letter-spacing:-.02em}
.stat-unit{font-size:11px;font-weight:400;color:var(--text3)}
.card{background:rgba(18,32,58,0.5);border:1px solid rgba(96,165,250,0.18);border-radius:16px;padding:16px;
  margin-bottom:10px;position:relative;overflow:hidden;transition:all .25s;animation:cIn .5s ease both;
  backdrop-filter:blur(16px);-webkit-backdrop-filter:blur(16px);
  box-shadow:0 4px 24px rgba(0,0,0,0.25),inset 0 1px 0 rgba(255,255,255,0.05)}
.card::before{content:'';position:absolute;top:0;left:0;right:0;height:1px;
  background:linear-gradient(90deg,transparent,rgba(59,130,246,0.2),transparent)}
.light-mode .card::before{display:none}
.card-hd{display:flex;align-items:center;justify-content:space-between;margin-bottom:12px}
.card-title{font-size:12px;font-weight:600;color:var(--text);display:flex;align-items:center;gap:6px}
.chart-container{height:170px;width:100%}
.btn{font-family:inherit;font-size:11.5px;font-weight:700;border-radius:8px;padding:7px 14px;
  cursor:pointer;display:inline-flex;align-items:center;gap:5px;border:none;transition:all .2s;letter-spacing:.03em}
.btn-gold{background:linear-gradient(135deg,#3b82f6,#60a5fa);color:#fff;box-shadow:0 0 16px rgba(59,130,246,.25)}
.btn-gold:hover{filter:brightness(1.1);transform:translateY(-1px);box-shadow:0 0 24px rgba(59,130,246,.4)}
.btn-ghost{background:var(--surface3);color:var(--text);border:1px solid var(--border)}
.btn-danger{background:var(--red-dim);color:var(--red);border:1px solid rgba(248,113,113,.15)}
.btn-sm{padding:4px 9px;font-size:10.5px}
.grid-2{display:grid;grid-template-columns:1fr 1fr;gap:10px}
.tbl-wrap{overflow-x:auto}
.tbl{width:100%;border-collapse:collapse}
.tbl th{text-align:left;font-size:9.5px;font-weight:700;color:var(--text3);padding:9px 11px;
  text-transform:uppercase;letter-spacing:.06em;border-bottom:1px solid var(--border);background:var(--surface3)}
.tbl td{padding:9px 11px;border-bottom:1px solid var(--border);font-size:12.5px;vertical-align:middle}
.tag{display:inline-flex;align-items:center;padding:2px 7px;border-radius:4px;font-size:9px;
  font-weight:800;letter-spacing:.05em;text-transform:uppercase}
.tag-vless{background:var(--gold-dim);color:var(--gold);border:1px solid var(--border)}
.tag-port{background:rgba(167,139,250,.1);color:#a78bfa;border:1px solid rgba(167,139,250,.2)}
.tag-on{background:var(--green-dim);color:var(--green);border:1px solid rgba(74,222,128,.2)}
.tag-off{background:var(--red-dim);color:var(--red);border:1px solid rgba(248,113,113,.2)}
.pill{display:flex;align-items:center;gap:7px;font-size:11px}
.pill-used{color:var(--text);font-weight:600}
.pill-bar{flex:1;height:4px;background:var(--border);border-radius:2px;min-width:40px}
.pill-fill{height:100%;border-radius:2px;transition:width .4s}
.pill-lim{color:var(--text3);font-size:10px}
.toggle{width:32px;height:17px;border-radius:9px;background:var(--surface3);position:relative;
  cursor:pointer;transition:all .28s;border:1px solid var(--border);flex-shrink:0}
.toggle::after{content:'';position:absolute;width:11px;height:11px;border-radius:50%;
  background:var(--text3);top:2px;left:2px;transition:all .28s cubic-bezier(.4,0,.2,1)}
.toggle.on{background:var(--green);border-color:var(--green);box-shadow:0 0 10px rgba(74,222,128,.3)}
.toggle.on::after{left:17px;background:#fff}
.sys-bar{height:6px;background:var(--border);border-radius:3px;overflow:hidden}
.sys-fill{height:100%;border-radius:3px;transition:width .4s}
.sl-item{display:flex;align-items:center;justify-content:space-between;padding:10px 0;border-bottom:1px solid var(--border)}
.sl-k{color:var(--text3);font-size:11.5px}
.sl-v{color:var(--text);font-weight:600;font-size:11.5px}
.ip-picks{display:grid;grid-template-columns:repeat(6,minmax(0,1fr));gap:5px;margin:3px 0}
.ip-picks button{padding:7px 0;background:var(--surface3);color:inherit;border:1px solid var(--border);border-radius:9px;cursor:pointer;font:inherit;font-weight:bold}
.ip-picks button[aria-pressed=true],.ip-picks button:hover{background:var(--gold-dim);border-color:var(--gold);color:var(--gold)}
.ip-field small{font-size:11px;opacity:.8;line-height:1.65}
.ki-cell b.ip-ok{color:#20b486}.ki-cell b.ip-warn{color:#df9c19}
.fg{display:flex;flex-direction:column;gap:4px;margin-bottom:11px}
.fl{font-size:9.5px;font-weight:700;color:var(--text2);text-transform:uppercase;letter-spacing:.08em}
.fi,.fs{padding:8px 12px;border-radius:8px;border:1px solid var(--border);font-family:inherit;
  font-size:12.5px;outline:none;color:var(--text);background:var(--surface);transition:all .2s}
.fi:focus,.fs:focus{border-color:var(--gold);box-shadow:0 0 0 3px rgba(59,130,246,.08)}
.fr{display:flex;gap:8px;flex-wrap:wrap;align-items:flex-end}
.fr .fg{margin-bottom:0;flex:1;min-width:90px}
.act-btn{font-family:inherit;font-size:9.5px;font-weight:700;border-radius:6px;padding:4px 8px;
  cursor:pointer;display:inline-flex;align-items:center;gap:3px;border:1px solid;transition:all .18s}
.act-copy{background:var(--gold-dim);color:var(--gold);border-color:var(--border)}
.act-sub{background:var(--green-dim);color:var(--green);border-color:rgba(74,222,128,.2)}
.act-qr{background:rgba(167,139,250,.1);color:#a78bfa;border-color:rgba(167,139,250,.2)}
.act-edit{background:rgba(251,191,36,.08);color:var(--yellow);border-color:rgba(251,191,36,.2)}
.act-del{background:var(--red-dim);color:var(--red);border-color:rgba(248,113,113,.18)}
.toast{position:fixed;bottom:20px;left:50%;transform:translateX(-50%) translateY(16px);
  background:var(--surface);color:var(--gold);border:1px solid var(--border2);border-radius:10px;
  padding:12px 20px;font-size:13px;font-weight:600;opacity:0;transition:all .3s;z-index:999;
  backdrop-filter:blur(24px);box-shadow:var(--gold-glow)}
.toast.show{opacity:1;transform:translateX(-50%) translateY(0)}
.mo{position:fixed;inset:0;background:rgba(0,0,0,.75);z-index:200;display:none;
  align-items:center;justify-content:center;backdrop-filter:blur(8px)}
.mo.show{display:flex}
.mo-box{background:rgba(15,28,52,0.7);border:1px solid rgba(96,165,250,0.25);border-radius:18px;padding:24px;
  width:100%;max-width:460px;position:relative;box-shadow:var(--gold-glow);
  backdrop-filter:blur(24px);-webkit-backdrop-filter:blur(24px);
  transform:scale(.92);opacity:0;transform:scale(.92);opacity:0;transition:all .38s cubic-bezier(.34,1.56,.64,1);max-height:90vh;overflow-y:auto}
.mo.show .mo-box{transform:scale(1);opacity:1}
.mo-title{font-family:'Cinzel',serif;font-size:14px;font-weight:700;margin-bottom:16px;
  color:var(--gold);letter-spacing:.06em}
.mo-close{position:absolute;top:14px;right:14px;background:var(--surface3);border:1px solid var(--border);
  color:var(--text3);width:30px;height:30px;border-radius:7px;cursor:pointer;display:flex;
  align-items:center;justify-content:center;font-size:14px}
.qr-box{text-align:center;padding:20px;background:var(--surface3);border-radius:12px;
  border:1px solid var(--border);margin-top:12px}
.qr-box img{max-width:200px;border-radius:8px;border:3px solid var(--border);box-shadow:var(--gold-glow)}
.tb{display:flex;align-items:center;gap:7px;margin-bottom:14px;flex-wrap:wrap}
.search-wrap{flex:1;min-width:160px;position:relative}
.search-wrap svg{position:absolute;left:12px;top:50%;transform:translateY(-50%);color:var(--text3)}
.search-wrap input{width:100%;padding:9px 12px 9px 34px;background:var(--surface2);
  border:1px solid var(--border);border-radius:8px;color:var(--text);font-size:13px;
  font-family:inherit;outline:none}
.search-wrap input:focus{border-color:var(--gold)}
.filter-chips{display:flex;gap:3px;padding:3px;background:var(--surface2);border:1px solid var(--border);border-radius:8px}
.chip{padding:7px 12px;border-radius:6px;font-size:11.5px;font-weight:700;color:var(--text3);
  cursor:pointer;border:none;background:none;transition:all .18s;font-family:inherit}
.chip.active{background:var(--gold);color:#fff}
/* Desktop cards - shown on wide screens */
.d-cards{display:grid;grid-template-columns:repeat(auto-fill,minmax(320px,1fr));gap:14px;padding:14px}
.d-card{background:rgba(18,32,58,0.55);border:1px solid rgba(96,165,250,0.18);border-radius:18px;
  padding:18px;display:flex;flex-direction:column;gap:12px;position:relative;overflow:hidden;
  transition:all .25s;backdrop-filter:blur(16px);-webkit-backdrop-filter:blur(16px);
  box-shadow:0 4px 24px rgba(0,0,0,0.25),inset 0 1px 0 rgba(255,255,255,0.05)}
.d-card::before{content:'';position:absolute;top:0;left:0;right:0;height:1px;
  background:linear-gradient(90deg,transparent,rgba(59,130,246,0.35),transparent)}
.d-card:hover{border-color:rgba(96,165,250,0.4);transform:translateY(-2px);
  box-shadow:0 8px 32px rgba(59,130,246,0.15),inset 0 1px 0 rgba(255,255,255,0.08)}
.d-card-hd{display:flex;align-items:center;gap:8px;flex-wrap:wrap}
.d-card-idx{color:var(--text3);font-size:11px;font-weight:700}
.d-card-name{font-size:14px;font-weight:700;color:var(--text);flex:1;min-width:0;
  overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.d-card-usage{display:flex;align-items:center;gap:10px;font-size:12px;color:var(--text2)}
.d-card-usage .val{font-weight:700;color:var(--text)}
.d-card-usage .bar{flex:1;height:5px;background:rgba(96,165,250,0.12);border-radius:3px;overflow:hidden}
.d-card-usage .fill{height:100%;border-radius:3px;transition:width .4s}
.d-card-usage .lim{color:var(--text3);font-size:11px;font-weight:600}
.d-card-info{display:flex;align-items:center;justify-content:space-between;gap:10px;font-size:11.5px;color:var(--text3)}
.d-card-info .item{display:flex;align-items:center;gap:5px}
.d-card-actions{display:flex;gap:6px;flex-wrap:wrap;padding-top:6px;border-top:1px solid rgba(96,165,250,0.1)}
@media(max-width:768px){.d-cards{display:none !important}}
.m-cards{display:none;flex-direction:column;gap:12px}
.m-card{border:1px solid var(--border);border-radius:12px;padding:16px;background:var(--surface2)}
.m-card-hd{display:flex;align-items:center;justify-content:space-between;margin-bottom:12px}
.m-card-acts{display:flex;gap:6px;flex-wrap:wrap;margin-top:12px}
.empty{text-align:center;padding:36px;color:var(--text3)}
.mob-hd{display:none;position:fixed;top:0;left:0;right:0;background:rgba(10,18,35,0.6);
  border-bottom:1px solid rgba(96,165,250,0.15);z-index:90;align-items:center;justify-content:space-between;
  backdrop-filter:blur(24px);-webkit-backdrop-filter:blur(24px)}
.mob-tl-group{display:flex;gap:10px;align-items:center;flex-direction:row}
.logout-mob{display:none;color:var(--red) !important}
.logout-mob:hover{background:var(--red-dim) !important;border-color:rgba(248,113,113,.3) !important}
.alerts-box{background:rgba(248,113,113,.08);border:1px dashed rgba(248,113,113,.3);
  border-radius:12px;padding:14px;margin-bottom:14px;display:none}
.alerts-title{color:var(--red);font-size:12.5px;font-weight:700;margin-bottom:8px;
  display:flex;align-items:center;gap:6px}
.alert-item{font-size:12px;margin-bottom:4px;color:var(--text);display:flex;justify-content:space-between}
.live-logs-container{background:#000;border:1px solid var(--border);border-radius:8px;padding:12px;
  font-family:monospace;font-size:11px;color:#3b82f6;height:200px;overflow-y:auto;white-space:pre-wrap}
/* Login only | matte black, emerald above, violet below */
#login-page{
  --mint:0,235,151;--violet:151,69,255;
  --text:#f6f6f8;--text2:#c3c2ca;--text3:#a8a7b2;--red:#ff909e;
  position:relative;z-index:1;isolation:isolate;min-width:0;min-height:100%;
  background:#08080b;color:var(--text);color-scheme:dark;
}
#login-page .login-stars{position:fixed;inset:0;z-index:0;pointer-events:none;overflow:hidden}
#login-page .ls{
  position:absolute;border-radius:50%;opacity:.30;background:#fff;
  box-shadow:0 0 5px rgba(var(--spark),.76),0 0 11px rgba(var(--spark),.42);
  animation:loginTwinkle 2.5s ease-in-out infinite;
}
@keyframes loginTwinkle{
  0%,100%{opacity:.10;transform:scale(.85)}
  50%{opacity:.48;transform:scale(1.15)}
}
/* Fine, fading arcs from the top right. No extra animation or assets. */
#login-page::before{
  content:"";position:absolute;inset:0;pointer-events:none;z-index:0;
  --pitch:clamp(23px,3.85vmin,44px);
  background:repeating-radial-gradient(circle at 103% -4%,
    transparent 0,rgba(196,210,231,.12) .85px,transparent 1.8px,transparent var(--pitch));
  --fade:radial-gradient(circle farthest-corner at 103% -4%,#000 0%,rgba(0,0,0,.88) 32%,rgba(0,0,0,.38) 61%,transparent 85%);
  -webkit-mask-image:var(--fade);mask-image:var(--fade);
}
#login-page .login-wrap{
  position:relative;display:flex;align-items:center;justify-content:center;
  min-height:100vh;min-height:100dvh;width:100%;padding:24px 18px;overflow:hidden;
}
#login-page .login-wrap::before,#login-page .login-wrap::after{
  content:'';position:absolute;z-index:0;pointer-events:none;border-radius:50%;
  width:clamp(310px,65vmax,1080px);aspect-ratio:1;
  background:radial-gradient(closest-side,rgba(var(--orb),var(--peak)),rgba(var(--orb),var(--mid)) 35%,rgba(var(--orb),.035) 66%,rgba(var(--orb),0) 100%);
  animation:loginDrift 19s ease-in-out infinite alternate;
}
#login-page .login-wrap::before{
  --orb:var(--mint);--peak:.25;--mid:.115;--dx:4%;--dy:3%;
  top:10%;left:8%;translate:-50% -50%;
}
#login-page .login-wrap::after{
  --orb:var(--violet);--peak:.39;--mid:.185;--dx:-4%;--dy:-3%;
  bottom:10%;right:8%;translate:50% 50%;animation-duration:23s;
}
@keyframes loginDrift{
  from{transform:translate(0,0) scale(.98);opacity:.90}
  to{transform:translate(var(--dx),var(--dy)) scale(1.06);opacity:1}
}
#login-page .login-box{
  position:relative;z-index:1;width:100%;max-width:360px;min-width:0;
  padding:34px clamp(22px,7vw,32px) 32px;border:1px solid transparent;border-radius:22px;
  background:
    radial-gradient(ellipse 78% 72% at 0% 0%,rgba(var(--mint),.095),transparent 85%) padding-box,
    radial-gradient(ellipse 82% 76% at 100% 100%,rgba(var(--violet),.16),transparent 85%) padding-box,
    linear-gradient(150deg,#131316,#0e0e12 62%) padding-box,
    linear-gradient(145deg,#316457,#29292f 29%,#24242b 67%,#533977) border-box;
  box-shadow:0 22px 68px #0008,inset 0 1px 0 #ffffff05;
}
#login-page .login-wrap{flex-direction:column;gap:clamp(14px,2.5vh,22px)}
#login-page .karasu-mark{
  position:relative;z-index:1;display:block;flex:none;pointer-events:none;
  width:clamp(96px,15vh,120px);height:auto;
  filter:drop-shadow(-5px -3px 13px rgba(var(--mint),.12)) drop-shadow(5px 7px 14px rgba(var(--violet),.17));
}
@media(max-height:470px){
  #login-page .login-wrap{gap:9px;padding-block:12px}
  #login-page .karasu-mark{width:70px}
}
#login-page .login-logo{text-align:right;margin-bottom:8px}
#login-page .login-title{font-family:'Cinzel',sans-serif;font-size:22px;font-weight:900;letter-spacing:.1em;color:var(--text)}
#login-page .login-sub{font-size:11px;color:var(--text3);margin-top:6px}
#login-page .fg{gap:4px;margin-bottom:10px}
#login-page .fl{text-align:right;font-size:10px;letter-spacing:.08em;margin:0}
#login-page .fi{
  background:#09090c;color:var(--text);border:1px solid #303036;border-radius:12px;
  text-align:right;width:100%;min-width:0;padding:12px 15px;font-size:16px;line-height:20px;caret-color:#66ebbc;
}
#login-page .fi::placeholder{text-align:right;color:#84848f;letter-spacing:.08em;opacity:1}
#login-page .fi:focus{border-color:#49c49c;box-shadow:0 0 0 3px rgba(var(--mint),.09)}
#login-page .fi:-webkit-autofill{-webkit-text-fill-color:var(--text);-webkit-box-shadow:inset 0 0 0 100px #101014}
#login-page .btn-gold{
  min-height:45px;border-radius:12px;background:#f4f4f6;color:#101014;
  font-size:12px;letter-spacing:.08em;box-shadow:0 2px 10px #0002;
}
#login-page .btn-gold:hover{background:#fff;filter:none;box-shadow:0 4px 20px rgba(var(--violet),.14)}
#login-page .btn-gold:focus-visible{outline:2px solid #c8a4ff;outline-offset:4px}
#login-page .btn-gold:active{transform:none}
@media(prefers-reduced-motion:reduce){
  #login-page .ls,#login-page .login-wrap::before,#login-page .login-wrap::after{animation:none}
  #login-page .btn-gold,#login-page .fi{transition:none;transform:none}
}
/* Karasu login controls only */
#login-page .kr-password{position:relative;display:flex;align-items:center;min-width:0}
#login-page #login-pw{padding-left:47px;direction:ltr;text-align:right}
#login-page #login-pw::-ms-reveal{display:none}
#login-page #kr-eye{position:absolute;left:2px;top:50%;transform:translateY(-50%);width:42px;height:42px;display:grid;place-items:center;color:#aaa8b6;background:none;border:0;border-radius:10px;cursor:pointer;transition:color .16s}
#login-page #kr-eye[aria-pressed=true],#login-page #kr-eye:hover{color:#72edc3}
#login-page #kr-eye:focus-visible{outline:2px solid #b598ee;outline-offset:-4px}
#login-page #kr-eye[aria-pressed=false] .kr-slash{display:none}
#login-page #kr-caps{font:500 12px/1.6 'Vazirmatn',sans-serif;color:#f4cc7e;text-align:right;margin-top:2px}
#login-page #login-err{font-family:'Vazirmatn',sans-serif;line-height:1.7}
#login-page #kr-submit:disabled{cursor:wait;opacity:.82;transform:none;filter:none;box-shadow:none}
#login-page #kr-submit[data-locked]{cursor:not-allowed;letter-spacing:0;font-variant-numeric:tabular-nums;background:#ddd6ec}
#login-page #kr-submit[aria-busy=true]::before{content:'';width:14px;height:14px;box-sizing:border-box;border:2px solid #17171b36;border-top-color:#17171b;border-radius:50%;animation:kr-spin .7s linear infinite}
@keyframes kr-spin{to{transform:rotate(1turn)}}
@media(prefers-reduced-motion:reduce){#login-page #kr-submit[aria-busy=true]::before{animation:none}}
/* Notification styles */
.notif-item{display:flex;align-items:flex-start;gap:12px;padding:14px 18px;border-bottom:1px solid var(--border);transition:all .2s}
.notif-item:last-child{border-bottom:none}
.notif-item:hover{background:var(--surface3)}
.notif-item.unseen{background:var(--gold-dim)}
.notif-icon{width:36px;height:36px;border-radius:10px;display:flex;align-items:center;justify-content:center;flex-shrink:0;font-size:18px}
.notif-icon.update{background:rgba(56,189,248,.12);color:#38bdf8}
.notif-icon.quota{background:var(--red-dim);color:var(--red)}
.notif-icon.expiry{background:rgba(251,191,36,.12);color:var(--yellow)}
.notif-icon.info{background:rgba(74,222,128,.12);color:var(--green)}
.notif-body{flex:1;min-width:0}
.notif-title{font-size:13px;font-weight:700;color:var(--text);margin-bottom:2px}
.notif-msg{font-size:11px;color:var(--text3);line-height:1.4}
.notif-time{font-size:10px;color:var(--text3);margin-top:4px}
.notif-link{display:inline-flex;align-items:center;gap:4px;font-size:11px;font-weight:600;color:var(--gold);text-decoration:none;margin-top:4px}
.notif-link:hover{text-decoration:underline}
.notif-dot{width:8px;height:8px;border-radius:50%;background:var(--gold);flex-shrink:0;margin-top:10px}

/* Gold accent on progress fills */
.pill-fill-gold{background:linear-gradient(90deg,var(--gold),var(--gold2))}

@media(max-width:768px){
  .logout-float{display:none !important}
  .sb-theme-top{display:none !important}

  .mob-hd{display:flex;height:65px;padding:0 20px}
  .mob-tl-group .lang-btn{font-size:13px;padding:7px 10px;border-radius:8px}
  .theme-toggle{font-size:18px;padding:7px 10px;border-radius:8px}
  .mob-hd span{font-size:22px !important}
  .sidebar{transform:none !important;width:100% !important;height:78px;top:auto;bottom:0;
    border-right:none;border-top:1px solid var(--border);flex-direction:row;padding:0;
    background:var(--surface);box-shadow:0 -4px 20px rgba(0,0,0,.5)}
  .light-mode .sidebar{box-shadow:0 -4px 20px rgba(0,0,0,.06)}
  .sb-brand,.sb-bottom{display:none !important}
  .sidebar .sb-social{display:none !important}
  .mob-social{display:flex !important}
  .sb-nav{flex-direction:row;width:100%;padding:0;align-items:center;justify-content:space-between;gap:0}
  .nav-item{flex:1;padding:12px 0;border-radius:0}
  .nav-icon{width:24px;height:24px;margin-bottom:5px}
  .nav-label{font-size:10px;letter-spacing:0}
  .nav-badge{top:6px;right:50%;transform:translateX(10px);min-width:18px;height:18px;font-size:10px}
  .logout-mob{display:flex}
  .main{margin-left:0;padding-top:85px;padding-left:18px;padding-right:18px;padding-bottom:100px}
  .page-title{font-size:24px}
  .page-sub{font-size:13px;margin-top:5px}
  .btn{font-size:14px;padding:10px 18px}
  .btn-sm{font-size:12px;padding:8px 14px}
  .stats-row{grid-template-columns:1fr 1fr;gap:14px;margin-bottom:18px}
  .stat-card{padding:22px;border-radius:16px}
  .stat-label{font-size:12px;margin-bottom:12px}
  .stat-val{font-size:26px}
  .stat-unit{font-size:14px}
  .grid-2{grid-template-columns:1fr;gap:14px;margin-bottom:14px}
  .card{padding:22px;border-radius:16px;margin-bottom:14px}
  .card-title{font-size:16px;margin-bottom:16px}
  .chart-container{height:220px;width:100%}
  #cpu-v,#mem-v{font-size:22px !important}
  .sl-k,.sl-v{font-size:14px;padding:14px 0}
  .tbl-wrap{display:none}
  .m-cards{display:flex}
  .m-card{padding:18px;border-radius:14px}
  .m-card-hd span{font-size:16px !important}
  .pill-used{font-size:13px}
  .pill-lim{font-size:12px}
  .m-card-acts .act-btn{font-size:12px;padding:8px 14px;border-radius:8px}
  .mo-box{padding:28px 24px;border-radius:20px}
  .fi,.fs{font-size:16px;padding:12px 16px}
  .fl{font-size:11px;margin-bottom:6px}
}
@media(max-width:460px){.stats-row{grid-template-columns:1fr;gap:14px}}
/* Karasu · interior surfaces. Only after sign-in and only in the dark theme. */
html:not(.login-scene) body:not(.light-mode){
  --black:#08080b;--black2:#101014;--black3:#19191f;
  --surface:#101014;--surface2:rgba(17,17,22,.975);--surface3:#1b1b23;
  --border:#292930;--border2:#41414b;
  --text:#f4f4f6;--text2:#cac9d4;--text3:#a1a1aa;
  --gold:#bc97ff;--gold2:#d6bdff;--gold3:#a875ff;--gold-dim:rgba(168,117,255,.13);
  --gold-glow:0 0 16px rgba(168,117,255,.12);--green:#00e99a;--green-dim:rgba(0,233,154,.105);
  background-color:var(--black);color-scheme:dark;
}
html:not(.login-scene) body:not(.light-mode) .bg-fixed{
  background:radial-gradient(ellipse 55% 61% at 0% 0%,rgba(0,233,154,.10),transparent 86%),
             radial-gradient(ellipse 56% 61% at 100% 100%,rgba(149,70,255,.15),transparent 85%),#08080b;
}
html:not(.login-scene) body:not(.light-mode) .bg-fixed::before,html:not(.login-scene) body:not(.light-mode) .bg-fixed::after{display:none}
html:not(.login-scene) body:not(.light-mode) .grid-fixed{
  opacity:1;
  background-image:linear-gradient(#e0e4eb0b 1px,transparent 1px),
                   linear-gradient(90deg,#e0e4eb0b 1px,transparent 1px);
  background-size:56px 56px;
  -webkit-mask-image:none;mask-image:none;
}
html:not(.login-scene) body:not(.light-mode) .panel-stars{opacity:.28}
html:not(.login-scene) body:not(.light-mode) .panel-stars .ps{box-shadow:0 0 5px #c0aaff77}
html:not(.login-scene) body:not(.light-mode) :is(.sidebar,.mob-hd){background:rgba(15,15,20,.96);border-color:var(--border);box-shadow:0 8px 30px #0003}
html:not(.login-scene) body:not(.light-mode) .nav-item.active{color:#e6d8ff;border-color:#61388d;background:#241933;box-shadow:none}
html:not(.login-scene) body:not(.light-mode) .nav-item.active::before{opacity:0}
html:not(.login-scene) body:not(.light-mode) .nav-item:hover:not(.active){color:var(--gold2);border-color:#413454}
html:not(.login-scene) body:not(.light-mode) .nav-badge{background:var(--gold2);color:#191324}
html:not(.login-scene) body:not(.light-mode) :is(.card,.stat-card,.d-card,.m-card,.dash-info-card,.mo-box){
  background:var(--surface);border-color:var(--border);box-shadow:0 8px 24px #0002,inset 0 1px 0 #ffffff03;
}
html:not(.login-scene) body:not(.light-mode) .dash-info-card{background:radial-gradient(ellipse 50% 240% at 100% 0%,#231932,transparent 82%),#101014}
html:not(.login-scene) body:not(.light-mode) :is(.stat-card,.card,.d-card)::before{background:linear-gradient(90deg,transparent,#d0b5ff16,transparent)}
html:not(.login-scene) body:not(.light-mode) :is(.stat-card,.d-card):hover{border-color:#584073;box-shadow:0 8px 24px #0003}
html:not(.login-scene) body:not(.light-mode) .di-label{font-size:12px;color:var(--text2)}
html:not(.login-scene) body:not(.light-mode) #sv-online{color:var(--green)}
html:not(.login-scene) body:not(.light-mode) .di-val{font-variant-numeric:tabular-nums;direction:ltr}
html:not(.login-scene) body:not(.light-mode) .cs-bg{stroke:#27272f}
html:not(.login-scene) body:not(.light-mode) .cs-fill{filter:none}
html:not(.login-scene) body:not(.light-mode) .page-title{font-family:'Inter','Vazirmatn',sans-serif;font-size:22px;letter-spacing:0}
html:not(.login-scene) body:not(.light-mode) .card-title{font-size:14px}
html:not(.login-scene) body:not(.light-mode) :is(.search-wrap input,.fi,.fs){background:#0b0b10;border-color:var(--border2);color:var(--text)}
html:not(.login-scene) body:not(.light-mode) :is(.search-wrap input,.fi,.fs):focus{border-color:var(--gold);box-shadow:0 0 0 3px var(--gold-dim)}
html:not(.login-scene) body:not(.light-mode) .btn-gold{background:#f4f4f6;color:#101014;box-shadow:none;border-color:transparent}
html:not(.login-scene) body:not(.light-mode) .btn-gold:hover{background:#fff;box-shadow:0 3px 14px #ab8fff1f}
html:not(.login-scene) body:not(.light-mode) :is(.btn-ghost,.chip.active,.tag-port,.tag-vless,.act-copy){color:var(--gold2);background:var(--gold-dim);border-color:#49365d}
html:not(.login-scene) body:not(.light-mode) :is(.toggle.on,.pill-fill,.d-card-usage .fill){background:var(--green)}
html:not(.login-scene) body:not(.light-mode) .theme-toggle{color:var(--gold2);background:var(--gold-dim);border-color:#49365d}
html:not(.login-scene) body:not(.light-mode) .main>div:first-child>img{filter:drop-shadow(0 0 14px #b485ff20)!important}
body .main>div:first-child:has(.kr-logo-fallback){margin:0 0 8px!important;line-height:0}
body .main .kr-logo-fallback{width:80px!important;height:70px!important;object-fit:contain}
@media(max-width:768px){
  html:not(.login-scene) body:not(.light-mode) .sidebar{left:0;border-radius:18px 18px 0 0}
  html:not(.login-scene) body:not(.light-mode) .dash-stats{grid-template-columns:minmax(0,1fr);gap:14px}
  html:not(.login-scene) body:not(.light-mode) .dash-info-card{padding:16px 6px;gap:4px}
  html:not(.login-scene) body:not(.light-mode) .di-label{font-size:11px;letter-spacing:0}
  html:not(.login-scene) body:not(.light-mode) .di-val{font-size:clamp(15px,4.6vw,21px);overflow-wrap:anywhere}
  html:not(.login-scene) body:not(.light-mode) .dash-circles{gap:clamp(16px,11vw,60px)}
  html:not(.login-scene) body:not(.light-mode) .sidebar .sb-nav{overflow-x:auto;scrollbar-width:none;justify-content:flex-start}
  html:not(.login-scene) body:not(.light-mode) .sidebar .nav-item{min-width:48px;flex:1 0 48px}
  html:not(.login-scene) body:not(.light-mode) .sidebar .nav-label{font-size:9px;letter-spacing:0}
  body .main .kr-logo-fallback{height:48px!important;width:60px!important}
  html:not(.login-scene) body:not(.light-mode) .main:has(.kr-logo-fallback) .page-header{margin-bottom:12px}
}
@media(prefers-reduced-motion:reduce){html:not(.login-scene) body:not(.light-mode) .panel-stars .ps{animation:none;opacity:.42}}
/* Karasu • diffuse shadows on individual Inbound cards only. */
html:not(.login-scene) body:not(.light-mode) #page-inbounds .kr-list-shell{overflow:visible!important}
html:not(.login-scene) body:not(.light-mode) #page-inbounds .kr-list-shell::before{display:none}
html:not(.login-scene) body:not(.light-mode) #page-inbounds :is(.d-card,.m-card){
  --kr-base-shadow:0 8px 24px #0002,inset 0 1px 0 #ffffff03;
  border-color:var(--border);box-shadow:var(--kr-base-shadow);
  transition:box-shadow .48s cubic-bezier(.22,.61,.36,1);
}
html:not(.login-scene) body:not(.light-mode) #page-inbounds :is(.d-card,.m-card):hover{transform:none}
html:not(.login-scene) body:not(.light-mode) #page-inbounds :is(.d-card,.m-card):is(.kr-lit,:focus-visible,:has(:focus-visible)){
  box-shadow:var(--kr-base-shadow),-7px -4px 28px -9px rgba(0,235,157,.115),7px 5px 30px -9px rgba(165,94,255,.145);
  transition-duration:.32s;
}
html:not(.login-scene) body:not(.light-mode) #dashboard-page .circle-stat svg{overflow:visible}
html:not(.login-scene) body:not(.light-mode) #dashboard-page .cs-fill{
  filter:drop-shadow(0 0 2px currentColor) drop-shadow(0 0 6px color-mix(in srgb,currentColor 58%,transparent));
  transition:stroke-dashoffset .8s ease,filter .25s ease;
}
html:not(.login-scene) body:not(.light-mode) #dashboard-page .circle-stat.kr-lit .cs-fill{
  filter:drop-shadow(0 0 3px currentColor) drop-shadow(0 0 9px color-mix(in srgb,currentColor 73%,transparent));
}
html:not(.login-scene) body:not(.light-mode) #dashboard-page .circle-val{text-shadow:0 0 10px color-mix(in srgb,currentColor 40%,transparent)}
html:not(.login-scene) body:not(.light-mode) #dashboard-page #sv-online{text-shadow:0 0 14px rgba(0,233,154,.34)}
@supports not (color:color-mix(in srgb,red,blue)){
  html:not(.login-scene) body:not(.light-mode) #dashboard-page .circle-stat .cs-fill{filter:drop-shadow(0 0 4px currentColor)}
}
@media(prefers-reduced-motion:reduce){
  html:not(.login-scene) body:not(.light-mode) #dashboard-page :is(.card,.stat-card,.d-card,.m-card,.dash-info-card,.alerts-box,.cs-fill){transition:none;transform:none;animation:none}
}
/* Karasu: tighter dashboard heading and a soft glow behind the crow only. */
#page-dashboard.active{margin-top:-20px}
#page-dashboard.active > .page-header{margin-bottom:9px}
#page-dashboard .circle-val{direction:ltr;font-variant-numeric:tabular-nums;letter-spacing:-.025em}
#page-dashboard .cs-fill{stroke-dasharray:100;stroke-dashoffset:100;opacity:0}
#page-dashboard .circle-stat{cursor:help;outline-offset:3px;border-radius:50%}
#page-dashboard .dash-circles{position:relative;z-index:2}
#page-dashboard .kr-reading{display:none;position:absolute;z-index:5;top:calc(100% + 5px);width:185px;inset-inline-end:0;color:var(--text);border:1px solid var(--border);background:var(--surface);box-shadow:0 8px 24px #0003;border-radius:12px;font-size:12px;line-height:1.8;padding:9px 11px;text-align:center;pointer-events:none;direction:ltr}
#page-dashboard .circle-stat:first-child .kr-reading{left:50%;right:auto;transform:translateX(-50%)}
#page-dashboard .circle-stat:is(:focus-visible,:focus-within) .kr-reading{display:block}
@media(hover:hover){#page-dashboard .circle-stat:hover .kr-reading{display:block}}
@media(max-width:768px){
 #page-dashboard .dash-stats{grid-template-columns:minmax(0,1fr)}
 #page-dashboard #cpu-v,#page-dashboard #mem-v{font-size:19px!important;line-height:1.3}
 #page-dashboard .circle-stat .kr-reading{width:158px}
 #page-dashboard .circle-stat:first-child .kr-reading{inset-inline-start:0;inset-inline-end:auto;transform:none}
}

@media(max-width:768px){
  #page-dashboard.active{margin-top:-10px}
  #page-dashboard.active > .page-header{margin-bottom:8px}
}
#dashboard-page .main > div:first-child:has(+ #page-dashboard.active) > img[alt="Karasu"]{
  filter:drop-shadow(-5px -3px 11px rgba(37,232,177,.16))
         drop-shadow(5px 4px 13px rgba(174,118,255,.20)) !important;
}
/* Karasu: traffic chart only */
#page-dashboard .kr-traffic{--kd:#28e5ac;--ku:#ba8bff}
.light-mode #page-dashboard .kr-traffic{--kd:#008462;--ku:#7740c6}
#kr-empty[hidden]{display:none!important}
#page-dashboard .kr-down{color:var(--kd)}#page-dashboard .kr-up{color:var(--ku)}
#page-dashboard .kr-traffic{padding:16px 19px;border-radius:16px}
.kr-chart-head,.kr-tabs,.kr-meta,.kr-legend,.kr-legend span,.kr-total{display:flex;align-items:center}
.kr-chart-head,.kr-meta{justify-content:space-between;gap:14px;flex-wrap:wrap}
.kr-chart-head{margin-bottom:10px}
#page-dashboard .kr-chart-head .card-title{font-size:17px;gap:10px;margin:0;line-height:24px}
.kr-chart-head svg{color:var(--kd)}
.kr-tabs{border:1px solid var(--border);border-radius:12px;padding:4px;gap:3px;background:#0002}
.kr-tabs button{cursor:pointer;border:1px solid transparent;background:transparent;border-radius:8px;min-width:66px;padding:5px 10px;font:600 12px/20px Inter,Vazirmatn,sans-serif;color:var(--text3);transition:background .2s,color .2s}
.kr-tabs button:hover{color:var(--text);background:#9289b912}
.kr-tabs button[aria-pressed=true]{background:#b076ff24;border-color:#b076ff49;color:var(--ku)}
.kr-meta{margin-bottom:12px;font-size:13px;color:var(--text2)}
.kr-total{gap:9px}.kr-total b{font:700 17px Inter,Vazirmatn,sans-serif;color:var(--text);direction:ltr}
.kr-legend{gap:20px}.kr-legend span{gap:7px;font-size:12px;font-weight:600}
.kr-legend span::before{content:'';width:15px;height:3px;border-radius:5px;background:currentColor;box-shadow:0 0 8px currentColor}
#page-dashboard .chart-container{position:relative;direction:ltr;height:clamp(146px,calc(100vh - 485px),288px)}
#kr-empty{position:absolute;inset:0;display:grid;place-items:center;pointer-events:none;color:var(--text2);font-size:13px;text-align:center}
#kr-empty span{padding:8px 16px;background:var(--surface);border:1px solid var(--border);border-radius:12px}
@media(max-width:768px){
 #page-dashboard .kr-traffic{padding:15px 13px}
 #page-dashboard .chart-container{height:clamp(150px,20vh,205px)}
}
@media(max-width:640px){
 .kr-chart-head{gap:11px;margin-bottom:11px}.kr-tabs{width:100%}.kr-tabs button{min-width:0;flex:1;padding:5px 0}
 .kr-meta{gap:8px;font-size:11px;margin-bottom:10px}.kr-total{gap:5px}.kr-total b{font-size:14px}
 .kr-legend{gap:10px}.kr-legend span{font-size:11px;gap:5px}.kr-legend span::before{width:9px}
}
/* Karasu 03: angular navigation; retain the original button geometry. */
html:not(.login-scene) body:not(.light-mode) #sb .nav-item:not(.active):not(.logout-mob):not(:hover) .nav-icon{color:#babac9}
html:not(.login-scene) body:not(.light-mode) #sb .nav-item.active{background:#12342e;border-color:#1d7560;color:#57e6c2;box-shadow:none}
html:not(.login-scene) body:not(.light-mode) #sb .nav-item:not(.logout-mob):is(:hover,:focus-visible) .nav-icon{color:#57e6c2}
body.light-mode #sb .nav-item.active{background:#dcf7ef;border-color:#82cbb8;color:#00634e;box-shadow:none}
body.light-mode #sb .nav-item.active::before{opacity:0}
#sb .nav-item.logout-mob .nav-icon,.logout-float svg{color:var(--red)}
/* Karasu 04 – Inbounds */
#page-inbounds{--ki-copy:#47e9b9;--ki-sub:#c6a3ff;--ki-qr:#65caff;--ki-edit:#ffbf69;--ki-danger:#ff8b96;--ki-low:#17d9a1;--ki-track:#242630;--ki-ink:#c0bfce}
body.light-mode #page-inbounds{--ki-copy:#007754;--ki-sub:#7235bd;--ki-qr:#0066a4;--ki-edit:#914800;--ki-danger:#bd2340;--ki-low:#00966b;--ki-track:#e5e8f0;--ki-ink:#57536b}
#page-inbounds .page-title,.ki-head,.ki-identity,.ki-switch,.ki-line,.ki-cell,.ki-label,.ki-action{display:flex;align-items:center}
#page-inbounds .page-title{gap:10px}
#ki-count{font-size:13px;color:var(--ki-sub);padding:2px 10px;line-height:21px;letter-spacing:0;border-radius:8px;background:#af78fb20;font-weight:700}
#page-inbounds .tb{margin:0 0 18px;gap:10px}
#page-inbounds .tb input{font-size:13px;height:41px;border-radius:10px}
#page-inbounds .chip{font-size:12px}
#page-inbounds .kr-list-shell{overflow:visible!important;container-type:inline-size}
#page-inbounds .kr-list-shell::before{display:none}
#page-inbounds #dcards{display:grid!important;grid-template-columns:minmax(0,1fr);padding:0;gap:16px}
@container (min-width:730px){#page-inbounds #dcards{grid-template-columns:repeat(2,minmax(0,1fr))}}
@container (min-width:1110px){#page-inbounds #dcards:has(>:nth-child(3)){grid-template-columns:repeat(3,minmax(0,1fr))}}
#page-inbounds .ki-card{display:flex;flex-direction:column;container-type:inline-size;gap:0;position:relative;min-width:0;overflow:visible;isolation:isolate;padding:18px clamp(14px,1.45vw,22px) 16px;border:1px solid var(--border);border-radius:18px;background:linear-gradient(200deg,#ae76ff0a,transparent 40%),var(--surface);color:var(--text);font-size:13px;transform:none;box-shadow:0 6px 18px #14122b0a}
#page-inbounds .ki-card::before{display:none}
#page-inbounds .ki-card:has(.ki-pop:not([hidden])){z-index:5}
.ki-head,.ki-line,.ki-cell{justify-content:space-between;gap:8px}
.ki-head{min-height:30px}
.ki-identity{min-width:0;gap:9px}
.ki-index{color:var(--text3);font-size:12px;font-weight:600}
.ki-name{min-width:0;white-space:nowrap;overflow:hidden;text-overflow:ellipsis;font-size:17px;line-height:28px;font-weight:700}
.ki-proto{white-space:nowrap;font:700 10px/16px Inter,Vazirmatn,sans-serif;padding:1px 6px;letter-spacing:.2px;border-radius:6px;color:var(--ki-sub);background:#b783ff15;border:1px solid #c697ff35}
.ki-switch{flex-shrink:0;gap:7px;color:var(--text3);font-size:12px;font-weight:600;white-space:nowrap}
.ki-switch:has(.on){color:var(--ki-copy)}
.ki-line{margin:16px 0 8px}
.ki-label{gap:6px;font-size:13px;color:var(--ki-ink);white-space:nowrap}
.ki-card svg{display:block;width:15px;height:15px;overflow:visible;flex:none}
.ki-label svg{color:var(--text3)}
.ki-num,.ki-cell b{font-variant-numeric:tabular-nums;white-space:nowrap;font-size:14px;font-weight:700}
.ki-num small{font-size:13px;font-weight:500;color:var(--ki-ink)}
.ki-bar{border-radius:8px;height:5px;background:var(--ki-track);overflow:hidden}
.ki-bar i{display:block;height:100%;border-radius:inherit;background:var(--ki-low)}
.ki-bar[data-level=warn] i{background:#f5ab44}.ki-bar[data-level=high] i{background:#fa687d}
.ki-bar[data-level=free]{background:repeating-linear-gradient(120deg,var(--ki-track) 0 4px,transparent 4px 8px),#9691ab20}
.ki-info{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));padding:17px 0 15px;line-height:22px}
.ki-cell:first-child{padding-inline-end:14px;border-inline-end:1px solid var(--border)}.ki-cell:last-child{padding-inline-start:14px}
.ki-cell b{font-size:13px;font-weight:600}.ki-cell b.ki-alert{color:var(--ki-danger)}
.ki-actions{display:grid;grid-template-columns:repeat(4,minmax(0,1fr)) 36px;gap:7px;border-top:1px solid var(--border);padding-top:14px;position:relative}
.ki-action{cursor:pointer;justify-content:center;gap:6px;min-height:36px;min-width:0;padding:0 3px;white-space:nowrap;font:600 12px/18px Inter,Vazirmatn,sans-serif;border:1px solid var(--border);color:var(--tone);background:transparent;background:linear-gradient(160deg,color-mix(in srgb,var(--tone) 15%,transparent),color-mix(in srgb,var(--tone) 6%,transparent));border-color:color-mix(in srgb,var(--tone) 24%,transparent);border-radius:9px;transition:background-color .16s,border-color .16s,box-shadow .16s}
.ki-action:hover,.ki-action[aria-expanded=true]{background-color:color-mix(in srgb,var(--tone) 11%,transparent);border-color:color-mix(in srgb,var(--tone) 53%,transparent);box-shadow:0 2px 12px color-mix(in srgb,var(--tone) 11%,transparent)}
.ki-card button:focus-visible{outline:2px solid var(--ki-sub);outline-offset:2px}
.ki-copy{--tone:var(--ki-copy)}.ki-sub{--tone:var(--ki-sub)}.ki-qr{--tone:var(--ki-qr)}.ki-edit{--tone:var(--ki-edit)}.ki-more{--tone:var(--ki-ink)}.ki-del{--tone:var(--ki-danger);padding:0 14px}
.ki-pop{position:absolute;inset-inline-end:0;bottom:calc(100% - 6px);padding:5px;border:1px solid var(--border);background:var(--surface);box-shadow:0 5px 26px #0004;border-radius:12px;z-index:2}
.ki-pop[hidden]{display:none}
#mo-edit #et{padding:0 28px;overflow-wrap:anywhere;line-height:1.6;letter-spacing:0;text-align:center}
#mo-edit #en2{font-size:15px;text-align:start}
#mo-edit #en2[aria-invalid=true]{border-color:var(--red)}
#ki-name-note{display:flex;align-items:center;justify-content:space-between;gap:6px;font-size:11px;color:var(--text3);margin-top:5px}
#ki-name-error{color:var(--red);font-size:12px;line-height:1.7}
@container (max-width:372px){
 .ki-actions{gap:5px;grid-template-columns:repeat(4,minmax(0,1fr)) 33px}
 .ki-action{gap:4px;font-size:11px}.ki-action svg{width:13px;height:13px}
 .ki-cell:first-child{padding-inline-end:8px}.ki-cell:last-child{padding-inline-start:8px}
 .ki-cell,.ki-label,.ki-switch,.ki-identity{gap:5px}.ki-cell b,.ki-label{font-size:12px}
 .ki-name{font-size:15px}.ki-proto{font-size:9px;padding:1px 4px}.ki-switch{font-size:11px}
}
@container (max-width:312px){
 .ki-cell{flex-direction:column;gap:3px}.ki-switch span{display:none}.ki-action:not(.ki-more,.ki-del){flex-direction:column;gap:1px;padding:4px 0}
 .ki-index{font-size:10px}.ki-line .ki-label svg{display:none}.ki-num,.ki-num small{font-size:12px}
}
@media(max-width:768px){
 #page-inbounds #dcards{grid-template-columns:minmax(0,1fr)!important;gap:14px}
 #page-inbounds .ki-card{padding:15px 13px 13px}
 .ki-action{min-height:42px}.ki-actions{padding-top:12px}.ki-info{padding:14px 0}
 .ki-switch .toggle::before{content:'';position:absolute;inset:-12px 0}
}
@media(max-width:510px){#page-inbounds .search-wrap{flex-basis:100%}#page-inbounds .filter-chips{width:100%}#page-inbounds .chip{flex:1}}
/* Karasu 06: keep the page pattern visible between the cards. */
#page-inbounds :is(.kr-list-shell,#dcards){background:none!important;box-shadow:none!important;backdrop-filter:none!important;-webkit-backdrop-filter:none!important;border:0;padding:0}
.ki-top-actions{display:flex;gap:9px;align-items:stretch}
.ki-top-actions .btn{justify-content:center;white-space:nowrap}
#ki-refresh{color:var(--ki-copy);background:#19d6a014;box-shadow:inset 0 0 0 1px #11c99359}
#ki-refresh:hover:not(:disabled){background:#19d6a02b;transform:translateY(-1px)}
#ki-refresh:disabled{opacity:.75;cursor:progress}
@keyframes ki-rotate{to{transform:rotate(360deg)}}
@media(prefers-reduced-motion:no-preference){#ki-refresh:disabled svg{animation:ki-rotate 1.2s linear infinite}}
#ki-sync-status{font-size:13px;line-height:1.9;color:var(--ki-copy);margin:-4px 0 14px;overflow-wrap:anywhere}
#ki-sync-status:empty{display:none}#ki-sync-status.warn{color:var(--ki-edit)}
@media(max-width:510px){.ki-top-actions{width:100%}.ki-top-actions .btn{flex:1;padding:10px 6px;font-size:13px}}
</style>
<style>
#mo-add .ka-shell{background:#16161f;border:1px solid #373648;border-radius:24px;overflow:hidden;width:94vw;max-width:904px;box-shadow:0 20px 70px #0007}
#mo-add button,#mo-add input,#mo-add select,#mo-add textarea{color:inherit;font:inherit;min-width:0;padding:8px 12px;border-radius:10px;border:1px solid #373743;background:#101017}
#mo-add button,#mo-add select,#mo-add label[for]{cursor:pointer}
#mo-add button:hover,#mo-add :focus-visible{outline:1px solid #c7a5ff}
#mo-add header,#mo-add footer,#mo-add .row{display:flex;align-items:center;justify-content:space-between}
#mo-add header,#mo-add footer{padding:16px 26px}
#mo-add header{border-bottom:1px solid #30303e}
#mo-add footer{border-top:1px solid #30303e}
#mo-add header b{font-size:19px}
#mo-add small{color:#b2adc5;font-size:12px}
#mo-add header small{margin-right:14px}
#mo-add #close{border:none;background:#242431;font:20px Arial}
#mo-add main{display:grid;grid-template-columns:1fr 305px;gap:28px;padding:24px 26px}
#mo-add section{min-width:0}
#mo-add nav{display:grid;grid-template-columns:1fr 1fr;padding:4px;background:#0e0e16;border-radius:13px;margin-bottom:17px}
#mo-add nav button{border:none;background:transparent;color:#aca8bf}
#mo-add nav button[aria-pressed=true]{background:#2e2842;color:#e2d3ff;font-weight:bold}
#mo-add .wide{width:100%;margin:6px 0}
#mo-add #flags{display:grid;grid-template-columns:repeat(6,1fr);gap:6px;margin:4px 0 14px}
#mo-add #flags button{display:grid;place-items:center;height:35px;padding:3px;background:#20202b;border:1px solid transparent}
#mo-add .grid{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:10px;margin:7px 0 13px}
#mo-add .grid button{text-align:right;position:relative;padding:9px 12px;background:#1c1c28}
#mo-add .grid button:after{content:'';position:absolute;top:14px;left:10px;width:10px;height:10px;border-radius:50%;border:1px solid #696779}
#mo-add .grid button[aria-pressed=true]:after{background:#cfacff;box-shadow:inset 0 0 0 2px #302544;border-color:#cfacff}
#mo-add .grid small{display:block}
#mo-add .grid button[aria-pressed=true],#mo-add #flags button[aria-pressed=true],#mo-add .checks input:checked+label{background:#2c2342;border-color:#ad85ff;color:#e3d1ff}
#mo-add .box{display:flex;align-items:center;margin-top:6px;background:#101017;border:1px solid #373743;border-radius:10px;padding:0 9px}
#mo-add .box input,#mo-add .box select{width:100%;border:0;padding:8px 0;background:transparent}
#mo-add .box select{height:42px;width:62px;flex-shrink:0}
#mo-add .box input{font:16px Arial;padding:0;height:42px;-moz-appearance:textfield}
#mo-add .box input::-webkit-inner-spin-button{-webkit-appearance:none}
#mo-add .checks{display:grid;grid-template-columns:1fr 1fr;gap:10px;margin-top:7px}
#mo-add .checks input{position:absolute;padding:0;opacity:0;width:1px;height:1px}
#mo-add .checks label{display:flex;align-items:center;justify-content:space-between;border:1px solid #3c3948;border-radius:10px;padding:12px 14px;font:bold 14px Arial;direction:ltr}
#mo-add .checks label:after{content:'+';color:#aaa5bd}
#mo-add .checks input:checked+label:after{content:'✓';color:#d4b4ff}
#mo-add .checks input:focus-visible+label{outline:2px solid white}
#mo-add aside{border-radius:20px;align-self:center;overflow:hidden;background:linear-gradient(155deg,#503c72,#2a2837 53%,#47365e);padding:1px;box-shadow:0 12px 30px #07060e55}
#mo-add .inner{border-radius:19px;overflow:hidden;background:#101017}
#mo-add .art{position:relative;text-align:center;background:radial-gradient(ellipse at 50% 45%,#3a245e 0%,#1c152e 41%,#101017 75%)}
#mo-add .art>svg{display:block;width:100%}
#mo-add .brand,#mo-add .live{position:absolute;top:17px}
#mo-add .brand{left:17px;font:bold 11px Arial;letter-spacing:2.6px;color:#ebddff}
#mo-add .live{right:17px;top:12px;font-size:11px;color:#c4bed2}
#mo-add .live:before{content:'';display:inline-block;background:#76efc9;box-shadow:0 0 9px #54ffc399;border-radius:50%;width:6px;height:6px;margin-left:6px}
#mo-add .name{margin:-4px 15px 4px;white-space:nowrap;overflow:hidden;text-overflow:ellipsis;font-size:20px;font-weight:bold}
#mo-add #modes{font:600 11px/20px Arial;letter-spacing:1px;color:#cbaaff;display:inline-block;border:1px solid #493561;border-radius:7px;background:#241b36;padding:1px 10px}
#mo-add .stats{padding:16px 18px 11px}
#mo-add .stats .row{height:54px;border-top:1px solid #292732}
#mo-add .stats small{display:flex;align-items:center;color:#c9c5d6}
#mo-add .stats svg{width:29px;height:29px;background:#231d31;padding:6px;color:#c29bfd;border-radius:9px;margin-left:9px}
#mo-add .primary{background:#c6a4ff;color:#1b102c;font-weight:bold;padding:10px 22px;border:none}
#mo-add #cancel{margin-left:9px;background:transparent}
#mo-add #advanced select{display:block;width:100%;margin-top:6px;background:#101017}
#mo-add #port{width:100px;margin-right:15px}
#mo-add #external{accent-color:#be98ff}
#mo-add option{background:#181722}
#mo-add [hidden]{display:none!important}

@media(max-width:800px){#mo-add main{grid-template-columns:1fr;gap:14px;padding:15px}
#mo-add .ka-shell{max-width:560px;margin:10px auto}
#mo-add aside .inner{display:grid;grid-template-columns:40% 60%;direction:ltr;align-items:center}
#mo-add .art{padding:3px 0 8px;min-width:0}
#mo-add .brand,#mo-add .live{display:none}
#mo-add .name{margin:-3px 5px 2px;font-size:13px}
#mo-add .stats{direction:rtl;padding:0 10px}
#mo-add .stats .row{height:42px;font-size:12px}
#mo-add .stats .row:first-child{border:0}
#mo-add .stats small{font-size:11px}
#mo-add .stats svg{width:23px;height:23px;padding:4px;margin-left:5px}
#mo-add #modes{font:10px/15px Arial;letter-spacing:0;padding:0 4px}
#mo-add footer,#mo-add header{padding:12px 15px}
#mo-add footer{position:sticky;bottom:0;background:#16161f}
#mo-add footer small{display:none}
#mo-add footer>div{display:flex;width:100%}
#mo-add .primary{flex:1}
#mo-add .grid{gap:6px}
#mo-add .grid button{padding:7px;font-size:12px}
#mo-add .grid button:after{display:none}
#mo-add .grid small{font-size:11px}
#mo-add .grid label{font-size:12px}
#mo-add .box{padding:0 4px}
#mo-add .box select{width:46px}
#mo-add .box input{font-size:14px}
#mo-add #flags{gap:4px}
#mo-add #advanced .grid{grid-template-columns:1fr 1fr}
#mo-add #advanced label:first-child{grid-column:span 2}
}


#mo-add{top:0;right:0;bottom:0;left:0}
#mo-add .ka-extra label{margin-inline-start:6px}
#mo-add .ka-input button{flex:none}
#mo-add .ka-shell main{scrollbar-color:#533979 transparent}
#mo-add .ka-shell{color:#faf8ff;font:14px/1.65 Inter,Vazirmatn,Tahoma,'Noto Sans Arabic',sans-serif;max-height:96vh;max-height:96dvh;display:flex;flex-direction:column;min-height:0;color-scheme:dark}
#mo-add main{overflow:auto;overscroll-behavior:contain;scrollbar-width:thin;min-height:0}
#mo-add header,#mo-add footer{flex:none}
#mo-add .ka-input{display:flex;align-items:center;gap:6px;background:#101017;border:1px solid #373743;border-radius:10px;padding:0 10px;margin:6px 0}
#mo-add .ka-input input{border:0;flex:1;padding-inline:2px;outline:none}
#mo-add .ka-input:focus-within,#mo-add .box:focus-within{border-color:#bf9cff}
#mo-add #ka-prefix{background:none;border:none;padding:0;display:flex}
.ka-flag{display:inline-block;width:25px;height:auto;vertical-align:middle;border-radius:3px;flex:none;overflow:hidden}
#mo-add #flags .ka-flag{width:27px}
#mo-add .name .ka-flag,.ki-name .ka-flag{margin-inline-end:6px;vertical-align:middle}
#mo-add aside{min-width:0}
#mo-add .stats{direction:inherit}
#mo-add .stats svg{margin:0;margin-inline-end:9px}
#mo-add .ka-variant{padding:10px 0;border-bottom:1px solid #363343;margin-bottom:10px}
#mo-add .ka-variant .fr{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:10px}
#mo-add .ka-variant .fg{min-width:0;margin:4px 0}
#mo-add .ka-variant select{width:100%;direction:ltr}
#mo-add .ka-variant .fl{font-size:12px;color:#c9c6dc}
#mo-add #n_external_config{font:13px monospace;resize:vertical;width:100%;direction:ltr}
#mo-add input[type=checkbox]{accent-color:#be98ff}
#mo-add .ka-extra{display:flex;align-items:center;gap:9px;margin:14px 0}
#mo-add #cancel{margin:0;margin-inline-end:9px}
#mo-add #port{margin:0;margin-inline-start:10px;color:#c8c4d8}
#mo-add .primary:disabled{opacity:.6;cursor:wait}
#mo-add .ka-hint{display:none}
#mo-add .ka-plan{text-align:start}
body[dir=ltr] #mo-add .ka-plan:after{right:10px;left:auto}
body[dir=ltr] #mo-add .stats{direction:ltr}
#mo-add .ip-picks button{padding:4px}
@media(max-width:800px){
 #mo-add .stats{direction:rtl}
 #mo-add .ka-hint{display:block;margin:-6px 0 8px}
 #mo-add .ka-variant .fr{grid-template-columns:1fr}
 #mo-add .box input{font-size:16px}
 #mo-add #flags button{height:39px}
 #mo-add .ka-shell{margin:0}
}
@media(max-width:420px){
 #mo-add main{padding:11px}
 #mo-add .box select{width:42px}
 #mo-add .stats svg{margin-inline-end:4px}
 #mo-add nav button{padding-inline:3px}
 #mo-add #flags .ka-flag{width:23px}
}
</style>
<style>
#page-traffic button,#page-traffic input,#page-traffic select{background:#191921;color:inherit;border:1px solid #353440;padding:7px 12px;border-radius:10px;cursor:pointer;font:inherit;font-size:13px;min-width:0}
#page-traffic input{cursor:text}
#page-traffic button:hover,#page-traffic button:focus-visible,#page-traffic select:hover,#page-traffic input:focus{border-color:var(--lav);outline:none}
#page-traffic button{transition:background .2s,border-color .2s}
#page-traffic button:active{transform:translateY(1px)}
#page-traffic header,#page-traffic .row,#page-traffic .brand,#page-traffic .filter,#page-traffic .legend,#page-traffic .tools,#page-traffic .item,#page-traffic .stat,#page-traffic .icon,#page-traffic .edit,#page-traffic .ring,#page-traffic .user,#page-traffic .rank,#page-traffic .pill{display:flex;align-items:center}
#page-traffic header,#page-traffic .row,#page-traffic .legend,#page-traffic .stat{justify-content:space-between}
#page-traffic header{margin-bottom:22px}
#page-traffic h1,#page-traffic h2,#page-traffic p{margin:0}
#page-traffic h1{font-size:23px}
#page-traffic h2{font-size:16px}
#page-traffic small,#page-traffic .muted{font-size:12px;color:var(--muted)}
#page-traffic .brand{direction:ltr;letter-spacing:3px;font:bold 13px Arial}
#page-traffic .brand img{width:48px;margin-right:8px}
#page-traffic .filter .on{background:#302447;color:#e0cbff;border-color:#634a87}
#page-traffic .filter button{padding:5px 11px;background:transparent;border-color:transparent;color:#bbb9cc}
#page-traffic .grid{display:grid;gap:14px}
#page-traffic .tiles{grid-template-columns:repeat(4,1fr);margin-bottom:16px}
#page-traffic .box,#page-traffic .tile{background:var(--ua-card);border:1px solid var(--line);border-radius:17px;padding:18px 21px;min-width:0;text-align:start}
#page-traffic .tile{position:relative;background:linear-gradient(115deg,var(--wash),transparent 57%),#13131b;padding:16px 19px}
#page-traffic .tile.on,#page-traffic .tile:hover{border-color:var(--c)}
#page-traffic .tile b{font-size:25px;line-height:1.4}
#page-traffic .tile span{color:#c9c6d5}
#page-traffic .tile .icon,#page-traffic .icon{height:42px;width:42px;justify-content:center;border-radius:13px;color:var(--c);background:var(--wash);border:1px solid var(--wash)}
#page-traffic svg{width:21px;height:21px;fill:none;stroke:currentColor;stroke-width:1.7;stroke-linejoin:round;stroke-linecap:round}
#page-traffic .graphs{grid-template-columns:1.6fr 1fr;margin-bottom:16px}
#page-traffic .rank{margin-top:14px;font-size:13px}
#page-traffic .rank .n{width:29px;color:#8e8ba1;font-size:12px}
#page-traffic .rank .who{width:106px;text-align:start;white-space:nowrap;text-overflow:ellipsis;overflow:hidden}
#page-traffic .rail{height:10px;background:var(--ua-rail);border-radius:6px;overflow:hidden;flex:1;direction:rtl}
#page-traffic .rail i{display:block;height:100%;border-radius:6px;background:linear-gradient(90deg,#9771ec,#c7a6ff)}
#page-traffic .rank:first-child i{background:linear-gradient(90deg,#34b795,#89f6d5)}
#page-traffic .rank b{width:90px;text-align:end;font-size:12px;direction:ltr}
#page-traffic .ring{position:relative;margin:14px auto 15px;width:156px;height:156px;border-radius:50%;justify-content:center}
#page-traffic .core{width:125px;height:125px;border-radius:50%;background:var(--ua-card);display:grid;place-content:center;text-align:center}
#page-traffic .core strong{font-size:27px;line-height:1.3}
#page-traffic .legend{width:100%;background:none;padding:4px 2px;border:0;color:#dbd9e6}
#page-traffic .dot{display:inline-block;width:9px;height:9px;border-radius:50%;margin-left:8px;background:var(--c)}
#page-traffic .legend:hover{color:white;background:#ffffff08}
#page-traffic .legend b{font-weight:500}
#page-traffic .tools>*+*,#page-traffic .filter>*+*,#page-traffic .user>*+*{margin-right:7px}
#page-traffic .filter,#page-traffic .tools{flex-wrap:wrap}
#page-traffic .tools input{width:180px}
#page-traffic .filter{margin:12px 0}
#page-traffic .tools select{max-width:170px}
#page-traffic .line{display:grid;grid-template-columns:1.25fr 1.45fr 1fr 1fr 1fr 62px;align-items:center;gap:16px;border-top:1px solid #262630;padding:12px 0;font-size:13px}
#page-traffic .thead{color:var(--muted);font-size:12px;padding:10px 0}
#page-traffic .user .dot{margin:0 0 0 8px}
#page-traffic .user b{overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
#page-traffic .usage .rail{margin-top:5px;height:5px;max-width:170px}
#page-traffic .usage .rail i{background:var(--c)}
#page-traffic .pill{width:max-content;color:var(--c);background:var(--wash);padding:3px 10px;border-radius:8px;font-size:12px}
#page-traffic .edit{padding:6px 10px;justify-content:center;color:#d3b7ff}
#page-traffic .edit svg{width:16px;height:16px}
#page-traffic .reset{color:#c8aeff;border:none;background:transparent}
#page-traffic footer{margin-top:13px;color:#aba7bd;font-size:12px}
#page-traffic .num{font-variant-numeric:tabular-nums}
#page-traffic .warn{color:var(--gold)}
#page-traffic [hidden]{display:none!important}

@media(max-width:960px){#page-traffic .line{gap:9px;grid-template-columns:1fr 1.1fr .85fr .85fr .9fr 46px}
#page-traffic .tools input{width:138px}
#page-traffic .graphs{grid-template-columns:1.4fr 1fr}
#page-traffic .rank .who{width:72px}
#page-traffic .rank b{width:76px}
#page-traffic .tile{padding:12px}
#page-traffic .icon{width:32px!important;height:32px!important}
#page-traffic .tile b{font-size:21px}
#page-traffic .tableHead{flex-wrap:wrap}
#page-traffic .tools{margin:8px 0}
#page-traffic .brand span{display:none}
}
@media(max-width:730px){#page-traffic header{flex-wrap:wrap;margin-bottom:14px}
#page-traffic .tiles{grid-template-columns:1fr 1fr}
#page-traffic .graphs{grid-template-columns:1fr}
#page-traffic .grid{gap:9px}
#page-traffic .box{padding:14px}
#page-traffic .tile span{font-size:12px}
#page-traffic .tile .icon{height:28px!important;width:28px!important}
#page-traffic .icon svg{width:17px}
#page-traffic .tile b{font-size:19px}
#page-traffic .tools{width:100%}
#page-traffic .tools>*{flex:1}
#page-traffic .tools select{max-width:48%}
#page-traffic .line{grid-template-columns:1fr 1fr auto;gap:7px;font-size:12px}
#page-traffic .thead{display:none}
#page-traffic .line>div:nth-child(2){grid-column:1/3;grid-row:2}
#page-traffic .line>div:nth-child(3){grid-row:3;grid-column:1/3}
#page-traffic .line>div:nth-child(4){grid-row:2;grid-column:3}
#page-traffic .line>div:nth-child(5){grid-row:1;grid-column:2}
#page-traffic .line>button{grid-row:1;grid-column:3}
#page-traffic .line>div:nth-child(3):before{content:attr(data-left) ' ';color:#aba7bd}
#page-traffic .filter>*+*{margin:0}
#page-traffic .filter button{padding:5px 8px;font-size:12px}
#page-traffic .usage .rail{max-width:none}
#page-traffic h1{font-size:20px}
#page-traffic .tools input{width:100px}
#page-traffic .rank .who{width:70px}
#page-traffic .rank b{width:72px}
#page-traffic .rank .n{width:22px}
#page-traffic .brand img{margin:0}
#page-traffic footer{line-height:2}
#page-traffic .tableHead .reset{padding:4px}
#page-traffic .tile .icon{flex:none}
}

#page-traffic{--ua-card:#121219;--ua-rail:#252531;--muted:#aaa8bd;--line:#2c2b36;--gold:#ffc275;--lav:#bf9aff;color:#f6f4fb;font:14px/1.7 Inter,Vazirmatn,Tahoma,'Noto Sans Arabic',sans-serif;min-width:0}
#page-traffic header{margin-bottom:19px}
#page-traffic .brand span{display:inline;font:700 18px 'Noto Sans CJK JP','Yu Gothic','Meiryo',sans-serif;letter-spacing:2px}
#page-traffic .brand img{margin-right:8px}
#page-traffic .ua-empty{text-align:center;color:var(--muted);padding:35px 0}
#page-traffic .ua-expired{color:#ff8295}
#page-traffic .ka-flag{width:19px;margin-inline-end:5px}
#page-traffic .user{min-width:0}
#page-traffic .dot{flex:none}
#page-traffic .tile{width:100%;min-width:0}
#page-traffic .line{grid-template-columns:1.15fr 1.6fr 1fr 1fr 1fr 58px}
#page-traffic #ua-notice:not(:empty){display:block;margin:0 0 12px;color:var(--gold)}
#page-traffic #ua-list{scroll-margin-top:16px}
#page-traffic .rank b{text-align:left}
#page-traffic .rank .who{text-align:start}
#page-traffic .legend{gap:5px}
#page-traffic .tableHead{flex-wrap:wrap;gap:8px}
#page-traffic .tools{gap:7px}
#page-traffic .tools>*{margin:0}
#page-traffic #ua-sort{padding:1px 7px;min-height:40px;line-height:normal}
#page-traffic .user .ka-flag,#page-traffic .rank .ka-flag{margin:0 4px}
#page-traffic .rank .who{padding:0 3px}
#page-traffic .rank .n{flex:none}
#page-traffic .rank b{flex:none}
#page-traffic .tile{font-size:14px}
#page-traffic .user b{min-width:0}
#page-traffic .usage{overflow-wrap:anywhere}
#page-traffic .rank .who{display:block}
#page-traffic .legend span{text-align:start}
@media(max-width:730px){
 #page-traffic .tools{display:grid;grid-template-columns:minmax(0,1fr) auto;gap:7px}
 #page-traffic .tools #ua-search{grid-column:1/-1;width:100%}
 #page-traffic .tools #ua-sort{max-width:none;width:100%}
}

#page-traffic #ua-empty[hidden]{display:none}
#dashboard-page .main{min-width:0}
#dashboard-page .main.ua-open>div:first-child{display:none!important}
body[dir=ltr] #page-traffic .rail{direction:ltr}
body[dir=ltr] #page-traffic .rank b{text-align:right}
body[dir=ltr] #page-traffic .dot{margin:0 7px 0 0}
body.light-mode #page-traffic{--ua-card:#fff;--ua-rail:#eae7f3;--line:#d7d6e3;--muted:#625d72;color:#262235;--gold:#a65413;--lav:#7349ac;color-scheme:light}
body.light-mode #page-traffic .tile,body.light-mode #page-traffic .box,body.light-mode #page-traffic .ring .core{background:var(--ua-card)}
body.light-mode #page-traffic .tile span,body.light-mode #page-traffic button,body.light-mode #page-traffic .legend,body.light-mode #page-traffic .thead,body.light-mode #page-traffic footer,body.light-mode #page-traffic .pill,body.light-mode #page-traffic .warn,body.light-mode #page-traffic .ua-expired{color:#403853}
body.light-mode #page-traffic input,body.light-mode #page-traffic select,body.light-mode #page-traffic .edit,body.light-mode #page-traffic .filter .on{color:#28243c;background:#efebf8;border-color:#c6bada}
body.light-mode #page-traffic .line{border-color:var(--line)}
body.light-mode #page-traffic .filter .on{background:#e8defb}
body.light-mode #page-traffic .tile .icon{color:#65449b}
body.light-mode #page-traffic .legend:hover{background:#eee8fb}
body.light-mode #page-traffic .warn{color:#94570d}
body.light-mode #page-traffic .ua-expired{color:#b72c4d}
@media(max-width:960px){#page-traffic .line{grid-template-columns:1.1fr 1.4fr 1fr 1fr .9fr 48px}}
@media(max-width:730px){
 #page-traffic .line{grid-template-columns:minmax(0,1fr) auto auto}
 #page-traffic .thead{display:none}
 #page-traffic .brand span{font-size:14px}
 #page-traffic .brand img{width:35px;margin-right:4px}
 #page-traffic .tools #ua-reset{flex:0 0 auto}
 #page-traffic .tools select{max-width:44%}
 #page-traffic .tools input{font-size:14px}
 #page-traffic #ua-list{scroll-margin-top:80px}
 #page-traffic .tile b{font-size:17px}
 #page-traffic .tiles{gap:8px}
 #page-traffic .tile{padding:9px}
 #page-traffic .tile .stat{gap:3px}
 #page-traffic .tile span{font-size:11px}
 #page-traffic .rank .who{width:80px}
 #page-traffic .rank b{width:70px}
 #page-traffic .graphs .row{flex-wrap:wrap}
 #page-traffic .rank .n{width:17px}
 #page-traffic .rank .ka-flag{width:16px}
}
</style>
<style>
#dashboard-page .main.kn-open>div:first-child{display:none!important}
#page-nodes{--kn-base:#14141c;--kn-edge:#33333f;--kn-sub:#b7b4cb;--kn-main:#f5f4fa;--kn-purple:#d6bbff;--kn-btn:#281e3c;--kn-green:#69e1bf;--kn-red:#ff839b;--kn-idle:#ffc37c;color:var(--kn-main);font:14px/1.65 Inter,Vazirmatn,Tahoma,'Noto Sans Arabic',sans-serif;padding-bottom:20px}
body.light-mode #page-nodes{--kn-base:white;--kn-edge:#dcd6eb;--kn-main:#211c36;--kn-sub:#595366;--kn-purple:#6635a2;--kn-btn:#eee8ff;--kn-green:#0c735c;--kn-red:#b62b4d;--kn-idle:#815111}
#page-nodes .kn-top,#page-nodes .kn-title,#page-nodes .kn-ops,#page-nodes .kn-logo,#kn-stats>div,#page-nodes .kn-row,#page-nodes .kn-actions,#page-nodes .kn-label,#page-nodes .kn-who,#kn-legend,#page-nodes .kn-state{display:flex;align-items:center;gap:9px;min-width:0}
#page-nodes .kn-top,#kn-stats>div,#page-nodes .kn-row,#kn-legend{justify-content:space-between}
#page-nodes .kn-top{margin-bottom:18px}
#page-nodes .kn-title{flex-wrap:wrap}
#page-nodes h2{font-size:23px}
#page-nodes .kn-logo{margin-inline:0 14px;white-space:nowrap;font:700 18px 'Noto Sans CJK JP',Meiryo,sans-serif;letter-spacing:2px}
#kn-raven{width:49px}
#page-nodes button{cursor:pointer;font-weight:600;line-height:1.65;font-family:inherit;font-size:13px;padding:7px 13px;color:var(--kn-purple);border:1px solid #8662b766;border-radius:9px;background:var(--kn-btn);white-space:nowrap}
#page-nodes button:hover,#page-nodes button:focus-visible{border-color:var(--kn-purple)}
#page-nodes button:disabled{opacity:.55;cursor:wait}
#page-nodes .kn-ops{gap:22px}
#kn-caption,#kn-legend,#page-nodes .kn-detail,#page-nodes .kn-code{color:var(--kn-sub);font-size:12px}
#kn-note:not(:empty){color:var(--kn-idle);margin:8px 0}
#kn-stats,#nodes-list,#page-nodes .kn-grid{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:12px}
#kn-stats{margin-bottom:16px}
#kn-stats>div,#page-nodes .kn-card{padding:13px 16px;border:1px solid var(--kn-edge);border-radius:14px;background:linear-gradient(115deg,var(--wash),transparent 60%),var(--kn-base);min-width:0}
#kn-stats b{font-size:22px;color:var(--hue)}
#page-nodes .kn-label:before,#page-nodes .kn-state:before{content:'';width:8px;height:8px;flex:none;border-radius:50%;background:var(--hue);box-shadow:0 0 9px var(--wash)}
#page-nodes .kn-map{background:#090a10;border:1px solid #443954;border-radius:18px;overflow-x:auto;direction:ltr;scrollbar-width:thin;scrollbar-color:#664c90 #12121a}
#kn-world{display:block;width:100%;min-width:760px;height:auto}
#kn-legend{margin:9px 0 14px;flex-wrap:wrap}
#page-nodes .kn-state{font-size:12px;color:var(--hue);white-space:nowrap;gap:5px}
#page-nodes .kn-card{padding:11px 12px}
#page-nodes .kn-who{flex:1;gap:8px}
#page-nodes .kn-who>div{min-width:0}
#page-nodes .kn-who b,#page-nodes .kn-address{display:block;white-space:nowrap;text-overflow:ellipsis;overflow:hidden}
#page-nodes .kn-who img,#node-slot-info img{width:31px;flex:none;vertical-align:middle}
#page-nodes .kn-code{display:block;font:11px/1.6 Arial;letter-spacing:1px;text-align:start}
#page-nodes .kn-address{font:12px/1.6 monospace;color:var(--kn-sub);margin:8px 0;text-align:left}
#page-nodes .kn-actions{border-top:1px solid var(--kn-edge);padding-top:9px;gap:5px;justify-content:flex-end}
#page-nodes .kn-actions button{padding:4px 8px;font-size:12px;flex:1}
#page-nodes .kn-actions button:last-child{color:var(--kn-red);background:transparent;border-color:var(--kn-edge)}
#page-nodes .kn-time{font:600 12px Arial;white-space:nowrap}
#page-nodes .kn-free{border-style:dashed}
#page-nodes .kn-free button{font-size:12px}
#kn-empty summary{cursor:pointer;color:var(--kn-purple);padding:14px 0}
#page-nodes .kn-spot{cursor:pointer}
#page-nodes .kn-spot:hover circle,#page-nodes .kn-spot:focus circle{stroke:white}
#page-nodes .kn-card:focus{outline:2px solid var(--kn-green);outline-offset:2px}
#page-nodes .kn-card{scroll-margin:96px 0}
@media(max-width:1230px){#nodes-list,#page-nodes .kn-grid{grid-template-columns:repeat(3,minmax(0,1fr))}}
@media(max-width:980px){#nodes-list,#page-nodes .kn-grid{grid-template-columns:repeat(2,minmax(0,1fr))}#kn-stats>div{padding:9px}#kn-stats{gap:7px}}
@media(max-width:690px){#kn-stats{grid-template-columns:1fr 1fr}#page-nodes .kn-top{align-items:start}#page-nodes .kn-title{display:block}#page-nodes .kn-logo{font-size:12px;margin:0;gap:3px}#kn-raven{width:30px}#page-nodes .kn-ops{gap:8px}#page-nodes #kn-test{padding:6px 9px}#kn-caption{display:block;font-size:11px}#kn-legend{gap:2px}#page-nodes h2{font-size:19px}#kn-stats b{font-size:19px}#page-nodes .kn-label{font-size:12px;gap:5px}}
@media(max-width:610px){#nodes-list,#page-nodes .kn-grid{grid-template-columns:1fr}#page-nodes .kn-actions button{padding:7px 10px}#page-nodes .kn-card{padding:12px 14px}}
#page-nodes .kn-code{width:max-content}
#page-nodes .kn-row{flex-wrap:wrap}
#page-nodes .kn-who{min-width:94px}
#page-nodes .kn-state{margin-inline:3px}
#kn-toggle{display:none}
@media(max-width:770px){
 #page-nodes #kn-toggle{display:block;padding:4px 10px;margin:7px 0;font-size:12px}
 #page-nodes .kn-map:not(.kn-large) #kn-world{min-width:0}
}
@supports not (aspect-ratio:1){
 #page-nodes .kn-title h2,#page-nodes .kn-who img,#page-nodes .kn-label:before,#page-nodes .kn-state:before,#page-nodes .kn-actions button,#page-nodes .kn-ops button{margin-inline-end:7px}
}
#nodes-badge{direction:ltr;top:1px;right:50%;transform:translateX(50%);padding:0 4px;line-height:14px;height:14px;font-size:9px;pointer-events:none}
@media(max-width:760px){#nodes-badge{right:6%;transform:none}}
</style>
<style>
#dashboard-page .main.ks-open>div:first-child{display:none!important}
#page-security{--paper:#13131d;--edge:#30303f;--dim:#b2b0c8;--fg:#f5f4ff;--vio:#c8a4ff;--aqua:#71eac7;--well:#0c0d16;--accent:#242034;--textaccent:#dbc5ff;color:var(--fg);font:14px/1.72 Inter,Vazirmatn,Tahoma,'Noto Sans Arabic',sans-serif}
body.light-mode #page-security{--paper:#fff;--edge:#dad6e7;--dim:#666077;--fg:#252039;--well:#f7f6fc;--accent:#f0eafc;--textaccent:#653a92}
#page-security .ks-head,#page-security .ks-flex,#page-security .ks-row,#page-security .ks-btn,#page-security .ks-icon,#page-security .ks-field,#page-security .ks-tools,#page-security .ks-pill{display:flex;align-items:center;gap:9px;min-width:0}
#page-security .ks-head,#page-security .ks-row{justify-content:space-between}
#page-security .ks-head{margin-bottom:18px}
#page-security h2{font-size:23px;line-height:1.55}
#page-security h3{font-size:16px}
#page-security .ks-brand{font:700 18px 'Noto Sans CJK JP',Meiryo,sans-serif;letter-spacing:2px}
#ks-logo{width:46px}
#page-security .ks-layout{display:grid;grid-template-columns:minmax(275px,30%) minmax(0,1fr);gap:16px;align-items:stretch}
#page-security .ks-stack{display:grid;gap:14px;min-width:0}
#page-security .ks-card{min-width:0;border:1px solid var(--edge);border-radius:19px;background:var(--paper);padding:17px 21px}
#page-security .ks-side{background:radial-gradient(ellipse at 50% 16%,#7451b629,transparent 55%),var(--paper);text-align:center;position:relative;overflow:hidden;padding:0 18px 16px}
#page-security .ks-hero{position:relative;display:grid;place-items:center;height:204px;margin:0 -18px 3px;background:radial-gradient(ellipse,#3b6a773d,transparent 69%),linear-gradient(120deg,#121725,#191628 70%);overflow:hidden}
#page-security .ks-hero>svg{width:100%;height:202px}
#page-security .ks-hero img{position:absolute;width:85px;top:50%;left:50%;transform:translate(-50%,-55%);filter:drop-shadow(0 4px 10px #56ffc642)}
#page-security .ks-hero:after{content:'';position:absolute;bottom:0;left:0;right:0;height:22px;background:linear-gradient(transparent,var(--paper))}
#page-security .ks-caption{font-size:12px;color:var(--dim)}
#page-security .ks-side h3{font-size:19px;margin-bottom:11px}
#page-security .ks-line{padding:12px 0;border-top:1px solid var(--edge);font-size:13px;text-align:start}
#page-security .ks-line svg{color:#ad91e9;flex:none}
#page-security .ks-pill{justify-content:center;font-size:12px;font-weight:600;border-radius:18px;padding:3px 11px;color:var(--textaccent);background:var(--accent);white-space:nowrap}
#page-security .ks-pill.ok{color:#7ef1cd;background:#10332b}
#page-security .ks-pill.ok:before{content:'';width:6px;height:6px;border-radius:50%;background:var(--aqua);box-shadow:0 0 7px #72edc576}
#page-security .ks-icon{justify-content:center;background:#302547;color:#d1b3ff;border-radius:12px;width:35px;height:35px}
#page-security .ks-blue{background:#142f48;color:#79cbff}
#page-security .ks-grid{display:grid;grid-template-columns:1fr 1fr;gap:10px 13px;margin:12px 0}
#page-security .ks-control{min-width:0}
#page-security .ks-control label{font-size:12px;color:var(--dim);font-weight:600;display:block;margin-bottom:4px}
#page-security .ks-control:first-child{grid-column:1/-1}
#page-security .ks-field{border:1px solid var(--edge);border-radius:10px;background:var(--well);overflow:hidden;direction:ltr}
#page-security .ks-field:focus-within{border-color:#a987ea;box-shadow:0 0 0 2px #a987ea1c}
#page-security input,#page-security select,#page-security button{font-family:inherit;color:inherit;font-size:13px;min-width:0}
#page-security .ks-field input{padding:8px 11px;height:39px;border:none;outline:none;background:transparent;flex:1;width:100%;font:14px Arial}
#page-security .ks-field input::placeholder{color:var(--dim);font:12px Vazirmatn,Tahoma,'Noto Sans Arabic',sans-serif}
#page-security button{cursor:pointer}
#page-security .ks-eye{display:grid;place-items:center;background:transparent;border:none;height:38px;width:39px;color:var(--dim);flex:none}
#page-security .ks-eye[aria-pressed=true]{color:#bd92ff}
#page-security .ks-btn,#page-security .ks-tools select,#ks-q{border:1px solid var(--edge);border-radius:10px;background:var(--well);font-weight:600;padding:7px 14px;justify-content:center;line-height:1.65}
#page-security .ks-btn:hover,#page-security .ks-tools select:hover,#page-security button:focus-visible{border-color:#c4a6ff;outline:1px solid #bb96ff}
#page-security .ks-save{background:var(--vio);color:#231331;border-color:transparent}
#page-security .ks-green{background:var(--aqua);color:#07261e;border-color:transparent;width:100%;margin-top:6px}
#page-security button:disabled{cursor:default;opacity:.55}
#page-security .ks-toggle{-webkit-appearance:none;appearance:none;width:37px;height:21px;border-radius:20px;position:relative;background:#525264;border:0;cursor:pointer;flex:none}
#page-security .ks-toggle:checked{background:var(--aqua)}
#page-security .ks-toggle:before{content:'';background:#edeaf6;position:absolute;top:3px;left:3px;width:15px;height:15px;border-radius:50%;transition:transform .18s}
#page-security .ks-toggle:checked:before{background:#122824;transform:translateX(16px)}
#page-security .ks-hint{font-size:12px;color:var(--dim)}
#ks-strength{display:flex;gap:4px;direction:ltr;width:88px}
#ks-strength i{height:4px;flex:1;background:#454257;border-radius:4px}
#page-security .ks-log{margin-top:15px}
#page-security .ks-tools{flex-wrap:wrap;justify-content:flex-end}
#page-security .ks-tools select,#page-security #ks-q,#page-security .ks-tools button{font-weight:400;font-size:12px;padding:4px 10px;height:34px}
#page-security #ks-q{width:155px}
#page-security .ks-log-head{flex-wrap:wrap;gap:12px}
#page-security #log-container{margin-top:13px;border:1px solid var(--edge);background:#090b12;color:#e2e0ed;overflow:auto;border-radius:12px;min-height:140px;max-height:272px;padding:8px 14px;scrollbar-width:thin;scrollbar-color:#4d4562 transparent;direction:ltr}
#page-security .ks-event{display:grid;grid-template-columns:79px 85px minmax(0,1fr);align-items:baseline;font:13px/1.65 monospace;gap:8px;padding:6px 0;border-bottom:1px solid #ffffff0b}
#page-security .ks-event time{font-size:12px;color:#a3a1b8}
#page-security .ks-event b{font-size:11px;color:#83bfff}
#page-security .ks-event .WARNING{color:#ffc477}
#page-security .ks-event .ERROR,#page-security .ks-event .CRITICAL{color:#ff849a}
#page-security .ks-event .DEBUG{color:#c4a3ff}
#page-security .ks-event span{overflow-wrap:anywhere;white-space:pre-wrap}
#page-security .ks-log.ks-big{position:fixed;inset:9px;top:9px;bottom:9px;left:9px;right:9px;z-index:250;margin:0;display:flex;flex-direction:column}
#page-security .ks-big #log-container{flex:1;max-height:none;min-height:0}
#page-security .ks-muted{padding:28px 0;text-align:center;color:#c3bed0;font:13px Vazirmatn,Tahoma,'Noto Sans Arabic',sans-serif}
#dashboard-page .main.ks-open{z-index:1}
#dashboard-page .main.ks-expanded{z-index:9999}
#page-security.active{animation:none}
#page-security .ks-private .ks-event span{font-size:0}
#page-security .ks-private .ks-event span:before{content:'••••••••';font-size:14px;color:#938da6}
@media(max-width:980px){#page-security .ks-layout{grid-template-columns:255px minmax(0,1fr)}#page-security .ks-card{padding:14px}#page-security .ks-side{padding-top:0}#page-security .ks-row{flex-wrap:wrap}#page-security .ks-hero{height:175px}#page-security .ks-hero>svg{height:175px}#page-security .ks-hero img{width:70px}}
@media(max-width:760px){#page-security .ks-layout{grid-template-columns:1fr}#page-security .ks-hero{height:159px}#page-security .ks-hero>svg{height:160px}#page-security .ks-hero img{width:65px}#page-security .ks-line{padding:10px 0}#page-security .ks-tools{justify-content:flex-start;width:100%}#page-security .ks-tools #ks-q{width:100%;flex-basis:100%}#page-security .ks-event{grid-template-columns:80px 1fr;gap:2px}#page-security .ks-event span{grid-column:1/-1}#page-security .ks-tools select{flex:1}#page-security .ks-brand{font-size:13px}#ks-logo{width:34px}#page-security h2{font-size:20px}}
@media(max-width:480px){#page-security .ks-grid{grid-template-columns:1fr}#page-security .ks-end .ks-btn{width:100%}#page-security .ks-end{gap:11px}#page-security .ks-head .ks-caption{display:none}#page-security .ks-tools button{padding:5px 7px}}
@supports not (aspect-ratio:1){#page-security .ks-flex>*+*,#page-security .ks-tools>*+*,#page-security .ks-pill:before{margin-inline-start:8px}#page-security .ks-pill:before{margin-inline-end:7px}}
#page-security .ks-field #ks-notify{background:#525264;cursor:pointer}
#page-security .ks-field #ks-notify:checked{background:var(--aqua)}
#page-security .ks-tools select{line-height:normal}
#page-security .ks-field input:focus-visible{outline:none}

#dashboard-page .main.kp-open>div:first-child{display:none!important}
#page-settings{max-width:1070px;margin-inline:auto;--jade:#79eac6;--iris:#caa7ff;--tint:#77edcb10}
.light-mode #page-settings{--jade:#007456;--iris:#693ea7;--tint:#0074560d}
.kp-wrap,.kp-pair,.kp-role{display:grid;gap:18px;grid-template-columns:minmax(300px,1fr) minmax(0,1.98fr);align-items:start}
#page-settings .card{padding:22px;min-width:0;margin:0;border-radius:21px}
body:not(.light-mode) #page-settings .card{background:radial-gradient(ellipse 66% 240px at 100% 0%,#251b3655,transparent),#101015;border-color:#302d3e;box-shadow:0 15px 42px #0003}
#page-settings h3{font-size:16px;margin:0 0 16px;display:flex;align-items:center}
#page-settings h3 svg{color:var(--iris);margin-inline-end:9px}
#page-settings aside h3 svg,.kp-connection h3 svg{color:var(--jade)!important}
.kp-art{margin:-22px -22px 17px;border-radius:20px 20px 0 0;background:radial-gradient(ellipse at 20% 15%,#39ffc222,transparent 60%),radial-gradient(ellipse at 90% 90%,#9e60ff27,transparent 63%),#0e1018;overflow:hidden}
.kp-art svg{display:block}
.kp-role{grid-template-columns:1fr;gap:10px}
.kp-role label{display:grid;align-items:center;grid-template-columns:30px auto;row-gap:4px;border:1px solid var(--border);border-radius:13px;cursor:pointer;padding:13px;transition:background .18s}
.kp-role input{grid-row:1/3;accent-color:var(--jade);width:16px;height:16px}
.kp-role label.chosen{background:var(--tint);border-color:#43987f}
.kp-role label.chosen strong,#prole-status{color:var(--jade)}
.kp-role span,.kp-line,.kp-wrap p,#kp-pending{font-size:12px;color:var(--text2)}
.kp-line,.kp-end,.kp-token{display:flex;align-items:center;justify-content:space-between}
.kp-line,.kp-end,#prole-token-section h3{padding-top:17px;border-top:1px solid var(--border);margin-top:19px}
#prole-status{padding:4px 11px;border-radius:20px;background:var(--tint)}
.kp-pair{grid-template-columns:1fr 1fr;margin-bottom:15px}
#page-settings .fl{display:block;font-size:12px;margin-bottom:7px}
#page-settings :is(.fi,.fs,.btn){min-height:41px;min-width:0;border-radius:11px}
#page-settings .fi,#page-settings .fs{width:100%;min-width:0;min-height:42px;border-radius:11px}
.kp-country{position:relative;direction:ltr}
#page-settings .kp-country select{padding-left:50px}
#kp-flag{position:absolute;top:50%;left:13px;transform:translateY(-50%);pointer-events:none}
#kp-flag img{width:25px;height:17px;display:block;border-radius:4px}
.kp-token input{flex:1}
#page-settings .btn{padding:10px 15px;border-radius:11px;justify-content:center}
.kp-token button{margin-inline-start:8px}
.kp-wrap p{margin:9px 0 0}
#kp-pending{color:var(--iris)}
#page-settings #prole-save-btn{margin-inline-start:auto;background:linear-gradient(110deg,#76ecc5,#a0e5d9);color:#08261f;font-weight:800}
#prole-save-btn svg{margin-inline-end:5px}
#page-settings #prole-save-btn:disabled{opacity:.55}
@media(max-width:860px){.kp-wrap{grid-template-columns:100%}.kp-role{grid-template-columns:1fr 1fr}.kp-art svg{height:128px}}
@media(max-width:560px){.kp-pair{grid-template-columns:100%}#page-settings .card{padding:16px}.kp-art{margin:-16px -16px 12px}.kp-role label{padding:9px;grid-template-columns:22px auto}.kp-token,.kp-end{flex-wrap:wrap}.kp-token input{flex:1 0 100%;margin-bottom:10px}.kp-token button{margin:0}.kp-end button{width:100%}#kp-pending{margin-bottom:8px}}
@media(min-width:861px){
#page-settings .kp-wrap{grid-template-columns:100%;gap:15px}
#page-settings aside.card{display:grid;grid-template-columns:33% 1fr auto;grid-template-rows:auto 1fr;column-gap:16px;align-items:center;padding:0;overflow:hidden}
.kp-art{grid-column:1;grid-row:1/3;margin:0;border-radius:0;height:100%}
.kp-art svg{height:159px}
#page-settings aside h3{grid-row:1;grid-column:2;margin:15px 0 0}
.kp-line{grid-row:1;grid-column:3;padding:0;margin:15px 0 0;margin-inline-end:22px;border:none}
#prole-status{margin-inline-start:10px}
.kp-role{grid-row:2;grid-column:2/4;grid-template-columns:1fr 1fr;margin-inline-end:22px}
#page-settings .kp-wrap>div.card{padding:18px 22px}
#page-settings .kp-wrap>div h3{margin-bottom:12px}
.kp-pair{margin-bottom:12px}
.kp-end,#prole-token-section h3{margin-top:14px;padding-top:14px}
#prole-token-section .kp-connection{display:grid;grid-template-columns:2fr 1fr;column-gap:18px;align-items:end}
.kp-connection .kp-pair{margin:0}
.kp-connection h3{grid-column:1/-1}
}
</style>
</head>
<body>
<div class="bg-fixed"></div>
<div class="grid-fixed"></div>
<div class="panel-stars" id="panel-stars"></div>
<div class="toast" id="toast"></div>

<!-- LOGIN PAGE -->
<div id="login-page" class="login-pending" style="width:100%">
  <div class="login-stars" id="login-stars"></div>
  <div class="login-wrap">
    <svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 144 120" width="144" height="120" class="karasu-mark" aria-hidden="true" focusable="false">
  <defs>
    <linearGradient id="kr-edge" gradientUnits="userSpaceOnUse" x1="38" y1="17" x2="79" y2="102">
      <stop stop-color="#64efbc"/><stop offset=".43" stop-color="#caf8ef"/><stop offset=".75" stop-color="#bc9bff"/><stop offset="1" stop-color="#9952ed"/>
    </linearGradient>
    <linearGradient id="kr-ink" gradientUnits="userSpaceOnUse" x1="42" y1="10" x2="67" y2="104">
      <stop stop-color="#19483f"/><stop offset=".33" stop-color="#101b22"/><stop offset=".59" stop-color="#0b0b13"/><stop offset="1" stop-color="#281641"/>
    </linearGradient>
    <linearGradient id="kr-quill" x1="0" y1="1" x2=".8" y2=".2">
      <stop stop-color="#af74ff"/><stop offset="1" stop-color="#9271ed" stop-opacity="0"/>
    </linearGradient>
  </defs>
  <path fill="url(#kr-ink)" stroke="url(#kr-edge)" stroke-width="2.5" stroke-linejoin="round" d="M7 80C20 63 20 39 33 24C49 5 76 4 94 30C117 35 132 44 138 61Q126 55 105 57L88 60Q79 69 81 85L74 80Q71 98 54 112L57 94L34 105L44 84L17 95L29 71Z"/>
  <path fill="#6beec3" d="M22 58Q36 5 72 17C48 15 37 38 22 58Z"/>
  <path fill="#5fbdad" opacity=".58" d="M30 59Q45 23 67 22Q48 28 30 59Z"/>
  <path fill="url(#kr-quill)" d="M19 90L64 42Q52 72 19 90M37 100L74 53Q65 83 37 100M56 108L76 67Q72 95 56 108"/>
  <path fill="#0a0c12" d="M49 42Q73 26 94 30L86 52L54 54L64 43Z"/>
  <path fill="url(#kr-edge)" d="M92 32Q119 37 134 56Q111 44 84 47Z"/>
  <path fill="#355459" d="M88 44L98 36L104 38L96 39Z"/>
  <path fill="#aca4cc" d="M84 51Q108 48 129 54Q109 52 88 58Z"/>
  <path fill="#68fac1" d="M61 36Q72 36 82 41Q69 51 61 36Z"/>
  <circle cx="72" cy="40" r="3" fill="#091315"/><circle cx="73.4" cy="39.4" r="1.15" fill="white"/>
</svg>
    <div class="login-box">
      <div class="login-logo">
        <div class="login-title" lang="ja">カラス</div>
        <div class="login-sub">Enter your password to continue</div>
      </div>
      <div class="fg">
        <label class="fl" for="login-pw">PASSWORD</label>
        <div class="kr-password">
          <input class="fi" type="password" id="login-pw" autocomplete="off" autocapitalize="off" autocorrect="off" spellcheck="false" readonly data-lpignore="true" data-1p-ignore data-bwignore aria-describedby="kr-caps login-err" placeholder="">
          <button type="button" id="kr-eye" aria-label="نمایش رمز" aria-controls="login-pw" aria-pressed="false">
            <svg width="19" height="19" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">
              <path d="M2 12Q6 5 12 5T22 12Q18 19 12 19T2 12Z"/><circle cx="12" cy="12" r="3"/><path class="kr-slash" d="M3 3L21 21"/>
            </svg>
          </button>
        </div>
        <div id="kr-caps" role="status" dir="rtl" hidden>⇪ کلید <bdi>Caps Lock</bdi> روشن است.</div>
      </div>
      <button type="button" id="kr-submit" class="btn btn-gold" aria-busy="false" onclick="doLogin()" style="width:100%;justify-content:center;padding:12px;margin-top:6px">LOGIN</button>
      <div id="login-err" dir="rtl" role="alert" style="color:var(--red);font-size:12px;margin-top:10px;text-align:center;display:none">Invalid password</div>
    </div>
  </div>
</div>

<!-- DASHBOARD -->
<div id="dashboard-page" style="display:none;width:100%">

  <!-- MOBILE HEADER -->
  <div class="mob-hd">
    <div class="mob-tl-group">
      <button class="theme-toggle" onclick="toggleTheme()" id="theme-btn-mob">🌙</button>

    </div>
    <span lang="ja" dir="ltr" style="font-family:'Cinzel',serif;font-size:16px;font-weight:700;color:var(--gold);letter-spacing:2px">カラス</span>
  </div>

  <!-- SIDEBAR -->
  <aside class="sidebar" id="sb">

    <nav class="sb-nav">
      <button class="nav-item active" data-page="dashboard">
        <svg class="nav-icon" aria-hidden="true" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.65" stroke-linecap="square" stroke-linejoin="miter" overflow="visible"><path d="M12 2l9 5-9 5-9-5z M3 12l9 5 9-5M3 17l9 5 9-5"/></svg>
        <span class="nav-label" data-en="Dashboard" data-fa="داشبورد">Dashboard</span>
      </button>
      <button class="nav-item" data-page="inbounds">
        <svg class="nav-icon" aria-hidden="true" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.65" stroke-linecap="square" stroke-linejoin="miter" overflow="visible"><path d="M3 14l4-4h2M15 10h2l4 4v6H3z M12 2v12m-4-4 4 4 4-4"/></svg>
        <span class="nav-label" data-en="Inbounds" data-fa="اینباندها">Inbounds</span>
        <span class="nav-badge" id="nb">0</span>
      </button>
      <button class="nav-item" data-page="traffic">
        <svg class="nav-icon" aria-hidden="true" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.65" stroke-linecap="square" stroke-linejoin="miter" overflow="visible"><path d="M2 13h5l4-10 4 17 3-7h4 M17 6h4v4"/></svg>
        <span class="nav-label" data-en="Analytics" data-fa="تحلیل">تحلیل</span>
      </button>
      <button class="nav-item" data-page="addresses">
        <svg class="nav-icon" aria-hidden="true" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.65" stroke-linecap="square" stroke-linejoin="miter" overflow="visible"><path d="M12 2l8 4.8v9.5L12 22l-8-5.7V6.8z M8 12l3 3 5-6"/></svg>
        <span class="nav-label" data-en="Clean IP" data-fa="آی‌پی تمیز">Clean IP</span>
      </button>
      <button class="nav-item" data-page="nodes">
        <svg class="nav-icon" aria-hidden="true" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.65" stroke-linecap="square" stroke-linejoin="miter" overflow="visible"><path d="M12 9v3l-5 3m5-3 5 3 M12 2l3.5 3.5L12 9 8.5 5.5zM6 14l3.5 3.5L6 21l-3.5-3.5zM18 14l3.5 3.5L18 21l-3.5-3.5z"/></svg>
        <span class="nav-label" data-en="Nodes" data-fa="نودها">نودها</span>
        <span class="nav-badge" id="nodes-badge" style="display:none">0</span>
      </button>
      <button class="nav-item" data-page="security">
        <svg class="nav-icon" aria-hidden="true" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.65" stroke-linecap="square" stroke-linejoin="miter" overflow="visible"><path d="M12 2l8 3v9l-8 8-8-8V5z M12 7l2.5 3-2.5 3-2.5-3zM12 13v3"/></svg>
        <span class="nav-label" data-en="Security" data-fa="امنیت">Security</span>
      </button>
      <button class="nav-item" data-page="settings">
        <svg class="nav-icon" aria-hidden="true" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.65" stroke-linecap="square" stroke-linejoin="miter" overflow="visible"><path d="M3 7h9m6 0h3M3 17h3m6 0h9 M15 4l3 3-3 3-3-3zM9 14l3 3-3 3-3-3z"/></svg>
        <span class="nav-label" data-en="Settings" data-fa="تنظیمات">Settings</span>
      </button>
      <button class="nav-item logout-mob" onclick="doLogout()">
        <svg class="nav-icon" aria-hidden="true" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.65" stroke-linecap="square" stroke-linejoin="miter" overflow="visible"><path d="M13 3H4v18h9 M9 12h12m-5-5 5 5-5 5"/></svg>
        <span class="nav-label" data-en="Logout" data-fa="خروج">Logout</span>
      </button>
    </nav>
    <div class="sb-bottom">

    </div>
  </aside>
    <!-- Logout button below sidebar -->
    <button class="logout-float" onclick="doLogout()" title="خروج">
      <svg width="14" height="14" aria-hidden="true" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.65" stroke-linecap="square" stroke-linejoin="miter" overflow="visible"><path d="M13 3H4v18h9 M9 12h12m-5-5 5 5-5 5"/></svg>
      <span>خروج</span>
    </button>


  <!-- MAIN CONTENT -->
  <main class="main">                    <div style="text-align:center;padding:0 0 0 0;margin-top:-60px;margin-bottom:-80px;">
      <img src="/client/logo.png" alt="Karasu" onerror="this.onerror=null;this.classList.add('kr-logo-fallback');this.src=document.querySelector('link[rel=icon]').href" style="max-width:470px;width:100%;height:auto;filter:drop-shadow(0 0 20px rgba(59,130,246,0.5));">
    </div>

    <!-- Dashboard -->
    <section class="page active" id="page-dashboard">
      <div class="page-header">
        <div>
          <div class="page-title" data-en="Dashboard" data-fa="داشبورد">Dashboard</div>
        </div>
      </div>

      <div class="alerts-box" id="alerts-box">
        <div class="alerts-title">
          <span>⚠️</span>
          <span data-en="SYSTEM WARNINGS" data-fa="هشدارهای سیستم">SYSTEM WARNINGS</span>
        </div>
        <div id="alerts-list"></div>
      </div>

      <!-- DASHBOARD STATS -->
      <div class="dash-stats">
        <div class="dash-info-card">
          <div class="dash-info-item">
            <div class="di-label" data-en="Inbounds" data-fa="اینباندها">اینباندها</div>
            <div class="di-val" id="sv-links">-</div>
          </div>
          <div class="dash-info-divider"></div>
          <div class="dash-info-item">
            <div class="di-label" data-en="Uptime" data-fa="آپتایم">آپتایم</div>
            <div class="di-val" id="sv-uptime">-</div>
          </div>
          <div class="dash-info-divider"></div>
          <div class="dash-info-item">
            <div class="di-label" data-en="Online" data-fa="آنلاین">آنلاین</div>
            <div class="di-val" id="sv-online">—</div>
          </div>
        </div>
        <div class="dash-circles">
          <div class="circle-stat" role="img" tabindex="0">
            <svg viewBox="0 0 100 100">
              <circle class="cs-bg" cx="50" cy="50" r="42"/>
              <circle class="cs-fill" cx="50" cy="50" r="42" pathLength="100" id="cpu-circle" stroke="#4ade80"/>
            </svg>
            <span class="kr-reading" aria-hidden="true"></span>
            <div class="circle-center">
              <div class="circle-val" id="cpu-v">—</div>
              <div class="circle-label" data-en="CPU" data-fa="CPU">CPU</div>
            </div>
          </div>
          <div class="circle-stat" role="img" tabindex="0">
            <svg viewBox="0 0 100 100">
              <circle class="cs-bg" cx="50" cy="50" r="42"/>
              <circle class="cs-fill" cx="50" cy="50" r="42" pathLength="100" id="mem-circle" stroke="#fbbf24"/>
            </svg>
            <span class="kr-reading" aria-hidden="true"></span>
            <div class="circle-center">
              <div class="circle-val" id="mem-v">—</div>
              <div class="circle-label" data-en="RAM" data-fa="RAM">RAM</div>
            </div>
          </div>
        </div>
      </div>

      <div class="card kr-traffic">
        <div class="kr-chart-head">
          <div class="card-title"><svg width="22" height="22" viewBox="0 0 24 24" stroke="currentColor" stroke-linecap="round" stroke-linejoin="round" stroke-width="1.8" fill="none" aria-hidden="true"><path d="M2 13h5l3-9 4 16 3-10 2 3h3"/></svg><span data-en="Network traffic" data-fa="ترافیک شبکه">ترافیک شبکه</span></div>
          <div role="group" aria-label="Traffic range" class="kr-tabs">
            <button data-hours="1" aria-pressed="false" data-en="1 hour" data-fa="۱ ساعت">۱ ساعت</button>
            <button data-hours="6" aria-pressed="false" data-en="6 hours" data-fa="۶ ساعت">۶ ساعت</button>
            <button data-hours="24" aria-pressed="true" data-en="24 hours" data-fa="۲۴ ساعت">۲۴ ساعت</button>
            <button data-hours="168" aria-pressed="false" data-en="7 days" data-fa="۷ روز">۷ روز</button>
          </div>
        </div>
        <div class="kr-meta">
          <div class="kr-total" title="Asia/Tehran"><span data-en="Today" data-fa="مصرف امروز">مصرف امروز</span><b id="kr-today">–</b></div>
          <div class="kr-total"><span data-fa="کل ترافیک" data-en="Total traffic">کل ترافیک</span><b id="t-tr">–</b></div>
          <div class="kr-total"><span data-fa="کل درخواست‌ها" data-en="Total requests">کل درخواست‌ها</span><b id="t-rq">–</b></div>
          <div class="kr-legend"><span class="kr-down" data-en="Download" data-fa="دانلود">دانلود</span><span class="kr-up" data-en="Upload" data-fa="آپلود">آپلود</span></div>
        </div>
        <div class="chart-container"><canvas id="tc" role="img" aria-label="Download / Upload"></canvas><div id="kr-empty" role="status"><span>…</span></div></div>
      </div>
    </section>

    <!-- Inbounds -->
    <section class="page" id="page-inbounds">
      <div class="page-header">
        <div>
          <div class="page-title"><span data-en="Inbounds" data-fa="اینباندها">Inbounds</span><span id="ki-count">0</span></div>
        </div>
        <div class="ki-top-actions">
          <button class="btn" type="button" id="shared-open"><svg viewBox="0 0 48 26" width="25" height="22" aria-label="Cloudflare" role="img"><path fill="#ff8516" d="M1 24a8 8 0 0 1 8-9 6 6 0 0 1 9-6A12 12 0 0 1 40 16l-6 8Z"/><path fill="#ffb139" d="M31 24l4-8a7 7 0 0 1 12 8Z"/><path fill="white" d="M10 19l18-1 4-4-2 5 9 1-10 1-3 3 1-4Z"/></svg><span data-fa="کانفیگ خارجی" data-en="External configs">کانفیگ خارجی</span></button>
          <button type="button" id="ki-refresh" class="btn" onclick="kiRefresh(true)" aria-controls="ki-sync-status" aria-busy="false">
            <svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linejoin="miter" aria-hidden="true"><path d="M21 4v6h-6M3 20v-6h6M21 10l-6-6H8L3 9m0 5 6 6h7l5-5"/></svg>
            <span data-fa="به‌روزرسانی" data-en="Refresh">Refresh</span>
          </button>
          <button class="btn btn-gold" onclick="showAddMo()" data-en="+ Add" data-fa="+ افزودن">+ Add</button>
        </div>
      </div>
      <div id="ki-sync-status" role="status" aria-live="polite" aria-atomic="true"></div>
      <div class="tb">
        <div class="search-wrap">
          <svg width="15" height="15" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><circle cx="11" cy="11" r="8"/><line x1="21" y1="21" x2="16.65" y2="16.65"/></svg>
          <input id="srch" data-ph-en="Search name…" data-ph-fa="جستجوی نام…" placeholder="Search name…" oninput="filterLinks()">
        </div>
        <div class="filter-chips">
          <button class="chip active" data-filter="all" onclick="setFilter('all',this)" data-en="All" data-fa="همه">All</button>
          <button class="chip" data-filter="active" onclick="setFilter('active',this)" data-en="Active" data-fa="فعال">Active</button>
          <button class="chip" data-filter="off" onclick="setFilter('off',this)" data-en="Off" data-fa="غیرفعال">Off</button>
        </div>
      </div>
      <div class="kr-list-shell">
        <div class="d-cards" id="dcards"></div>
        <div class="empty" id="lempty" style="display:none" data-en="No inbounds found" data-fa="هیچ اینباندی یافت نشد">No inbounds found</div>
      </div>
    </section>

    <!-- Traffic -->
    <section class="page" id="page-traffic">
  <header>
    <div><h1 data-fa="تحلیل کاربران" data-en="User analytics">تحلیل کاربران</h1></div>
    <div class="brand"><img id="ua-logo" alt="" width="48"><span lang="ja">カラス</span></div>
  </header>
  <small id="ua-notice" role="status"></small>
  <div id="ua-tiles" class="grid tiles"></div>
  <div class="grid graphs">
    <div class="box"><div class="row"><h2 data-fa="پرمصرف‌ترین کاربران" data-en="Top users">پرمصرف‌ترین کاربران</h2><small data-fa="مصرف ثبت‌شده" data-en="Recorded usage">مصرف ثبت‌شده</small></div><div id="ua-bars"></div></div>
    <div class="box"><div class="row"><h2 data-fa="وضعیت سهمیه‌ها" data-en="Quota status">وضعیت سهمیه‌ها</h2><small data-fa="تعداد کاربران" data-en="Users">تعداد کاربران</small></div>
    <div class="ring" id="ua-ring"><div class="core"><strong id="ua-total"></strong><small data-fa="کل کاربران" data-en="Total users">کل کاربران</small></div></div><div id="ua-legend"></div></div>
  </div>
  <div class="box" id="ua-list">
    <div class="row tableHead"><h2 id="ua-title"></h2><div class="tools">
      <input id="ua-search" type="search" data-ph-fa="جست‌وجوی نام کاربر" data-ph-en="Search users" aria-label="جست‌وجوی نام کاربر / Search users">
      <select id="ua-sort" aria-label="مرتب‌سازی / Sort">
        <option value="use" data-fa="بیشترین مصرف" data-en="Most usage">بیشترین مصرف</option>
        <option value="left" data-fa="کمترین حجم باقی‌مانده" data-en="Least data left">کمترین حجم باقی‌مانده</option>
        <option value="days" data-fa="نزدیک‌ترین انقضا" data-en="Earliest expiry">نزدیک‌ترین انقضا</option>
        <option value="ratio" data-fa="بیشترین درصد مصرف" data-en="Highest usage %">بیشترین درصد مصرف</option>
      </select>
      <button class="reset" id="ua-reset" data-fa="پاک کردن فیلتر" data-en="Clear filters">پاک کردن فیلتر</button>
    </div></div>
    <div id="ua-filters" class="filter"></div>
    <div class="line thead"><span data-fa="نام کاربر" data-en="User">نام کاربر</span><span data-fa="مصرف از سهمیه" data-en="Usage / quota">مصرف از سهمیه</span><span data-fa="باقی‌مانده" data-en="Remaining">باقی‌مانده</span><span data-fa="اعتبار" data-en="Validity">اعتبار</span><span data-fa="وضعیت حجم" data-en="Usage %">وضعیت حجم</span><span data-fa="ویرایش" data-en="Edit">ویرایش</span></div>
    <div id="ua-rows"></div><div id="ua-empty" class="ua-empty" hidden></div>
  </div>
  <footer data-fa="نقطهٔ سبز یعنی آنلاین در ۳۰ ثانیهٔ اخیر. مصرف هر کاربر از آخرین بازنشانی حجم محاسبه می‌شود." data-en="Green means online in the last 30 seconds. Usage is measured since each user’s last reset."></footer>
</section>

    <!-- Nodes -->
    <section class="page" id="page-nodes">
  <div class="kn-top">
    <div class="kn-title"><h2 data-fa="نودها" data-en="Nodes">نودها</h2><span id="kn-caption"></span></div>
    <div class="kn-ops"><button id="kn-test" onclick="testAllNodes()" data-fa="تست همه" data-en="Test all">تست همه</button>
      <div dir="ltr" class="kn-logo"><img alt="" id="kn-raven"><b lang="ja">カラス</b></div>
    </div>
  </div>
  <div id="kn-note" role="status"></div>
  <div id="kn-stats"></div>
  <div class="kn-map" tabindex="0" aria-label="نقشه نودها / Node map">
    <!-- Natural Earth via QGIS. Positions are approximate country locations. -->
    <svg id="kn-world" viewBox="0 0 1120 421" xmlns="http://www.w3.org/2000/svg" direction="ltr">
<defs>
<linearGradient id="kn-color" x1="0" y1=".4" x2="1" y2=".65"><stop stop-color="#48d5ac"/><stop offset=".27" stop-color="#52d4bd"/><stop offset=".54" stop-color="#9d87f0"/><stop offset=".8" stop-color="#b48aff"/><stop offset="1" stop-color="#8456df"/></linearGradient>
<linearGradient id="kn-arc"><stop stop-color="#61edc6"/><stop offset=".55" stop-color="#d9fff7"/><stop offset="1" stop-color="#bc99ff"/></linearGradient>
<radialGradient id="kn-mint"><stop stop-color="#10ffb2" stop-opacity=".17"/><stop offset="1" stop-color="#00c288" stop-opacity="0"/></radialGradient><radialGradient id="kn-violet"><stop stop-color="#8f54fd" stop-opacity=".28"/><stop offset="1" stop-color="#8049fd" stop-opacity="0"/></radialGradient>
<pattern id="kn-p" width="4" height="4" patternUnits="userSpaceOnUse"><circle cx="2" cy="2" r="1.15" fill="white"/></pattern>
<mask id="kn-dots"><rect width="1120" height="421" fill="url(#kn-p)"/></mask>
<filter id="kn-blur" x="-70%" y="-70%" width="240%" height="240%"><feGaussianBlur stdDeviation="4"/></filter>
<path id="kn-earth" d="M613.3,49.4 615.2,48.2 613.1,47.8 622.2,48.4 613.3,49.4ZM601.9,51.6 599.7,50.8 602.3,50.5 595.5,49.2 603.3,48.2 594.6,47.9 603.9,46.9 599.0,45.9 593.1,47.5 588.7,45.6 591.7,45.7 589.6,45.3 590.6,44.7 587.0,44.1 594.8,43.3 591.4,44.1 595.5,44.8 596.7,43.5 601.8,45.7 599.5,43.6 601.0,42.8 614.6,45.9 601.9,51.6ZM624.1,44.6 612.6,44.6 609.6,44.0 616.4,43.5 604.8,42.7 628.6,42.8 624.1,44.6ZM603.9,71.6 599.9,72.3 601.6,70.6 603.9,71.6ZM582.8,97.6 575.4,96.4 578.3,95.4 576.2,95.3 578.0,94.1 574.3,94.1 579.5,91.7 575.8,93.0 573.8,90.4 581.1,89.9 574.2,90.2 575.9,89.4 573.6,88.6 578.6,88.3 573.9,87.5 579.6,87.7 577.0,86.6 589.7,84.3 591.2,82.9 585.9,83.6 594.9,79.7 593.0,79.9 595.5,78.4 594.1,77.8 598.0,77.2 595.0,77.6 597.5,76.0 596.3,75.7 602.1,75.1 598.3,74.9 602.5,74.1 599.4,73.5 607.6,72.0 603.8,71.7 607.0,71.3 605.8,71.1 608.4,69.3 611.8,69.9 610.9,68.6 614.0,68.3 612.9,69.8 616.3,67.9 618.5,68.6 617.0,67.2 622.1,68.0 624.9,65.6 628.3,65.9 626.1,67.8 632.7,65.2 635.2,65.6 632.9,66.5 634.6,66.2 634.0,67.8 635.8,65.8 642.0,67.1 635.6,67.6 641.9,68.8 637.3,70.4 637.2,68.8 633.0,67.8 628.9,68.8 626.3,71.6 616.5,69.8 613.4,70.4 613.2,72.1 609.0,71.6 604.8,73.3 601.6,77.3 599.1,77.7 596.9,81.5 598.4,82.5 592.6,84.8 593.3,88.7 595.3,89.6 592.2,95.7 589.6,95.0 589.4,93.2 588.5,95.4 582.8,97.6ZM611.0,100.3 610.3,99.1 612.7,98.2 611.0,100.3ZM600.6,102.9 599.6,104.5 595.9,104.5 594.7,102.2 596.0,101.6 592.5,98.8 592.9,97.2 591.1,97.1 595.3,89.6 593.3,88.7 593.0,84.0 597.9,83.0 596.9,81.5 599.1,77.7 608.4,71.7 613.2,72.1 614.8,70.4 623.1,73.1 625.0,78.4 618.6,78.7 619.8,79.1 616.8,80.9 618.4,81.9 616.1,83.5 608.1,85.5 609.2,86.5 607.3,86.8 607.2,91.3 612.6,93.6 604.7,96.4 606.9,96.8 605.4,96.8 605.8,101.1 604.2,102.8 600.6,102.9ZM581.7,124.0 583.4,120.6 578.1,119.4 576.8,113.5 579.8,112.4 580.3,108.8 587.7,109.1 585.0,108.2 584.3,105.8 591.2,107.0 590.6,108.1 598.5,107.6 602.4,115.3 594.3,117.2 599.4,121.5 596.4,122.7 597.2,124.3 581.7,124.0ZM577.0,116.1 569.8,114.1 572.2,114.3 570.9,113.5 573.3,110.6 579.2,109.4 579.8,112.4 576.8,113.5 577.0,116.1ZM74.7,80.0 82.2,70.6 91.9,73.9 91.4,77.3 93.8,76.9 92.5,75.3 95.2,75.2 103.9,77.8 98.6,78.4 99.1,79.3 94.6,78.8 95.5,80.3 92.0,81.1 93.9,82.0 91.2,82.4 85.5,79.4 79.1,79.3 78.8,77.9 80.8,77.0 77.1,77.5 77.0,79.2 74.7,80.0ZM688.4,70.8 689.3,69.3 693.6,70.1 688.4,70.8ZM618.5,104.9 617.5,105.6 623.2,105.3 623.9,107.1 615.0,106.9 618.5,104.9ZM961.6,108.4 965.3,114.2 973.1,121.4 968.0,119.5 967.8,123.6 972.5,127.1 969.2,126.2 968.6,128.2 963.1,115.2 959.9,112.2 958.9,109.6 961.4,108.7 959.2,107.2 961.6,108.4ZM812.7,47.9 818.6,44.4 820.9,44.7 819.6,45.9 822.7,45.1 827.6,46.5 812.7,47.9ZM794.5,44.1 799.1,42.7 812.5,43.5 810.5,44.8 813.2,45.6 794.5,44.1ZM790.0,42.2 799.0,40.0 805.9,41.2 790.0,42.2ZM690.8,136.2 675.7,134.5 665.6,130.2 670.8,127.9 668.3,126.3 672.9,125.2 669.4,124.7 673.8,123.4 674.2,119.0 661.1,117.1 659.4,115.0 656.8,114.9 655.4,112.1 649.7,112.7 648.0,110.5 652.1,109.4 646.2,106.0 646.4,104.1 639.0,102.9 636.9,100.9 635.8,96.1 637.1,93.6 643.2,93.1 636.3,91.7 645.9,85.7 641.4,83.6 642.8,82.5 640.0,80.7 641.1,78.7 637.8,75.7 640.1,73.8 635.5,70.8 644.8,68.1 647.7,68.7 645.3,69.4 648.9,69.4 647.7,70.6 655.4,70.1 669.5,73.8 670.4,76.0 663.7,77.9 645.2,75.1 653.8,78.2 652.5,79.5 654.0,81.6 661.6,83.5 663.0,82.3 658.4,80.7 669.6,81.6 667.0,79.2 673.2,76.7 678.9,78.3 679.3,75.7 677.1,74.8 678.4,72.8 675.1,71.4 684.0,72.7 680.1,74.6 684.4,76.1 691.2,73.9 689.6,73.2 703.7,70.5 704.9,70.5 701.7,72.3 716.4,70.5 718.9,72.2 722.0,70.7 719.3,69.1 721.2,68.3 742.0,72.5 743.8,70.6 737.0,69.1 737.4,66.1 735.3,65.4 739.4,63.8 741.0,60.6 746.7,60.7 750.3,61.2 748.6,64.3 751.9,65.9 752.8,70.6 756.0,71.9 752.0,76.4 744.8,76.0 753.7,77.4 759.6,73.8 758.4,71.1 763.5,70.6 765.8,71.7 765.7,73.5 771.2,74.1 766.9,73.6 768.2,72.3 766.3,70.7 755.8,70.1 754.6,68.6 755.9,66.4 751.9,64.4 756.3,62.7 755.1,61.0 757.9,61.6 757.8,64.6 762.4,65.3 768.2,65.4 759.2,63.2 764.8,63.3 762.7,62.7 765.3,62.0 778.4,63.7 776.5,66.6 777.5,67.5 778.2,65.5 778.3,67.5 779.8,67.8 781.0,66.8 778.7,65.2 779.5,63.9 771.0,61.6 769.5,59.1 786.2,58.3 783.3,59.3 783.5,59.4 787.7,58.3 781.9,56.4 786.8,55.4 784.6,55.1 802.2,53.1 798.7,53.1 800.8,52.7 813.8,52.3 816.3,53.6 816.7,52.8 813.5,51.7 822.4,52.0 818.2,50.8 825.3,48.7 831.5,49.6 826.4,50.3 835.2,50.7 833.1,51.7 844.4,51.1 853.1,53.4 849.1,53.4 853.3,54.5 834.4,61.1 848.4,58.8 844.7,58.6 845.6,58.0 852.9,58.0 855.0,59.0 855.5,60.8 857.0,59.6 855.3,59.2 868.1,59.0 880.4,60.9 879.2,60.7 883.2,58.5 897.6,60.4 894.2,61.3 899.1,62.7 893.9,61.9 905.4,66.2 907.9,63.1 914.1,64.8 927.8,64.3 925.2,63.1 927.0,62.5 924.1,62.4 928.8,61.5 927.3,60.8 944.5,62.2 940.3,63.8 945.2,62.2 951.8,62.6 953.5,63.3 950.6,63.8 961.9,66.0 979.5,65.9 982.7,67.2 982.9,68.6 988.2,70.4 988.5,69.3 994.1,68.6 1004.1,68.6 1013.6,71.1 1014.4,70.4 1010.7,69.0 1010.5,67.6 1025.9,68.3 1037.7,70.5 1045.6,80.4 1031.6,81.3 1039.7,81.1 1049.3,86.4 1041.9,85.8 1028.7,93.2 1024.6,91.4 1017.7,93.4 1017.0,91.8 1013.9,93.5 1010.2,92.9 1008.8,97.8 1013.1,98.7 1013.0,101.1 1015.6,102.5 1012.6,102.1 1012.0,104.1 1014.2,106.1 1009.2,107.6 1010.8,110.3 1006.3,110.4 1007.4,113.1 1004.3,115.8 995.0,104.8 994.8,98.7 998.9,98.1 1004.9,92.0 1009.2,90.8 1007.9,87.3 1011.7,86.9 1005.4,86.6 1006.7,88.9 999.8,91.6 999.8,90.4 997.7,89.9 998.1,88.1 989.5,88.9 984.6,93.3 988.3,95.1 978.2,95.9 980.3,95.0 971.4,93.6 971.0,94.9 954.8,94.5 950.0,97.0 938.6,105.9 943.5,106.4 944.4,108.6 946.4,107.2 946.3,109.2 952.1,107.2 958.0,109.8 956.3,110.2 959.8,112.6 958.4,114.7 960.3,121.8 951.0,134.2 946.0,136.3 941.5,134.7 939.3,137.3 938.0,136.3 939.9,134.5 937.5,130.9 943.5,130.2 944.9,122.3 934.7,123.7 932.7,120.9 922.8,118.5 915.5,111.1 907.6,109.1 898.4,111.1 901.1,113.0 899.1,117.8 895.6,119.2 884.6,117.3 875.5,120.2 869.3,119.7 862.9,117.2 853.4,117.5 848.9,114.5 839.3,112.7 837.2,115.5 839.1,117.3 837.0,118.7 821.9,115.8 809.2,120.3 806.8,118.5 802.6,119.0 796.5,115.5 791.1,116.2 788.5,114.7 787.1,116.1 774.8,108.0 775.6,106.8 766.5,109.4 767.1,107.9 759.8,107.7 758.1,104.8 752.7,104.4 731.3,108.1 734.9,110.5 731.8,110.6 732.3,112.2 729.5,113.1 734.0,114.4 734.1,116.0 720.1,115.3 718.0,116.7 714.9,115.4 714.6,116.7 711.2,114.3 703.6,113.6 697.8,116.4 698.7,118.2 694.8,117.0 692.7,122.0 697.8,123.7 701.6,127.4 696.3,128.6 694.7,131.7 697.2,134.2 697.9,133.3 697.5,135.4 701.1,138.4 698.9,140.0 690.8,136.2ZM1032.7,64.5 1033.5,65.7 1030.1,65.4 1032.7,64.5ZM88.1,64.0 93.4,64.9 87.3,65.7 88.1,64.0ZM742.3,60.2 744.6,59.2 747.1,60.4 742.3,60.2ZM923.9,59.5 928.9,58.2 934.1,59.9 923.9,59.5ZM699.0,61.4 696.8,61.2 699.0,59.9 707.1,59.9 704.1,61.9 704.8,63.2 711.9,66.2 701.1,66.0 702.7,65.2 700.5,64.8 701.7,64.3 694.9,63.6 699.0,61.4ZM705.5,55.6 703.9,55.3 716.8,52.3 736.9,51.2 710.7,56.5 712.3,57.4 706.9,58.3 709.8,58.8 707.8,59.9 699.4,58.6 707.5,56.3 704.4,56.0 705.5,55.6ZM927.8,54.5 931.4,55.7 919.8,56.4 913.0,54.6 917.1,52.4 921.8,53.9 923.1,52.5 934.8,54.2 927.8,54.5ZM881.5,214.0 882.8,216.1 875.1,216.7 870.5,209.1 874.0,207.0 881.8,208.2 881.4,207.1 886.0,206.2 886.6,212.1 881.5,214.0ZM610.9,135.6 598.9,129.3 604.1,129.4 606.9,126.6 614.3,128.2 615.9,130.0 614.8,130.8 605.5,130.1 610.9,135.6ZM857.7,205.5 862.7,213.5 859.7,218.0 860.5,213.8 855.9,201.6 853.0,199.4 849.0,203.7 846.4,203.2 846.8,201.7 845.4,203.1 846.2,199.1 844.0,194.5 843.7,195.9 842.8,193.2 841.1,193.5 837.7,190.1 840.4,187.4 840.2,182.8 842.7,183.4 844.6,176.4 850.3,175.3 850.9,171.7 854.8,174.1 855.4,176.4 852.8,183.1 856.8,182.6 857.1,185.1 859.3,185.7 858.4,187.6 861.8,189.4 864.6,188.9 861.9,192.2 855.8,193.5 854.1,196.6 859.5,202.0 857.7,205.5ZM881.9,218.0 883.1,219.6 878.8,221.5 879.7,218.1 877.6,217.0 882.8,216.1 881.6,213.9 886.6,212.1 885.4,202.8 873.5,194.8 876.6,193.0 875.4,191.4 870.8,190.8 867.2,187.0 872.7,186.7 876.4,184.6 885.2,189.3 881.4,190.5 879.0,195.5 890.2,204.9 892.4,210.7 891.3,214.6 886.2,217.1 884.6,216.3 884.4,218.4 882.7,217.4 884.0,219.1 881.9,218.0ZM375.9,128.0 384.4,129.8 374.4,131.6 370.0,134.3 369.0,131.9 377.6,129.6 373.0,129.7 375.1,128.6 373.9,127.8 370.6,129.9 365.9,130.1 365.6,125.3 361.8,124.4 355.8,129.9 344.7,130.5 371.3,120.0 376.8,120.8 373.7,122.9 368.9,123.0 374.9,123.6 372.6,125.3 375.9,128.0ZM383.2,128.7 386.3,125.4 386.4,127.3 384.6,128.4 383.2,128.7ZM186.7,110.1 189.0,109.9 190.0,112.5 186.7,110.1ZM407.2,126.2 406.5,125.0 404.6,125.9 405.3,123.3 400.1,125.9 403.5,123.8 390.1,123.2 393.6,121.7 390.8,121.8 393.5,120.2 395.0,120.6 394.2,119.6 398.2,115.4 402.9,114.0 398.2,119.1 400.5,117.6 402.3,118.1 400.2,119.4 403.0,119.1 402.1,120.4 407.6,119.8 405.4,121.1 408.8,121.5 405.9,122.5 406.3,124.2 409.0,122.7 407.2,126.2ZM203.8,121.4 204.4,119.9 201.8,120.6 195.7,116.1 203.7,117.2 208.0,121.8 203.8,121.4ZM310.3,55.5 315.5,53.9 318.5,55.8 310.3,55.5ZM273.6,49.7 271.2,48.5 281.1,47.9 273.6,49.7ZM312.7,47.5 310.5,46.1 319.0,47.1 311.2,47.9 312.7,47.5ZM297.9,44.6 308.2,47.8 294.4,47.3 293.2,46.7 297.9,46.1 292.7,45.1 297.9,44.6ZM321.2,42.8 323.1,42.6 316.8,42.1 324.3,41.7 320.3,40.9 326.7,39.6 345.2,44.8 336.7,45.5 336.8,46.6 334.1,47.6 331.6,46.5 332.4,47.6 326.0,47.5 323.8,46.8 327.3,46.6 321.1,45.5 331.4,44.9 319.1,44.8 318.0,44.3 322.1,43.6 316.2,42.8 322.2,43.0 321.2,42.8ZM266.6,57.0 263.8,56.4 273.7,54.9 256.4,54.8 263.8,53.8 257.9,54.0 264.5,53.3 259.7,53.2 265.4,51.7 279.2,54.3 276.7,51.9 281.5,50.8 282.5,52.3 281.0,52.9 283.2,53.0 281.9,53.5 288.6,53.8 286.1,55.4 266.6,57.0ZM323.1,56.4 321.1,52.1 311.6,51.2 326.9,51.4 327.9,51.8 325.1,51.8 330.9,52.4 324.7,52.3 328.2,52.8 325.5,53.4 330.7,54.4 351.2,53.6 355.0,54.5 352.2,55.4 354.9,55.7 323.1,56.4ZM307.0,54.6 308.1,55.1 300.0,54.6 305.2,53.7 294.9,54.0 300.3,53.5 298.1,52.0 302.8,53.3 304.5,52.6 301.0,51.7 307.7,51.3 309.5,51.8 307.8,53.6 309.1,54.5 307.0,54.6ZM251.6,53.4 243.7,52.8 255.6,49.7 265.2,49.7 259.8,52.1 256.8,51.1 251.6,53.4ZM387.0,38.7 393.5,39.2 384.2,40.1 398.9,39.3 377.7,42.5 382.4,42.8 380.5,43.5 362.6,44.6 371.5,45.3 360.2,45.3 370.6,46.5 365.3,46.7 369.3,47.2 360.9,48.0 361.7,49.0 359.0,49.7 351.1,48.8 352.6,49.7 350.7,50.1 361.0,50.9 351.7,52.7 348.1,50.9 349.2,51.9 330.0,51.6 338.6,50.1 335.2,48.3 344.2,49.7 350.5,47.8 343.7,49.2 342.4,48.4 345.2,48.3 341.8,48.2 346.3,47.6 343.9,47.5 345.2,46.5 337.3,47.6 339.5,46.2 351.0,46.6 348.9,45.9 353.7,45.4 345.4,45.4 348.9,45.4 341.8,43.6 345.1,43.2 342.4,42.2 356.5,44.1 358.7,43.7 350.7,42.2 363.9,41.6 359.2,41.5 368.1,40.9 362.0,40.8 368.1,39.4 346.1,41.7 342.1,41.5 353.8,40.1 339.7,41.4 335.7,40.7 347.9,39.8 334.9,40.5 333.7,40.1 341.9,39.3 330.3,38.8 349.0,38.3 343.7,37.5 349.4,36.8 362.3,38.5 354.2,37.0 365.0,36.3 361.2,35.7 372.7,36.5 368.8,35.4 408.0,37.2 387.0,38.7ZM307.0,63.1 302.3,63.2 300.4,64.8 291.7,61.0 300.0,60.0 295.5,59.3 298.5,59.5 297.9,58.4 307.5,58.4 305.8,59.3 306.9,59.6 303.0,60.5 307.9,61.1 307.0,63.1ZM355.2,58.9 361.5,60.7 352.7,61.1 349.4,59.5 355.2,58.9ZM285.1,60.8 281.4,59.3 288.1,59.1 285.1,60.8ZM313.8,61.0 315.6,61.9 310.6,63.1 311.0,58.9 315.1,57.7 325.7,58.2 313.8,61.0ZM236.9,65.3 230.1,63.1 238.3,58.6 236.6,57.1 255.5,57.4 259.9,59.3 236.9,65.3ZM333.7,82.7 328.1,85.2 327.5,83.6 323.2,83.8 326.5,82.7 327.8,79.5 330.0,78.2 330.9,80.0 338.8,81.7 337.7,83.0 342.5,83.6 333.7,82.7ZM356.9,74.9 353.5,73.7 360.0,72.6 356.9,74.9ZM302.6,71.8 295.6,70.4 301.0,68.3 307.0,70.8 302.6,71.8ZM272.7,61.2 271.1,60.6 276.1,61.6 276.9,64.0 278.8,63.2 278.3,59.7 284.0,60.4 286.0,64.1 284.8,65.3 293.1,68.5 286.0,68.8 286.1,70.2 290.0,70.0 286.3,71.0 277.6,69.2 258.6,71.9 258.7,70.0 249.5,68.0 265.7,67.2 250.0,66.5 248.3,65.6 257.8,64.2 247.5,63.6 251.2,61.4 261.6,59.5 262.9,60.1 260.6,61.6 269.5,61.2 267.4,62.5 272.7,61.2ZM337.7,133.9 332.4,133.9 331.0,136.0 319.8,138.8 318.5,137.9 322.4,134.1 322.3,129.7 307.6,122.3 298.2,122.9 289.0,119.6 209.0,120.5 209.5,118.7 206.9,118.9 208.5,118.7 208.1,117.6 206.4,118.6 205.2,117.9 207.0,116.7 204.7,117.2 206.1,115.7 203.1,116.9 201.5,116.7 204.0,115.2 202.0,116.3 198.0,115.1 201.9,113.7 198.3,113.8 201.0,112.2 202.0,113.0 202.1,110.9 197.5,112.3 199.2,110.7 197.3,109.1 200.0,109.9 197.8,109.0 198.9,107.9 196.2,109.5 194.5,108.1 196.6,107.4 194.0,107.1 198.1,104.3 195.7,105.5 197.1,102.7 192.9,101.5 187.7,94.0 180.2,95.7 177.8,92.1 172.4,92.2 186.6,68.9 200.6,71.3 199.3,69.9 218.0,67.7 205.3,70.9 206.5,71.3 205.5,70.9 223.2,67.4 222.4,66.5 227.3,69.7 231.3,67.6 230.1,69.6 238.6,68.6 256.7,72.0 251.8,73.2 252.7,73.5 266.5,73.0 271.1,74.8 269.3,75.1 272.0,77.1 272.4,72.8 279.0,71.4 270.1,72.3 277.9,70.6 287.0,73.8 297.2,72.8 300.3,73.9 297.2,72.1 304.6,72.3 302.2,74.3 304.7,75.5 301.7,75.4 303.5,76.3 302.6,75.7 305.0,75.6 305.4,72.8 311.6,71.4 308.4,71.1 312.4,69.3 304.9,67.7 307.3,66.6 306.3,64.8 311.9,63.3 310.4,63.1 314.1,63.6 318.2,67.6 314.0,68.8 320.6,69.4 317.5,69.6 319.5,72.4 323.0,69.9 326.1,71.0 324.3,73.1 325.7,75.2 335.5,70.4 333.6,68.4 342.2,68.9 339.3,69.2 344.3,70.3 340.0,71.9 342.9,74.3 341.7,75.5 335.6,77.1 332.6,75.4 335.1,77.5 327.1,76.7 329.3,77.6 324.4,79.7 313.9,78.1 325.4,80.1 321.3,82.6 315.8,82.7 315.1,84.0 306.0,82.5 313.4,85.3 305.6,87.1 306.8,87.5 299.6,91.8 297.7,95.4 299.7,96.0 298.7,97.4 299.7,96.1 302.4,96.1 303.3,99.6 301.6,100.7 312.7,100.9 322.0,104.6 320.9,105.5 329.8,105.2 328.7,112.5 332.0,113.7 330.4,115.4 334.9,116.2 334.4,114.5 336.6,115.1 338.6,112.4 336.5,106.4 346.8,102.0 346.9,98.8 342.7,96.4 347.6,92.8 347.4,90.9 345.4,91.0 348.0,89.2 346.8,87.3 359.1,86.8 363.9,90.1 369.7,90.7 368.5,92.8 364.6,92.8 368.5,93.3 368.1,95.8 365.8,96.1 371.4,96.6 367.6,98.6 371.9,96.6 372.3,98.2 376.6,95.9 377.2,97.2 379.3,94.3 380.8,94.5 379.7,93.5 382.8,92.3 381.6,93.0 385.1,94.8 383.2,95.5 386.3,96.3 384.0,97.2 386.9,96.8 384.5,98.0 387.0,97.5 388.3,98.9 386.4,99.3 389.4,100.2 385.8,101.0 391.5,103.5 390.1,105.5 392.8,104.7 392.1,106.1 394.5,104.9 399.2,106.5 390.9,109.2 391.1,109.3 389.9,109.8 397.1,107.4 399.5,108.1 398.6,109.4 401.3,108.5 403.1,109.9 402.7,111.4 400.6,111.5 403.0,111.9 401.4,111.9 401.9,113.2 394.0,114.8 389.7,117.3 371.2,117.3 360.9,122.6 357.1,121.9 360.7,122.7 337.7,133.9ZM340.6,88.2 343.7,87.3 341.8,89.0 340.6,88.2ZM335.2,63.0 339.5,62.9 336.4,60.8 340.8,61.1 337.2,60.2 348.0,58.7 350.4,61.2 347.0,62.4 349.5,61.8 347.7,63.3 351.3,61.7 356.0,63.6 353.5,62.4 358.3,62.7 354.6,61.9 357.3,61.1 363.4,61.8 359.6,63.3 365.5,62.8 361.9,64.2 366.9,63.6 364.7,64.5 366.8,64.1 365.5,65.4 367.9,64.8 366.8,65.5 369.6,63.8 373.0,64.8 368.6,66.5 374.2,65.3 370.1,66.9 372.3,66.7 370.9,67.9 375.9,65.8 374.0,66.8 379.7,66.5 373.5,68.4 380.9,67.3 382.3,68.7 374.5,69.2 382.9,69.6 377.0,69.6 379.9,71.0 375.6,70.9 382.5,71.9 379.2,72.3 384.3,72.6 383.7,73.9 387.3,73.0 385.9,73.9 389.1,74.7 386.7,75.5 391.1,74.7 389.0,76.0 395.7,76.4 391.1,77.2 393.4,78.0 390.5,77.7 392.4,78.4 391.2,79.0 389.2,78.2 388.4,80.8 383.7,78.6 387.2,77.1 375.0,77.5 384.7,82.9 384.6,84.9 382.9,83.5 384.1,85.7 382.4,85.5 382.4,86.6 372.8,83.6 379.5,88.3 365.7,85.4 364.0,84.4 366.6,84.0 362.9,83.4 361.8,81.3 359.5,82.2 358.4,80.7 357.9,82.1 352.3,82.5 348.3,81.2 351.4,79.3 356.3,81.2 355.2,79.7 362.0,79.4 359.9,77.6 366.5,75.1 361.5,70.3 356.2,71.3 359.4,69.9 351.7,66.3 349.9,67.0 351.5,68.3 333.2,68.0 332.2,66.7 325.5,66.6 324.3,65.3 331.0,65.5 323.8,64.7 323.8,63.2 329.1,59.4 338.8,58.5 333.5,61.2 335.2,63.0ZM89.2,195.3 90.0,192.3 92.7,194.3 89.2,195.3ZM98.0,85.6 93.4,84.1 101.5,84.7 98.0,85.6ZM131.4,101.1 132.7,100.2 130.0,99.6 133.2,99.8 133.1,98.5 135.2,98.0 137.8,98.9 131.4,101.1ZM187.7,101.9 187.4,100.3 189.8,101.5 187.7,101.9ZM183.8,99.2 185.4,99.9 184.5,102.6 183.8,99.2ZM186.6,97.0 188.0,98.4 188.2,99.6 185.7,100.5 186.6,97.0ZM182.3,98.0 185.7,97.8 183.4,98.0 185.7,99.3 182.8,99.5 182.3,98.0ZM97.6,106.5 101.7,105.3 103.1,106.3 97.6,106.5ZM317.8,166.2 320.6,176.0 319.0,180.0 315.3,178.2 312.6,173.3 313.7,170.8 311.0,168.2 305.9,168.8 305.5,167.2 298.2,167.4 298.4,166.2 291.1,167.4 294.1,167.9 293.5,170.7 286.6,168.4 277.1,168.6 276.4,170.4 271.8,171.2 267.9,174.3 268.4,178.4 263.5,177.0 258.2,168.6 255.5,168.3 251.9,170.4 244.4,163.6 230.3,164.7 220.3,161.2 213.0,161.7 209.9,157.9 204.0,156.6 200.6,149.2 204.1,148.0 199.5,148.0 198.2,145.7 199.0,135.9 203.7,127.4 206.1,127.6 203.6,127.3 205.0,125.6 203.7,122.1 209.1,122.6 207.7,125.4 210.7,122.9 210.0,120.5 289.0,119.6 298.2,122.9 307.6,122.3 322.3,129.7 322.4,134.1 318.5,137.9 319.8,138.8 331.0,136.0 332.4,133.9 337.7,133.9 344.1,130.5 355.8,129.9 361.7,124.4 365.6,125.3 364.9,128.7 366.9,131.0 356.7,133.9 353.9,137.1 356.7,138.8 352.6,138.5 345.1,141.0 344.9,139.7 342.6,144.6 340.8,145.7 339.4,144.0 341.1,143.0 339.3,143.9 339.1,148.0 336.6,146.8 338.6,144.0 336.1,144.9 336.4,147.9 333.8,147.0 334.6,145.7 333.5,147.1 336.5,148.2 334.0,147.6 336.1,150.3 333.2,149.7 336.8,150.7 337.7,153.5 336.8,151.2 337.0,152.8 334.4,152.2 337.1,153.4 333.1,154.2 335.1,155.6 320.5,161.7 317.8,166.2ZM275.0,202.8 263.9,203.1 243.1,194.7 241.3,192.0 243.2,189.4 241.8,186.4 234.0,178.5 232.3,178.9 233.5,177.3 225.7,170.6 224.2,165.0 218.9,163.1 219.2,168.1 226.3,176.3 228.0,182.4 231.2,184.1 229.3,185.8 223.8,181.1 224.1,178.1 221.7,175.6 216.5,173.6 219.7,173.9 219.8,171.7 215.6,168.6 213.0,161.7 220.3,161.2 230.3,164.7 244.4,163.6 252.1,170.5 255.5,168.3 258.2,168.6 263.5,177.0 269.2,178.1 265.6,186.5 266.5,189.8 265.7,187.8 265.9,188.9 270.4,196.2 274.2,197.6 283.5,196.9 288.5,190.1 298.5,189.4 294.5,197.5 294.1,195.8 291.3,198.3 284.9,198.5 283.4,199.9 286.1,202.7 282.2,202.8 280.4,206.6 275.0,202.8ZM364.0,380.9 368.4,380.3 366.7,380.6 370.1,382.2 364.0,380.9ZM367.7,380.0 358.1,379.3 366.5,379.2 362.8,377.5 364.8,376.4 361.6,376.3 364.1,374.1 366.4,374.6 367.7,380.0ZM345.0,348.1 347.1,348.6 346.3,351.6 344.6,351.1 345.0,348.1ZM345.4,366.2 347.3,364.8 348.2,367.9 345.4,366.2ZM349.9,370.0 347.8,368.5 350.2,368.7 348.5,367.1 350.3,367.3 349.5,365.6 348.0,366.5 349.0,364.0 346.6,363.0 350.6,363.0 346.2,362.3 348.1,362.0 346.6,361.6 347.4,360.1 342.8,360.0 345.3,357.5 348.3,359.3 348.4,356.7 350.3,356.5 348.4,355.5 350.5,354.3 348.3,353.3 349.7,346.5 346.5,347.5 344.9,345.7 346.1,341.5 343.8,336.4 348.2,326.9 346.8,315.4 349.0,296.6 347.3,288.8 349.8,286.8 353.4,291.6 352.6,294.0 355.9,300.0 358.5,300.5 357.8,303.1 354.5,304.5 355.7,310.6 352.2,314.0 350.5,321.3 353.8,328.6 350.9,335.1 352.7,339.4 350.6,342.0 350.8,349.4 352.5,353.9 354.8,354.3 352.1,355.0 354.6,356.2 354.3,359.7 350.5,366.8 352.4,369.9 354.8,369.6 356.6,372.9 366.8,373.9 360.2,374.8 359.7,377.7 356.3,376.6 356.5,376.8 353.9,376.1 358.4,374.6 353.0,375.5 354.4,374.3 352.2,374.8 351.6,373.1 355.3,374.1 355.1,372.5 353.1,371.6 354.8,372.4 352.1,373.1 349.5,370.3 349.9,370.0ZM636.0,307.4 629.0,306.2 626.0,309.5 621.9,310.2 620.1,298.0 623.2,297.9 623.4,288.8 630.4,288.0 631.3,289.2 636.4,287.5 644.3,296.9 647.4,297.5 648.3,298.5 636.0,307.4ZM921.9,266.8 925.0,266.2 927.6,268.1 921.9,266.8ZM933.9,256.3 935.2,254.0 935.5,256.3 933.9,256.3ZM940.9,265.7 938.5,268.4 935.5,268.9 940.9,265.7ZM979.0,264.1 980.3,262.0 983.5,261.9 979.0,264.1ZM915.2,265.4 916.8,263.9 920.0,264.6 919.0,263.2 922.8,264.5 915.2,265.4ZM930.8,265.1 924.7,264.5 934.4,263.4 930.8,265.1ZM880.5,259.9 883.3,257.7 891.8,260.1 898.2,259.1 902.9,260.2 904.5,262.3 908.5,262.5 908.9,264.9 880.5,259.9ZM934.6,254.0 931.0,255.1 929.1,249.7 926.5,250.4 927.1,257.1 923.9,256.9 924.8,252.9 922.1,249.9 926.1,241.2 928.8,239.6 938.0,240.9 941.8,238.8 939.2,242.0 926.4,242.5 928.0,246.5 936.4,244.6 929.9,247.5 934.6,254.0ZM882.3,257.6 878.8,256.7 878.6,257.8 871.9,253.0 862.4,242.3 861.2,238.6 850.2,229.0 857.2,229.9 859.3,232.7 874.4,241.7 872.4,242.4 876.4,242.3 875.2,244.7 878.3,245.6 878.8,249.9 882.1,249.0 882.3,257.6ZM944.3,251.5 948.0,251.5 946.3,252.7 944.3,251.5ZM949.8,250.9 955.0,250.0 958.9,252.7 949.8,250.9ZM915.5,248.9 913.6,252.0 909.6,253.5 908.7,251.0 904.7,250.3 901.1,251.9 900.8,249.8 896.2,250.5 895.6,246.3 892.6,243.7 892.7,239.2 894.4,237.8 897.2,240.9 903.0,239.1 909.3,239.4 913.1,232.0 917.3,232.1 919.2,233.7 916.8,234.0 920.1,237.2 919.1,237.9 923.0,240.6 919.6,240.2 918.7,245.0 914.4,247.5 915.5,248.9ZM880.6,248.1 881.7,246.9 885.8,249.4 885.4,250.7 880.6,248.1ZM989.0,265.8 986.7,262.7 982.9,263.7 982.3,261.0 984.1,260.9 982.1,260.3 984.0,260.4 980.8,256.5 968.5,252.6 968.2,250.3 965.2,253.2 962.4,250.0 967.6,249.8 968.5,248.3 963.5,248.7 962.5,246.8 959.4,246.6 960.3,245.0 963.9,243.9 968.7,244.8 969.1,248.8 972.0,251.4 980.4,246.7 989.9,249.5 989.0,265.8ZM948.7,240.4 950.2,237.5 949.6,241.0 952.6,239.1 951.0,241.1 953.1,242.5 950.0,242.2 951.7,245.3 948.7,240.4ZM280.9,242.7 283.1,244.8 281.2,245.5 280.9,242.7ZM318.5,255.4 314.6,254.0 316.7,248.0 315.3,249.8 312.9,248.4 315.8,241.0 319.6,239.4 330.4,243.3 330.6,245.4 321.1,251.5 318.5,255.4ZM1015.9,258.8 1012.1,256.8 1016.7,256.8 1017.5,255.5 1017.6,256.8 1019.9,256.7 1022.3,255.3 1022.0,253.4 1023.9,253.4 1023.5,256.6 1015.9,258.8ZM1018.2,269.4 1009.3,268.2 1004.8,263.2 997.5,261.6 997.3,263.6 992.8,263.5 996.3,265.5 989.0,265.8 989.9,249.5 1000.6,252.5 1004.2,256.7 1009.3,257.9 1010.4,259.7 1007.7,259.9 1008.2,261.7 1018.2,269.4ZM1019.9,249.4 1026.3,253.0 1026.0,255.1 1019.9,249.4ZM315.3,223.0 316.3,224.4 313.7,225.0 313.2,223.2 307.6,222.9 307.9,219.0 312.4,221.0 319.8,219.1 325.1,223.2 322.7,224.9 321.2,222.9 323.3,222.7 319.7,220.1 315.3,223.0ZM930.8,216.8 930.6,213.2 934.3,214.0 930.8,216.8ZM941.9,229.0 938.0,227.0 938.4,224.5 936.7,223.5 931.3,225.4 935.6,221.2 936.6,223.1 942.0,220.5 941.6,218.4 944.1,219.8 945.6,224.8 944.5,227.3 942.8,224.8 941.9,229.0ZM916.8,222.2 923.2,214.4 924.1,216.7 916.8,222.2ZM934.4,220.4 932.3,218.4 933.9,215.7 935.5,215.7 934.4,220.4ZM940.6,212.2 942.3,215.4 937.4,211.7 940.6,212.2ZM928.3,212.5 925.2,209.3 929.0,210.2 928.3,212.5ZM936.8,211.7 931.8,208.1 932.1,210.1 929.3,208.1 926.0,208.5 926.9,206.6 924.1,206.0 922.7,203.1 924.6,202.6 924.4,196.7 929.3,196.7 930.7,200.2 927.9,204.8 929.4,207.7 935.3,208.2 936.8,211.7ZM289.7,203.2 290.5,198.1 293.2,196.8 292.5,201.7 289.7,203.2ZM976.0,138.2 967.4,136.6 970.2,138.5 967.7,139.5 965.6,137.2 966.3,134.7 969.4,134.7 968.6,129.2 975.2,132.7 979.6,132.1 980.4,134.7 982.0,134.6 976.0,138.2ZM950.5,161.2 948.1,165.5 948.0,163.7 947.8,165.1 946.2,164.5 946.7,161.0 945.4,160.0 944.3,161.6 943.3,159.6 947.1,158.1 950.5,161.2ZM953.9,161.2 950.5,159.6 956.0,157.0 958.2,158.4 953.9,161.2ZM959.1,158.3 959.3,156.2 950.8,157.1 950.3,158.6 946.4,157.3 952.0,154.0 960.7,153.8 961.3,149.6 962.9,149.2 961.8,150.3 963.5,151.1 968.4,147.6 967.5,141.5 971.4,139.4 974.9,144.1 972.9,147.9 974.8,153.8 972.4,155.8 971.6,153.9 969.7,156.5 969.2,155.2 967.9,156.5 963.4,155.3 964.2,157.3 959.1,158.3ZM891.2,197.6 888.4,196.7 888.0,194.8 893.8,192.6 895.1,193.9 891.2,197.6ZM903.2,186.7 900.9,185.3 901.5,187.6 900.4,186.6 899.9,188.4 892.4,189.4 892.6,192.4 890.0,188.6 883.3,189.0 881.0,188.1 881.1,186.0 876.4,184.6 872.7,186.7 866.0,186.8 866.6,190.1 864.3,188.6 861.7,189.4 858.4,187.6 859.3,185.7 857.1,185.1 856.8,182.6 852.8,183.1 855.4,176.4 851.3,171.7 847.9,171.9 846.4,169.6 841.9,169.7 836.0,173.4 828.7,172.1 825.6,174.7 824.4,172.7 816.6,173.3 804.1,167.2 801.3,167.9 793.8,164.7 792.2,161.6 795.4,161.3 793.1,157.2 789.9,154.3 784.2,153.5 782.7,151.3 778.4,150.2 780.5,149.5 779.1,146.8 776.0,146.5 775.1,144.4 778.1,141.7 782.5,142.1 793.0,137.9 794.0,135.1 792.2,131.2 790.2,130.7 797.8,130.2 797.9,125.0 805.1,125.4 804.8,122.1 807.6,120.2 810.3,120.1 811.1,121.6 818.6,123.9 821.3,126.6 821.8,130.0 835.5,132.3 839.3,136.2 854.4,136.7 865.1,139.0 880.0,136.1 883.7,133.8 881.6,132.0 882.3,130.4 887.7,131.1 897.0,126.6 903.9,126.4 899.0,123.1 891.7,123.8 890.1,122.7 891.9,118.4 895.5,119.2 899.1,117.8 901.2,112.7 898.4,111.1 900.2,109.8 913.8,110.3 922.8,118.5 932.7,120.9 935.0,123.8 944.9,122.3 943.5,130.2 937.5,130.9 939.9,134.5 938.6,136.7 936.2,135.5 931.8,138.0 932.7,139.6 928.1,138.7 922.2,143.4 914.5,146.2 916.4,141.7 914.7,140.5 907.6,145.2 904.1,145.2 904.7,147.1 908.5,147.8 909.8,150.1 913.9,148.4 920.0,149.5 913.2,152.4 911.4,155.5 921.7,163.7 914.4,162.1 922.4,165.7 917.4,167.5 923.5,168.3 921.6,169.2 923.2,169.0 922.6,171.2 921.1,170.9 922.9,172.3 919.8,172.7 919.3,176.4 917.5,176.1 918.9,177.1 916.5,177.6 918.6,179.6 913.4,181.8 910.2,185.7 903.2,186.7ZM623.0,93.5 623.4,92.1 618.8,91.5 618.4,85.0 628.7,80.6 623.7,77.5 623.1,73.1 614.8,70.4 626.3,71.6 630.2,68.2 637.8,69.3 635.7,71.7 640.1,73.8 637.8,75.7 641.1,78.7 640.0,80.7 642.8,82.5 641.4,83.6 645.9,85.7 636.2,91.7 623.0,93.5ZM501.0,62.7 496.1,60.9 502.6,61.8 501.0,62.7ZM417.7,69.4 414.4,68.7 416.6,68.2 415.1,67.6 422.7,68.9 417.7,69.4ZM485.8,66.9 492.4,65.3 493.4,66.3 485.8,66.9ZM422.7,80.5 419.0,82.5 421.7,80.4 419.0,81.0 419.8,79.7 418.3,79.7 423.9,78.8 418.5,79.5 416.6,78.6 420.9,77.8 416.2,77.9 426.1,75.5 416.3,77.7 416.1,76.7 419.4,76.6 416.6,76.4 420.0,75.9 415.5,75.2 425.3,75.0 415.9,74.8 426.2,74.2 423.9,73.0 416.4,74.0 421.1,73.0 417.9,72.5 426.1,73.2 422.9,72.5 424.7,71.7 417.8,72.2 424.7,71.5 424.4,70.2 427.0,69.9 424.4,70.0 427.3,68.0 416.0,66.4 426.8,66.7 422.6,65.2 424.3,64.6 421.8,65.1 425.1,64.3 420.8,64.4 424.5,63.7 420.2,63.7 421.9,63.0 420.0,63.6 419.9,62.1 418.3,64.4 413.3,63.8 417.6,62.4 415.1,63.2 416.9,62.1 414.5,61.9 418.0,61.8 414.8,60.3 416.5,59.6 414.2,58.9 415.4,58.7 414.5,57.3 411.3,57.7 414.5,56.6 403.5,52.6 384.1,52.8 381.3,52.0 385.8,51.3 377.4,50.4 391.4,49.3 374.1,47.6 393.5,45.2 396.2,44.2 396.1,42.9 399.4,42.6 390.1,42.3 407.5,40.1 407.1,38.5 418.8,39.7 411.7,38.0 424.6,37.1 426.3,39.2 428.0,37.9 436.7,38.2 432.9,36.7 448.5,38.6 449.8,38.4 448.0,38.0 449.1,37.3 454.7,37.5 446.4,36.1 461.1,37.0 443.7,35.6 452.4,35.7 447.4,35.1 464.1,36.1 462.9,35.5 468.6,35.1 463.9,34.4 484.3,34.0 496.5,34.8 471.6,35.7 497.5,35.1 498.6,35.5 495.7,36.0 507.0,36.5 478.1,38.6 507.5,38.2 500.1,41.5 510.8,38.8 531.6,39.3 521.3,41.4 507.6,41.6 520.4,42.0 509.2,42.7 511.5,43.7 510.4,45.1 512.2,44.9 506.8,46.1 504.0,48.8 511.2,48.8 506.6,49.2 512.6,49.8 512.6,51.1 501.7,51.3 509.5,52.7 503.5,53.0 510.2,53.7 509.4,55.1 502.7,53.8 507.0,55.1 502.1,55.1 510.8,56.8 501.7,57.2 503.2,58.9 507.3,58.3 506.5,59.4 493.3,58.1 495.8,59.2 487.7,60.2 494.7,60.3 488.5,60.9 502.6,63.6 500.9,64.8 502.8,64.2 501.2,65.4 503.3,66.6 498.4,66.9 495.2,64.6 485.0,62.7 488.3,63.7 485.2,64.1 493.2,64.6 482.9,66.9 490.5,67.1 484.6,67.9 501.7,67.7 481.7,72.5 475.8,72.8 473.6,71.4 474.5,73.2 466.8,77.1 459.9,78.6 458.4,76.9 457.1,78.9 449.0,80.2 450.8,82.1 447.4,82.3 450.0,83.8 447.5,83.3 449.3,84.2 442.5,86.1 445.0,87.0 442.8,86.7 445.0,88.0 441.6,89.6 443.2,90.2 440.5,90.2 442.7,91.3 438.7,91.4 441.5,92.8 435.7,92.8 437.9,91.6 434.0,91.7 435.9,90.7 433.2,91.1 436.2,90.0 433.7,90.7 434.8,89.7 427.6,90.9 428.8,89.7 425.9,89.6 428.0,89.1 425.1,89.1 427.1,88.9 422.8,86.7 424.8,85.3 422.8,86.0 423.9,84.9 421.2,84.6 423.4,84.5 420.8,84.4 422.9,83.8 420.1,83.7 424.4,82.7 419.8,82.5 424.2,81.9 422.5,81.4 425.8,82.1 422.7,80.5ZM758.7,366.7 760.2,366.9 755.7,367.3 756.2,365.1 761.0,365.7 758.7,366.7ZM774.0,191.2 767.4,187.3 771.9,185.2 768.1,185.9 765.6,184.4 766.7,183.3 764.7,183.4 773.3,182.0 767.8,175.2 770.0,173.0 774.5,173.1 781.7,165.3 781.1,163.4 783.3,162.3 778.9,160.0 777.8,157.0 779.1,156.1 783.7,156.7 789.9,154.3 795.4,161.1 792.2,161.6 793.8,164.7 800.9,167.5 798.6,170.9 816.8,176.6 823.4,177.1 824.4,172.7 826.4,175.9 834.8,176.0 833.6,173.6 841.9,169.7 846.4,169.6 847.9,171.9 850.4,172.5 850.3,175.3 844.6,176.4 842.7,183.4 840.2,182.8 839.6,188.1 837.1,183.7 835.3,185.6 833.8,184.0 837.3,180.7 829.2,179.8 828.3,177.4 824.4,176.5 823.8,178.4 826.7,179.8 824.0,181.4 826.3,182.3 828.3,189.0 826.8,187.5 825.8,189.1 824.5,186.9 820.7,193.0 817.3,193.5 809.2,201.6 803.2,203.7 802.8,217.3 800.1,219.4 801.8,220.1 798.6,220.3 796.2,222.8 793.0,220.7 782.5,202.9 779.2,193.4 779.4,187.3 777.1,187.3 777.2,190.0 774.0,191.2ZM341.3,214.4 342.1,220.4 343.9,218.6 342.4,216.0 348.0,214.3 347.3,212.5 352.8,216.8 358.6,216.4 362.0,217.9 366.4,216.8 364.6,216.3 372.0,216.1 368.3,217.8 375.0,219.5 372.5,221.6 377.9,222.3 372.9,228.1 375.3,230.7 368.3,234.1 362.9,232.5 366.6,237.6 360.2,241.4 357.6,241.1 353.1,236.0 354.8,234.5 353.1,231.7 354.5,227.5 348.4,227.7 346.4,225.6 339.3,224.3 338.5,220.2 336.7,220.1 339.6,215.2 341.3,214.4ZM394.4,230.0 396.0,228.7 402.4,232.0 398.6,237.5 393.4,237.2 395.3,234.4 394.4,230.0ZM587.3,138.3 585.6,139.1 584.8,137.0 587.3,135.5 587.3,138.3ZM554.9,134.8 556.9,129.1 558.6,130.5 556.8,127.2 553.9,125.9 555.1,125.0 547.5,123.5 546.5,121.6 556.1,121.4 554.5,118.7 561.2,119.4 567.1,115.3 571.7,118.1 583.4,120.6 577.1,127.5 579.5,127.0 580.6,129.5 579.0,130.2 581.7,133.5 577.9,135.4 571.4,134.2 569.0,135.2 569.2,136.9 554.9,134.8ZM294.9,210.5 293.6,208.2 289.0,207.0 293.6,203.3 302.6,203.0 308.0,205.5 302.6,206.0 294.9,210.5ZM325.5,193.4 327.3,191.4 322.8,188.9 313.8,187.5 313.8,186.3 304.3,188.3 309.8,185.5 317.7,185.1 336.4,192.4 325.5,193.4ZM633.7,155.7 629.4,154.1 637.6,154.7 633.7,155.7ZM627.9,148.1 629.0,149.4 626.7,149.1 628.2,151.9 626.1,152.0 621.9,148.1 628.0,147.6 622.0,147.2 620.6,146.0 621.9,145.5 618.4,143.8 621.0,140.9 637.3,139.0 636.1,141.1 629.1,141.1 631.1,142.6 629.2,142.1 630.0,143.1 625.8,141.8 628.2,145.1 625.9,145.9 630.5,147.6 630.5,148.9 627.9,148.1ZM604.1,151.2 596.6,147.9 605.8,147.3 604.1,151.2ZM585.2,145.6 583.8,140.7 586.9,139.8 588.6,141.7 588.2,144.8 585.2,145.6ZM606.0,148.1 607.4,145.7 605.6,142.8 592.2,137.0 589.2,133.0 585.3,131.9 581.7,133.5 579.0,130.2 580.6,129.5 579.6,128.4 584.1,126.9 585.9,128.4 586.6,126.8 588.9,127.4 590.0,125.8 594.9,125.3 599.3,126.7 599.9,129.0 595.0,129.7 595.8,132.4 602.8,137.8 606.9,138.2 606.4,139.4 614.0,142.7 609.5,141.8 608.1,143.6 610.3,145.4 606.0,148.1ZM537.1,106.8 542.8,104.9 544.8,106.8 537.1,106.8ZM558.0,108.7 560.7,109.5 560.0,110.8 564.7,111.1 561.1,114.4 563.8,115.2 543.8,117.9 553.3,113.6 545.2,113.7 548.9,111.6 546.6,111.0 548.2,110.0 552.4,109.6 552.2,107.4 549.8,106.7 551.5,105.6 545.6,105.9 546.7,102.5 543.9,104.7 546.1,101.2 542.7,101.3 545.0,100.2 543.9,98.4 545.9,98.4 546.2,96.4 551.7,96.4 547.7,99.1 555.1,99.3 550.7,102.1 552.6,102.4 549.3,102.7 555.4,104.0 560.4,109.0 558.0,108.7ZM1104.5,284.9 1100.2,284.9 1104.4,283.5 1104.5,284.9ZM1099.7,286.9 1099.8,288.3 1095.9,288.0 1099.7,286.9ZM691.5,214.3 695.6,217.0 707.9,214.7 708.9,219.4 706.1,223.0 703.0,223.0 692.1,219.5 691.5,214.3ZM740.6,128.3 741.7,127.0 743.8,127.8 740.6,128.3ZM987.6,350.1 985.0,352.0 982.4,351.9 981.5,344.7 991.6,345.1 988.5,351.1 987.6,350.1ZM956.5,271.8 959.8,271.5 957.9,272.8 956.5,271.8ZM999.9,336.8 993.0,338.0 987.8,339.8 987.9,340.9 986.1,338.6 983.7,338.8 984.8,337.7 979.8,340.1 971.5,337.8 969.1,331.9 970.8,333.6 970.6,331.4 966.7,332.1 968.7,330.0 967.8,328.3 966.1,330.8 963.3,331.2 967.8,327.0 968.1,324.3 960.9,330.5 956.3,323.3 949.3,321.7 933.5,323.7 925.0,327.8 914.6,327.8 907.8,330.8 903.4,330.5 899.6,328.7 903.3,322.4 898.7,308.4 900.7,309.2 900.1,306.8 901.9,308.8 900.2,304.0 901.8,299.4 912.1,294.3 925.6,291.8 932.2,284.0 933.7,287.0 934.2,283.4 938.2,284.0 936.9,281.8 939.3,281.8 938.4,280.9 942.5,277.7 946.6,277.9 948.8,279.8 947.9,281.7 949.7,279.9 953.2,281.0 952.4,278.8 956.6,274.0 963.3,273.3 961.2,270.8 970.7,273.8 972.9,272.4 973.1,274.1 974.9,272.7 976.1,273.9 972.4,276.3 970.6,280.3 984.9,287.1 988.3,283.2 991.2,274.8 990.0,274.4 993.4,269.7 996.1,279.0 998.3,278.4 1000.6,280.4 1002.0,290.4 1008.7,293.6 1010.2,299.2 1013.3,298.9 1013.1,301.8 1018.7,307.8 1018.1,314.7 1014.6,320.7 999.9,336.8ZM635.2,188.0 633.4,167.5 634.6,163.9 646.3,165.9 652.3,164.0 655.3,165.4 661.5,164.7 663.9,169.3 662.3,173.7 656.9,168.0 656.3,169.0 667.5,183.2 667.3,185.7 671.1,188.0 635.2,188.0ZM653.6,263.5 647.9,264.2 646.2,271.8 648.2,273.9 650.5,273.4 650.4,276.6 642.6,271.9 638.9,272.8 632.9,270.2 627.6,271.1 626.3,261.2 619.5,260.5 618.9,263.0 613.7,263.2 610.6,257.8 597.2,257.4 599.9,254.4 603.9,253.7 604.8,255.2 608.4,252.9 609.4,248.5 614.1,244.3 616.5,232.2 619.6,230.1 628.0,232.7 629.8,230.9 642.6,230.0 646.5,232.3 650.3,231.4 653.8,233.8 653.7,236.9 655.4,237.6 651.3,240.9 648.0,249.0 653.6,263.5ZM615.3,222.9 607.1,224.2 602.4,218.9 607.7,218.0 600.8,206.9 606.8,200.7 608.2,192.2 605.0,185.5 608.0,184.4 632.4,194.3 632.7,203.7 629.4,204.1 626.2,211.0 628.2,211.5 629.5,215.7 615.3,222.9ZM717.0,195.6 725.9,193.0 727.6,180.6 740.0,186.8 734.5,192.3 734.7,195.5 727.6,198.4 726.5,200.5 720.7,201.4 717.0,195.6ZM712.4,138.6 712.9,136.2 708.5,135.1 704.9,131.6 708.8,131.7 706.9,130.8 708.0,129.5 713.4,129.7 711.8,129.2 712.7,126.3 706.7,125.2 699.3,126.6 700.6,126.1 699.0,124.5 692.7,122.0 693.5,118.3 695.0,116.9 698.7,118.2 697.8,116.4 703.6,113.6 711.2,114.3 714.6,116.7 714.9,115.4 718.0,116.7 720.1,115.3 734.1,116.0 734.0,114.4 729.5,113.1 732.3,112.2 731.8,110.6 734.9,110.5 731.2,108.9 732.2,107.8 742.9,107.2 752.7,104.4 758.1,104.8 759.8,107.7 767.1,107.9 766.5,109.4 775.6,106.8 774.8,108.0 787.1,116.1 788.5,114.7 791.1,116.2 796.5,115.5 802.6,119.0 806.8,118.5 808.9,120.3 804.8,122.1 805.1,125.4 797.9,125.0 797.8,130.2 790.2,130.7 792.2,131.2 794.0,135.1 792.8,137.5 774.7,134.8 773.2,137.0 766.5,136.1 759.5,141.5 754.0,140.0 751.5,135.5 747.7,133.7 739.5,134.3 728.5,129.1 721.3,130.5 722.8,139.7 717.0,137.2 712.4,138.6ZM663.9,160.3 667.1,156.3 668.1,157.5 663.9,160.3ZM671.0,161.3 665.9,161.1 668.1,157.5 665.2,154.1 667.6,150.9 684.3,149.9 681.4,152.1 680.9,157.0 671.0,161.3ZM725.7,186.4 718.0,185.7 714.8,182.7 723.2,182.4 728.1,177.8 729.1,180.6 725.7,186.4ZM636.4,98.5 627.4,98.3 628.0,97.2 624.6,95.4 630.2,93.8 637.2,94.3 636.4,98.5ZM621.1,98.2 620.4,96.7 624.6,96.9 621.1,98.2ZM618.5,101.6 620.3,99.1 622.7,98.6 625.9,100.6 630.0,97.8 636.4,99.2 638.7,102.3 634.3,103.8 629.3,101.9 618.5,101.6ZM626.0,108.2 623.2,105.3 619.5,104.9 618.7,102.8 629.3,101.9 634.3,103.8 632.3,107.6 626.0,108.2ZM619.7,140.0 621.2,137.5 624.6,137.1 626.9,138.7 622.8,140.8 619.7,140.0ZM619.2,143.5 616.2,141.9 617.1,136.4 621.3,141.4 619.2,143.5ZM696.0,145.8 690.9,139.8 695.3,140.4 694.9,138.3 699.1,140.0 701.1,138.4 706.8,142.0 704.3,142.6 703.1,146.9 700.4,145.9 700.0,143.7 696.0,145.8ZM680.7,139.2 680.1,136.2 675.7,134.5 690.9,136.3 695.8,139.8 680.7,139.2ZM696.0,145.8 687.4,142.7 686.4,140.2 690.9,139.8 696.0,145.8ZM390.9,318.3 388.6,318.5 399.1,310.9 399.4,308.5 396.4,306.9 397.1,303.1 393.7,302.9 391.9,298.7 385.5,298.2 384.6,292.3 386.3,288.6 383.3,286.1 383.3,283.7 377.8,283.7 376.5,277.5 362.5,273.0 361.0,267.2 351.4,270.8 345.3,270.5 345.4,266.6 340.4,268.0 337.2,266.5 334.6,261.9 337.8,255.8 346.7,253.7 348.3,246.0 346.3,241.5 349.1,241.3 347.0,238.7 354.4,237.7 355.4,240.1 360.2,241.4 366.7,237.4 362.5,232.3 368.3,234.1 376.5,229.8 378.5,233.2 377.7,238.3 380.6,240.0 385.2,238.1 389.4,238.4 389.3,236.7 398.6,237.5 403.0,231.9 407.8,240.1 399.3,247.0 404.9,245.3 404.9,247.9 409.3,247.4 408.6,249.7 413.5,244.7 417.2,244.8 424.0,247.4 423.4,251.3 427.6,248.8 438.1,250.1 446.7,255.3 451.8,255.9 454.0,260.9 452.6,266.0 443.7,275.3 441.8,274.8 441.6,287.2 436.6,298.0 433.7,300.5 426.5,300.3 413.9,306.4 414.6,314.3 405.6,323.4 409.7,319.1 407.4,318.0 402.5,327.2 402.7,324.8 400.6,323.1 390.9,318.3ZM411.1,246.5 405.8,247.5 405.5,243.7 412.4,243.7 411.1,246.5ZM542.0,112.6 533.9,114.3 530.4,112.6 535.3,111.3 532.0,111.6 535.0,109.9 531.4,109.5 533.1,108.3 531.6,107.4 536.1,107.5 537.2,106.4 535.3,106.3 539.4,104.5 540.6,105.0 537.1,106.8 542.8,108.0 542.0,112.6ZM525.0,225.7 519.9,222.6 519.5,220.4 522.1,218.3 526.0,218.1 527.5,219.7 528.6,222.5 525.0,225.7ZM514.2,215.9 518.3,213.7 518.3,211.3 527.5,213.3 531.9,211.8 534.5,214.6 536.7,222.1 535.0,221.8 535.0,224.1 532.2,225.0 530.2,221.6 527.3,222.3 526.0,218.1 522.1,218.3 520.1,220.4 514.2,215.9ZM609.4,237.4 604.3,229.8 606.4,224.8 616.6,222.9 617.5,220.8 622.2,220.2 628.2,215.5 631.9,218.3 631.5,221.2 636.8,223.4 643.6,230.3 637.8,229.6 629.8,230.9 628.0,232.7 619.2,230.2 616.6,232.1 616.8,234.3 610.9,234.1 609.4,237.4ZM663.7,219.4 660.8,216.2 660.9,212.5 659.4,212.5 657.5,213.0 658.6,215.3 654.8,218.6 651.3,217.3 647.8,219.7 641.0,219.3 638.6,216.9 636.3,217.3 634.7,220.8 631.5,221.2 631.9,218.3 628.2,211.5 626.2,211.0 629.4,204.1 632.7,203.7 632.3,193.0 635.4,193.0 635.2,188.0 671.0,188.0 673.1,195.8 676.7,198.0 671.9,200.3 669.7,211.2 663.7,219.4ZM691.3,214.5 687.0,215.5 688.7,211.8 690.9,211.2 691.8,213.0 689.2,214.1 691.3,214.5ZM630.7,287.1 626.6,283.4 626.7,275.5 632.9,275.5 632.9,270.2 638.9,272.8 642.6,271.9 650.4,276.6 650.5,273.4 648.2,273.9 646.2,271.8 647.9,264.2 653.6,263.5 660.9,267.0 661.8,273.9 659.1,277.0 660.7,278.0 651.6,280.5 652.1,282.1 647.7,282.9 641.8,287.9 630.7,287.1ZM587.5,125.4 588.0,124.0 597.2,124.3 596.4,122.7 602.7,120.5 608.1,121.2 609.0,123.0 606.0,126.3 601.8,127.1 587.5,125.4ZM568.2,227.1 568.4,220.4 571.5,216.9 571.1,211.7 573.5,208.8 589.1,211.0 601.3,208.7 604.6,212.6 595.1,226.5 589.8,226.0 585.2,231.6 580.5,230.9 580.9,232.1 578.6,232.3 576.1,228.2 570.3,226.9 571.5,226.4 568.2,227.1ZM567.6,227.1 564.9,227.5 564.9,220.3 562.3,217.0 568.6,212.0 571.7,216.4 568.4,220.4 567.6,227.1ZM604.0,129.1 599.2,129.4 598.4,127.3 606.8,125.9 604.0,129.1ZM614.1,128.2 607.4,126.7 607.0,123.8 619.3,121.6 625.4,122.9 620.7,127.3 614.1,128.2ZM870.5,228.4 868.2,228.9 858.9,221.6 862.7,213.5 857.5,205.2 859.5,202.0 854.1,196.6 855.8,193.5 859.9,192.0 865.6,194.1 865.1,199.1 874.2,197.2 880.1,203.9 878.8,207.4 874.0,207.0 870.5,209.1 872.7,213.9 870.0,211.6 866.3,211.4 866.5,209.3 863.4,209.7 862.0,219.8 863.8,219.8 865.9,225.1 870.5,228.4ZM343.8,193.3 353.6,196.5 346.3,196.9 344.0,199.0 343.8,193.3ZM343.2,197.3 334.9,196.9 341.4,196.7 338.3,193.8 340.4,193.1 343.4,193.7 343.2,197.3ZM704.5,171.6 698.7,170.3 700.9,167.8 704.5,171.6ZM704.4,168.1 700.3,168.0 698.7,170.3 693.2,170.0 685.0,165.3 676.1,162.7 674.7,159.6 680.9,157.0 681.7,151.7 685.5,149.6 691.3,150.1 693.4,153.0 696.4,153.5 694.1,158.1 700.5,162.0 704.4,168.1ZM619.7,138.3 618.0,136.1 619.7,135.0 623.1,136.4 619.7,138.3ZM650.6,250.0 648.0,249.3 649.5,246.8 652.9,245.7 654.0,248.9 650.6,250.0ZM650.2,246.5 650.1,245.3 651.3,240.9 655.4,237.6 653.7,236.9 654.3,233.8 663.7,232.5 666.8,238.2 663.4,245.5 650.2,246.5ZM622.9,137.4 620.2,134.9 619.0,135.9 615.5,134.4 616.7,132.9 614.3,128.2 618.0,127.6 621.7,131.0 625.7,131.5 624.6,133.5 626.5,135.2 622.9,137.4ZM614.1,137.0 614.9,134.1 619.0,135.8 616.3,138.4 614.1,137.0ZM286.6,208.4 288.9,206.9 293.9,208.5 293.2,210.1 286.6,208.4ZM567.1,115.3 574.2,114.3 578.1,117.2 575.6,119.3 567.1,115.3ZM577.1,127.5 580.0,124.3 584.4,123.5 590.0,125.7 589.1,127.4 577.1,127.5ZM613.5,136.6 605.5,130.0 615.8,130.8 616.4,134.1 613.5,136.6ZM611.0,123.6 608.1,122.1 612.8,119.3 624.2,120.3 623.1,122.1 611.0,123.6ZM613.6,119.2 608.4,121.5 602.7,120.5 600.9,121.6 594.3,117.2 601.0,115.4 613.6,119.2ZM626.7,139.7 624.7,133.0 642.6,133.6 639.6,136.8 641.4,138.1 626.7,139.7ZM641.2,129.4 645.6,130.1 643.2,130.6 642.6,133.6 626.3,133.4 625.7,131.5 621.7,131.0 618.2,127.7 626.1,122.8 631.3,123.7 636.2,122.3 640.6,125.7 641.2,129.4ZM645.8,126.6 643.1,126.9 641.2,129.3 640.6,125.7 636.0,122.4 643.2,123.1 645.8,126.6ZM628.4,116.7 626.8,114.0 629.0,113.3 646.5,114.9 647.4,112.9 653.7,112.1 661.1,117.1 666.2,116.9 674.4,119.7 673.7,123.5 660.0,127.6 665.0,130.3 658.0,132.0 653.5,129.5 656.6,127.7 651.3,127.3 653.7,126.4 650.9,124.9 651.5,126.4 645.2,128.4 645.6,129.9 642.3,129.9 641.2,129.3 643.1,126.9 646.5,126.9 643.2,123.1 638.8,121.8 631.3,123.7 625.4,123.1 623.2,122.0 628.4,116.7ZM743.6,165.9 741.1,168.4 749.3,175.2 745.1,177.4 744.1,180.4 731.6,178.5 729.8,175.2 720.7,176.2 713.4,173.2 708.9,167.5 705.6,166.7 704.2,168.0 700.5,162.0 696.4,160.6 694.1,158.1 696.4,153.5 693.4,153.0 688.6,144.6 690.2,143.6 696.0,145.8 700.0,143.7 703.9,148.8 712.6,151.5 718.7,150.9 718.2,149.6 725.3,147.4 734.0,149.2 739.8,151.6 738.7,157.8 743.6,165.9ZM683.0,268.9 681.6,270.0 673.8,272.3 666.3,271.9 663.7,266.8 654.3,264.4 649.4,255.1 654.0,251.1 652.9,245.7 663.7,245.5 674.8,250.6 679.5,254.7 678.2,258.1 680.5,260.5 679.6,264.3 683.0,268.9ZM649.6,254.1 648.6,249.5 653.2,249.0 654.0,251.1 649.6,254.1ZM669.9,231.9 665.7,226.3 660.4,223.2 663.8,221.6 664.2,216.6 669.7,211.2 670.8,207.3 673.9,207.7 674.9,205.8 683.9,207.7 688.7,211.8 687.0,215.5 690.5,215.5 690.3,217.5 693.9,220.5 706.1,223.0 697.0,230.7 687.5,233.1 684.3,232.3 680.5,234.5 669.9,231.9ZM657.7,234.1 653.1,234.0 650.3,231.4 644.7,231.5 636.8,223.4 633.5,222.1 636.3,217.3 645.3,219.7 651.3,217.3 654.8,218.6 658.6,215.3 657.5,213.0 660.9,212.5 660.8,216.2 663.2,217.6 663.8,221.5 660.4,223.2 665.7,226.3 669.5,231.5 667.9,230.4 657.7,234.1ZM602.4,243.2 604.2,244.6 603.4,248.9 597.9,247.7 595.2,248.9 596.2,252.2 593.9,252.8 586.5,244.5 587.5,245.2 588.5,242.1 590.6,242.5 588.4,241.6 589.3,240.5 594.6,240.5 594.6,237.2 600.5,237.4 600.1,239.9 604.1,240.7 602.4,243.2ZM553.6,231.2 550.5,230.3 550.1,226.0 552.4,222.5 551.4,215.5 559.5,215.2 561.2,217.3 561.6,225.9 563.6,227.7 553.6,231.2ZM543.8,230.0 537.0,232.1 537.3,228.4 533.7,226.8 534.9,221.9 536.7,222.1 535.1,218.2 536.8,216.9 541.0,216.2 545.8,218.8 551.9,219.3 552.4,222.5 550.1,226.4 551.6,230.1 543.8,230.0ZM544.3,152.6 537.9,149.1 539.6,147.5 537.9,143.8 539.5,143.8 539.8,140.4 542.0,139.1 534.2,138.3 533.3,135.1 537.8,133.5 569.6,137.2 562.0,141.0 557.9,149.0 544.3,152.6ZM286.2,208.5 281.2,207.3 280.6,204.8 282.2,202.8 286.1,202.7 283.4,199.9 284.9,198.5 290.4,198.5 289.7,203.3 292.7,203.7 286.2,208.5ZM307.6,222.9 302.3,218.1 299.4,218.2 298.7,215.8 305.7,215.7 308.8,219.1 307.6,222.9ZM347.0,238.7 349.1,241.3 346.3,241.5 348.3,246.0 346.7,253.6 344.3,252.5 346.2,249.6 337.6,249.1 331.8,243.4 323.9,242.0 319.0,238.9 325.2,233.2 322.8,224.9 325.1,223.2 324.3,221.4 326.3,223.2 325.8,221.6 329.9,219.4 330.5,216.4 342.2,211.8 343.9,213.0 339.6,215.2 336.7,220.0 338.5,220.2 339.4,224.4 346.4,225.6 348.4,227.7 354.5,227.5 353.1,231.7 354.8,234.5 353.1,236.0 354.3,237.7 347.0,238.7ZM760.2,147.6 759.0,150.0 755.2,149.6 755.1,148.0 746.2,145.0 740.1,140.2 734.8,139.5 734.3,137.5 729.8,136.0 725.5,138.3 725.8,139.9 722.8,139.7 721.3,130.5 728.5,129.1 739.5,134.3 747.7,133.7 751.5,135.5 754.0,140.0 759.5,141.5 766.2,137.3 764.0,139.2 773.0,141.0 769.1,142.6 765.1,142.1 764.9,140.4 762.0,141.0 760.1,144.1 757.0,144.3 760.2,147.6ZM741.1,168.4 743.6,165.4 740.5,164.3 739.2,160.4 740.4,154.0 744.8,154.9 752.9,149.1 763.5,150.2 767.7,146.8 770.4,151.2 775.0,149.3 779.8,149.9 770.5,151.9 769.9,157.9 766.4,158.0 767.9,159.7 765.6,160.5 765.5,163.1 758.0,165.0 757.0,168.4 750.9,169.5 741.1,168.4ZM670.5,164.9 672.9,166.8 671.6,168.0 667.5,170.0 664.1,169.6 665.3,161.4 669.1,162.2 674.7,159.6 676.5,162.4 670.5,164.9ZM692.0,211.3 689.1,204.9 690.7,199.5 702.7,200.6 708.2,196.6 717.0,195.5 720.7,201.4 718.2,204.0 692.0,211.3ZM589.7,173.3 588.1,177.6 590.8,181.6 594.6,182.3 596.0,184.2 577.5,194.4 570.1,195.6 569.7,193.4 534.1,174.8 535.1,170.7 543.5,169.2 549.2,166.2 549.1,163.9 551.5,162.8 556.4,162.8 553.4,155.3 568.6,151.0 585.3,150.7 584.3,156.4 582.1,158.4 586.7,162.7 589.7,173.3ZM522.8,206.1 516.4,201.3 510.7,201.7 509.9,203.5 511.6,198.1 511.1,192.5 508.9,189.7 520.8,189.7 520.6,185.8 523.9,184.3 524.0,178.0 534.0,178.0 534.1,174.8 545.5,180.5 540.2,180.5 543.3,204.3 531.7,203.8 526.9,205.2 525.1,203.9 522.8,206.1ZM511.2,209.0 506.8,206.1 510.7,201.7 516.4,201.3 523.1,206.3 525.4,212.0 509.2,212.2 513.3,210.9 509.1,211.6 509.3,210.1 518.0,209.6 511.2,209.0ZM514.1,215.7 512.7,213.7 514.4,213.1 511.5,213.7 511.2,212.1 509.2,212.2 518.3,211.3 518.3,213.7 514.1,215.7ZM703.4,234.3 686.7,247.2 685.0,245.2 684.9,236.0 688.4,232.5 697.0,230.7 706.1,223.0 708.9,219.4 708.8,214.9 715.8,213.4 716.4,216.9 703.4,234.3ZM686.7,247.2 679.5,254.7 674.8,250.6 663.4,245.5 666.8,238.2 663.6,232.5 667.9,230.4 676.2,234.0 687.7,233.1 684.9,236.0 685.0,245.2 686.7,247.2ZM588.8,232.8 585.9,231.7 587.0,228.4 590.9,225.5 594.5,226.9 596.2,225.3 601.8,215.4 604.4,214.3 603.8,210.3 607.7,218.0 602.4,218.9 607.4,223.5 603.8,227.9 609.3,238.7 590.5,237.6 588.8,232.8ZM594.6,238.7 594.6,240.5 588.5,240.0 589.9,237.1 594.6,238.7ZM609.2,314.4 605.7,311.3 603.6,299.4 595.6,286.1 615.8,286.5 622.9,288.1 635.7,287.0 631.3,289.2 630.4,288.0 623.4,288.8 623.2,297.9 620.1,298.0 619.6,314.1 614.2,315.3 611.0,313.1 609.2,314.4ZM561.6,225.9 561.2,217.3 559.5,215.2 562.7,215.5 564.9,220.3 565.4,227.3 561.6,225.9ZM551.4,215.5 551.6,219.5 543.2,216.9 543.6,213.4 546.6,212.2 547.9,209.3 549.5,210.1 552.1,207.4 559.3,205.3 567.3,213.3 562.9,215.6 551.4,215.5ZM666.3,285.8 663.7,282.7 664.7,279.5 659.1,277.0 661.8,273.9 662.4,269.4 660.3,266.5 665.0,268.0 666.3,271.9 664.4,273.5 664.9,276.3 668.8,280.2 666.3,285.8ZM657.8,307.8 658.4,310.1 656.0,310.1 654.1,299.0 659.6,293.1 659.8,284.7 652.1,283.0 651.6,280.5 660.7,278.0 664.1,279.0 663.7,282.7 666.8,285.8 668.8,280.2 664.9,276.3 665.2,271.9 673.8,272.3 683.2,269.2 682.9,281.8 664.2,292.0 667.0,298.4 666.5,303.3 657.8,307.8ZM608.7,252.5 604.8,255.2 603.9,253.7 596.6,255.5 593.9,252.8 596.3,252.1 595.3,248.8 598.5,247.6 603.0,249.2 603.9,247.7 604.2,244.6 602.2,243.5 604.1,240.7 600.1,239.9 600.5,237.6 609.0,238.9 610.6,234.2 616.3,233.9 614.1,244.3 609.4,248.5 608.7,252.5ZM714.7,179.9 712.6,181.4 713.2,177.7 714.7,179.9ZM940.8,155.1 932.7,156.5 933.3,152.8 930.6,151.1 933.1,150.5 931.0,148.6 931.9,147.5 935.6,146.4 938.5,148.8 941.3,153.0 940.8,155.1ZM691.4,150.1 667.6,150.9 666.4,153.4 665.8,150.7 656.5,152.9 650.1,150.8 647.3,152.7 643.6,150.8 640.4,151.3 643.2,150.4 640.1,150.6 639.8,148.0 636.8,147.3 639.5,146.9 638.7,144.1 636.2,144.3 637.9,142.0 644.6,142.1 647.2,141.2 644.9,139.9 650.9,140.3 656.8,138.0 661.7,137.8 671.6,140.7 684.0,139.0 690.8,143.9 688.6,144.6 691.4,150.1ZM636.3,142.9 638.2,141.5 635.9,141.2 637.3,138.1 644.7,139.9 636.3,142.9ZM372.5,217.5 374.8,215.9 374.5,217.7 372.5,217.5ZM1046.5,359.6 1038.6,358.0 1046.5,353.1 1055.1,350.1 1062.6,344.5 1064.1,344.3 1063.5,346.2 1067.4,345.5 1060.1,351.2 1060.4,352.6 1054.8,353.7 1046.5,359.6ZM317.3,260.8 312.9,258.2 312.1,254.2 315.0,251.5 314.7,254.1 319.0,255.5 321.1,251.5 329.5,246.9 330.7,243.1 337.6,249.1 346.4,249.8 344.3,252.5 346.7,253.7 337.8,255.8 334.6,261.9 337.2,266.5 340.4,268.0 345.4,266.6 345.3,270.5 348.5,270.4 351.4,274.2 349.6,282.1 351.6,283.8 348.8,288.4 332.1,281.4 317.3,260.8ZM305.5,215.6 299.2,215.2 293.8,210.5 302.6,206.0 308.0,205.5 305.5,215.6ZM695.3,307.0 691.1,303.8 690.2,297.9 694.2,293.0 692.9,286.7 694.6,283.5 700.7,282.9 705.5,279.9 705.4,277.0 708.1,276.5 709.7,272.9 713.0,281.6 712.0,283.0 710.4,281.9 710.8,285.1 702.8,302.6 701.3,305.3 695.3,307.0ZM689.7,212.0 681.9,206.9 674.9,205.8 673.9,207.7 670.8,207.3 671.9,200.3 676.7,198.0 680.4,205.3 680.8,204.2 684.8,206.4 690.8,210.9 689.7,212.0ZM635.4,193.0 632.3,193.0 632.4,194.3 608.0,184.4 602.8,186.5 590.8,181.6 588.1,177.6 589.7,173.3 587.6,167.7 594.3,161.8 594.0,160.0 605.0,162.0 606.8,164.5 616.9,167.3 619.5,166.0 620.2,162.0 625.6,160.6 634.2,163.1 635.4,193.0ZM619.0,330.1 614.5,328.8 612.8,325.1 614.2,322.7 609.2,314.4 611.0,313.1 614.2,315.3 619.6,314.1 619.9,304.9 621.9,310.2 624.9,310.1 629.0,306.2 636.3,307.3 647.4,298.6 654.0,298.9 655.8,307.1 652.1,310.0 654.2,311.3 658.4,310.1 656.6,314.3 642.6,325.6 635.9,328.1 619.0,330.1ZM498.4,83.1 501.8,81.4 495.0,80.8 501.5,79.4 493.9,79.2 497.3,78.8 495.8,78.3 497.5,78.4 497.0,77.5 499.8,78.2 498.4,76.8 502.6,78.0 501.4,78.6 503.1,80.1 505.1,77.8 511.4,78.9 510.8,77.6 517.0,76.7 520.9,77.0 519.2,77.7 523.6,80.3 510.6,84.3 498.4,83.1ZM537.0,232.1 534.8,231.6 525.3,226.2 528.7,221.8 531.1,222.1 531.1,224.6 534.3,224.2 533.7,226.8 537.3,228.4 537.0,232.1ZM508.8,189.5 516.7,177.5 521.3,173.2 529.5,169.8 532.6,161.6 539.8,157.9 542.6,153.5 554.8,156.1 556.4,162.8 551.5,162.8 549.1,163.9 549.2,166.2 543.5,169.2 535.1,170.7 533.7,175.2 525.9,175.8 522.7,180.9 518.3,183.8 515.6,189.2 508.8,189.5ZM762.6,183.3 758.8,178.9 745.0,180.4 745.1,177.4 749.3,175.2 741.1,168.4 750.9,169.5 757.0,168.4 758.0,165.0 765.5,163.1 765.6,160.5 767.9,159.7 766.4,158.0 769.9,157.9 770.5,151.9 779.2,150.4 782.7,151.3 787.1,155.4 778.1,156.4 779.0,160.1 783.3,162.3 781.1,163.4 781.7,165.3 774.5,173.1 770.0,173.0 767.8,175.2 773.3,182.0 762.6,183.3ZM878.0,239.6 875.7,239.8 868.9,235.9 865.1,226.3 868.2,228.9 871.0,227.4 874.3,229.5 878.0,239.6ZM911.0,230.7 915.7,225.4 918.7,226.9 917.9,228.3 923.5,229.6 920.1,230.8 921.4,232.1 913.1,232.0 909.3,239.4 903.0,239.1 897.2,240.9 894.4,239.0 894.4,237.8 899.7,239.6 899.8,236.3 904.6,235.1 907.5,231.5 909.5,233.0 910.6,230.7 911.6,232.2 911.0,230.7ZM587.0,103.7 587.3,105.9 584.3,105.8 582.6,101.6 586.0,101.7 587.6,100.4 582.9,101.1 589.5,98.7 587.3,101.4 590.4,102.2 587.0,103.7ZM595.2,102.9 593.5,106.6 590.4,103.6 595.2,102.9ZM588.3,167.4 586.7,162.7 582.3,158.9 584.8,154.9 584.0,151.7 587.0,149.9 592.7,150.8 590.8,152.8 592.9,155.0 589.6,157.6 594.0,160.0 588.3,167.4ZM703.5,200.3 691.3,199.2 689.6,202.1 683.0,193.6 678.4,190.7 676.0,184.1 672.3,182.1 665.1,172.9 663.2,172.8 664.1,169.6 667.5,170.0 672.9,166.8 669.7,164.3 679.9,163.2 693.2,170.0 704.5,171.6 718.0,185.7 726.0,186.2 727.5,188.1 725.9,193.0 708.2,196.6 703.5,200.3ZM831.8,188.3 830.8,186.8 828.6,188.9 826.3,182.3 824.0,181.4 826.7,179.8 823.8,178.4 824.4,176.5 828.3,177.4 829.2,179.8 837.3,180.7 833.7,183.7 835.3,185.6 837.1,183.7 838.3,191.2 836.5,186.9 833.5,186.5 832.2,184.0 831.8,188.3ZM925.2,147.7 927.7,146.4 926.1,146.0 926.3,144.0 922.8,142.8 928.1,138.7 932.7,139.6 931.8,138.0 937.4,135.7 939.3,137.3 936.9,138.9 937.7,140.9 932.2,143.7 935.5,146.9 925.2,147.7ZM599.0,254.0 597.2,257.4 596.6,255.5 599.0,254.0ZM595.6,286.0 598.0,276.5 602.1,270.8 597.4,258.3 610.3,257.7 613.7,263.2 618.9,263.0 619.5,260.5 626.3,261.2 627.6,271.1 633.0,270.5 632.9,275.5 626.7,275.5 626.6,283.4 630.7,287.1 622.9,288.1 595.6,286.0ZM533.6,150.4 534.8,147.0 532.9,146.3 534.4,145.3 532.2,146.2 535.0,141.1 534.2,138.4 536.1,137.6 542.0,139.1 539.8,140.4 539.5,143.8 537.9,143.8 539.6,147.5 533.6,150.4ZM366.4,374.6 370.2,377.8 377.3,380.1 367.7,380.0 366.4,374.6ZM365.7,358.0 371.6,361.0 370.1,362.7 372.0,362.9 367.4,365.5 367.0,368.0 363.8,368.0 365.8,368.4 363.3,370.7 364.9,371.9 363.0,372.1 367.0,373.8 356.6,372.9 354.8,369.6 352.4,369.9 350.5,366.8 354.3,359.7 354.6,356.2 352.1,355.0 354.8,354.3 352.5,353.9 350.4,344.8 352.7,339.4 350.9,335.1 353.8,328.6 350.5,321.3 352.2,314.0 355.7,310.6 354.5,304.5 357.8,303.1 360.6,297.5 365.6,298.5 366.6,300.2 367.5,298.0 370.9,298.0 376.8,302.5 386.8,305.9 384.9,311.3 393.4,311.6 396.4,306.9 398.5,307.1 399.1,310.8 387.9,319.4 387.1,328.7 391.4,331.3 393.5,335.3 389.3,339.2 377.5,340.0 378.5,345.2 370.4,345.1 371.4,348.3 374.9,348.2 375.6,349.9 371.7,349.6 373.7,350.5 371.1,352.2 371.1,355.3 365.7,358.0ZM1062.5,298.8 1056.9,296.4 1054.7,293.2 1062.5,298.8ZM380.1,239.7 377.0,236.3 378.5,233.2 377.2,230.3 372.9,228.1 376.3,225.4 375.1,224.2 377.3,221.6 381.9,224.6 381.2,227.0 382.4,225.8 385.8,227.8 383.0,232.9 387.7,238.1 380.1,239.7ZM804.0,219.1 809.4,224.7 806.0,228.1 803.3,226.0 803.6,219.0 804.0,219.1ZM923.7,187.4 920.9,183.9 924.3,179.8 925.8,180.5 923.7,187.4ZM358.0,198.1 357.1,196.7 361.7,197.0 358.0,198.1ZM940.5,266.7 940.1,265.6 947.5,264.0 940.5,266.7ZM393.3,372.6 394.3,373.3 391.3,373.3 393.0,371.1 396.5,371.7 393.3,372.6ZM388.5,373.3 390.1,372.2 388.3,371.4 392.4,371.5 388.5,373.3ZM394.7,330.2 387.4,327.7 388.5,318.5 390.9,318.3 402.7,324.8 401.3,329.0 394.7,330.2ZM371.5,298.6 367.6,298.0 366.6,300.2 365.6,298.5 360.6,297.5 355.9,300.0 352.6,294.0 353.4,291.6 349.2,286.2 351.6,283.8 349.6,282.1 351.4,274.2 348.5,270.4 351.4,270.8 361.0,267.2 362.5,273.0 376.5,277.5 377.8,283.7 383.3,283.7 383.3,286.1 386.3,288.6 385.3,293.1 381.6,291.2 373.7,292.1 371.5,298.6ZM662.3,164.0 665.9,159.5 663.6,162.6 663.6,164.6 665.2,164.3 664.0,169.3 662.3,164.0ZM663.8,162.0 665.5,163.6 663.6,164.6 663.8,162.0ZM825.2,175.1 828.1,172.3 835.2,174.8 834.8,176.0 825.2,175.1ZM631.1,113.1 626.8,114.2 626.0,108.2 632.3,107.6 634.3,103.8 638.4,102.6 646.4,104.1 646.2,106.0 652.1,109.4 648.4,110.0 649.7,112.7 647.4,112.9 646.5,114.9 631.1,113.1ZM865.1,139.0 854.4,136.7 839.3,136.2 835.5,132.3 821.8,130.0 821.3,126.6 818.6,123.9 811.1,121.6 810.3,120.1 821.9,115.8 837.0,118.7 839.1,117.3 837.2,115.5 839.3,112.7 848.9,114.5 853.4,117.5 862.9,117.2 869.3,119.7 875.5,120.2 884.6,117.3 890.4,118.0 891.9,118.4 890.5,123.2 898.7,123.0 903.8,125.8 895.5,127.0 887.7,131.1 882.3,130.4 881.6,132.0 883.7,133.8 877.6,136.9 865.1,139.0ZM879.0,207.1 880.1,203.8 874.4,197.3 865.1,199.1 865.6,194.1 863.2,194.2 861.9,192.2 864.6,189.1 866.8,189.9 866.0,186.8 870.0,188.7 870.8,190.8 875.4,191.4 876.6,193.0 873.5,194.8 885.4,202.8 885.7,206.6 882.2,206.8 881.8,208.2 879.0,207.1ZM773.0,141.0 764.0,139.2 767.0,136.0 773.2,137.0 774.7,134.8 789.5,136.0 793.0,137.8 782.5,142.1 778.1,141.7 775.7,144.3 762.3,144.2 762.8,142.7 773.0,141.0ZM616.5,120.0 602.0,115.9 599.8,110.9 601.1,108.4 599.8,108.2 610.1,105.9 625.5,107.4 627.4,111.1 625.4,112.3 628.4,116.7 624.5,119.2 625.2,120.5 616.5,120.0ZM759.0,150.0 760.2,147.6 757.0,144.3 760.1,144.1 762.0,141.0 764.9,140.4 767.0,142.5 762.8,142.7 762.4,144.2 775.1,144.4 780.5,149.5 775.0,149.3 770.7,151.3 767.7,146.8 763.5,150.2 759.0,150.0ZM543.6,213.4 543.2,216.9 535.7,217.6 532.7,212.0 525.2,212.7 522.9,207.0 525.1,203.9 526.9,205.2 531.7,203.8 543.3,204.3 540.2,180.5 545.5,180.5 569.7,193.4 569.5,195.3 572.8,195.1 572.7,202.0 570.6,204.6 557.8,205.3 543.6,213.4ZM659.6,293.1 654.1,299.0 644.3,296.9 636.3,287.7 641.8,287.9 650.4,282.0 659.8,284.7 659.6,293.1ZM907.5,231.5 910.8,230.4 909.5,233.0 907.5,231.5ZM653.4,311.1 652.1,309.2 654.1,307.4 656.0,310.1 653.4,311.1ZM395.5,228.6 393.9,230.7 394.8,235.9 387.1,237.9 383.1,233.0 383.5,230.9 386.5,228.0 395.5,228.6ZM396.1,309.6 393.4,311.6 384.9,311.3 386.8,305.9 376.9,302.6 371.6,298.8 373.6,292.1 381.6,291.2 384.5,292.6 385.5,298.2 391.9,298.7 393.6,302.8 396.5,302.7 396.1,309.6ZM813.8,172.2 823.2,173.4 823.5,176.9 808.9,174.7 798.6,170.7 802.7,167.0 813.8,172.2ZM642.5,319.5 640.4,317.2 645.4,314.4 647.7,316.4 642.5,319.5ZM576.8,208.3 573.5,208.8 571.1,213.7 568.6,212.0 567.3,213.3 566.4,211.2 563.0,210.4 560.7,205.5 570.6,204.6 572.7,202.0 572.8,195.1 577.5,194.4 596.0,184.2 602.8,186.5 605.0,185.5 608.2,192.2 606.8,200.7 600.8,206.9 601.3,208.7 589.1,211.0 576.8,208.3Z"/>
</defs><rect width="1120" height="421" fill="#090a10"/><ellipse cx="258" cy="144" rx="365" ry="272" fill="url(#kn-mint)"/><ellipse cx="811" cy="202" rx="437" ry="274" fill="url(#kn-violet)"/><path d="M88.3,423.0 77.9,410.5 68.3,398.0 59.4,385.5 51.3,373.0 43.9,360.5 37.3,348.0 31.4,335.5 26.3,323.0 21.9,310.5 18.2,298.0 15.3,285.5 13.1,273.0 11.7,260.5 11.1,248.0 11.1,235.5 12.0,223.0 13.5,210.5 15.8,198.0 18.9,185.5 22.7,173.0 27.2,160.5 32.5,148.0 38.6,135.5 45.4,123.0 52.9,110.5 61.2,98.0 70.2,85.5 79.9,73.0 90.5,60.5 101.7,48.0 113.7,35.5 126.5,23.0 140.0,10.5 154.2,-2.0" fill="none" stroke="#bcb2fd" opacity=".085" stroke-width=".7"/><path d="M127.6,423.0 118.1,410.5 109.3,398.0 101.2,385.5 93.7,373.0 86.9,360.5 80.9,348.0 75.5,335.5 70.7,323.0 66.7,310.5 63.4,298.0 60.7,285.5 58.7,273.0 57.4,260.5 56.8,248.0 56.9,235.5 57.6,223.0 59.1,210.5 61.2,198.0 64.0,185.5 67.5,173.0 71.6,160.5 76.5,148.0 82.0,135.5 88.2,123.0 95.1,110.5 102.7,98.0 111.0,85.5 120.0,73.0 129.6,60.5 139.9,48.0 150.9,35.5 162.6,23.0 175.0,10.5 188.0,-2.0" fill="none" stroke="#bcb2fd" opacity=".085" stroke-width=".7"/><path d="M166.9,423.0 158.3,410.5 150.3,398.0 142.9,385.5 136.1,373.0 129.9,360.5 124.4,348.0 119.5,335.5 115.2,323.0 111.6,310.5 108.5,298.0 106.1,285.5 104.3,273.0 103.1,260.5 102.5,248.0 102.6,235.5 103.3,223.0 104.6,210.5 106.5,198.0 109.1,185.5 112.2,173.0 116.0,160.5 120.4,148.0 125.5,135.5 131.1,123.0 137.4,110.5 144.3,98.0 151.8,85.5 160.0,73.0 168.7,60.5 178.1,48.0 188.1,35.5 198.7,23.0 210.0,10.5 221.8,-2.0" fill="none" stroke="#bcb2fd" opacity=".085" stroke-width=".7"/><path d="M206.2,423.0 198.5,410.5 191.2,398.0 184.6,385.5 178.5,373.0 173.0,360.5 168.0,348.0 163.6,335.5 159.7,323.0 156.4,310.5 153.7,298.0 151.5,285.5 149.9,273.0 148.8,260.5 148.3,248.0 148.4,235.5 149.0,223.0 150.1,210.5 151.9,198.0 154.2,185.5 157.0,173.0 160.4,160.5 164.4,148.0 168.9,135.5 174.0,123.0 179.7,110.5 185.9,98.0 192.6,85.5 200.0,73.0 207.8,60.5 216.3,48.0 225.3,35.5 234.9,23.0 245.0,10.5 255.7,-2.0" fill="none" stroke="#bcb2fd" opacity=".085" stroke-width=".7"/><path d="M245.5,423.0 238.6,410.5 232.2,398.0 226.3,385.5 220.9,373.0 216.0,360.5 211.5,348.0 207.6,335.5 204.2,323.0 201.2,310.5 198.8,298.0 196.9,285.5 195.4,273.0 194.5,260.5 194.0,248.0 194.1,235.5 194.6,223.0 195.7,210.5 197.2,198.0 199.3,185.5 201.8,173.0 204.8,160.5 208.4,148.0 212.4,135.5 216.9,123.0 221.9,110.5 227.4,98.0 233.5,85.5 240.0,73.0 247.0,60.5 254.5,48.0 262.5,35.5 271.0,23.0 280.0,10.5 289.5,-2.0" fill="none" stroke="#bcb2fd" opacity=".085" stroke-width=".7"/><path d="M284.8,423.0 278.8,410.5 273.2,398.0 268.0,385.5 263.3,373.0 259.0,360.5 255.1,348.0 251.7,335.5 248.7,323.0 246.1,310.5 244.0,298.0 242.3,285.5 241.0,273.0 240.2,260.5 239.8,248.0 239.8,235.5 240.3,223.0 241.2,210.5 242.6,198.0 244.4,185.5 246.6,173.0 249.2,160.5 252.3,148.0 255.8,135.5 259.8,123.0 264.2,110.5 269.0,98.0 274.3,85.5 280.0,73.0 286.1,60.5 292.7,48.0 299.7,35.5 307.1,23.0 315.0,10.5 323.3,-2.0" fill="none" stroke="#bcb2fd" opacity=".085" stroke-width=".7"/><path d="M324.1,423.0 319.0,410.5 314.2,398.0 309.7,385.5 305.7,373.0 302.0,360.5 298.7,348.0 295.7,335.5 293.1,323.0 290.9,310.5 289.1,298.0 287.7,285.5 286.6,273.0 285.9,260.5 285.5,248.0 285.6,235.5 286.0,223.0 286.8,210.5 287.9,198.0 289.4,185.5 291.3,173.0 293.6,160.5 296.3,148.0 299.3,135.5 302.7,123.0 306.4,110.5 310.6,98.0 315.1,85.5 320.0,73.0 325.2,60.5 330.9,48.0 336.9,35.5 343.2,23.0 350.0,10.5 357.1,-2.0" fill="none" stroke="#bcb2fd" opacity=".085" stroke-width=".7"/><path d="M363.5,423.0 359.1,410.5 355.1,398.0 351.4,385.5 348.0,373.0 345.0,360.5 342.2,348.0 339.8,335.5 337.6,323.0 335.8,310.5 334.3,298.0 333.0,285.5 332.1,273.0 331.6,260.5 331.3,248.0 331.3,235.5 331.6,223.0 332.3,210.5 333.3,198.0 334.5,185.5 336.1,173.0 338.0,160.5 340.2,148.0 342.7,135.5 345.6,123.0 348.7,110.5 352.2,98.0 355.9,85.5 360.0,73.0 364.4,60.5 369.0,48.0 374.1,35.5 379.4,23.0 385.0,10.5 390.9,-2.0" fill="none" stroke="#bcb2fd" opacity=".085" stroke-width=".7"/><path d="M402.8,423.0 399.3,410.5 396.1,398.0 393.1,385.5 390.4,373.0 388.0,360.5 385.8,348.0 383.8,335.5 382.1,323.0 380.6,310.5 379.4,298.0 378.4,285.5 377.7,273.0 377.2,260.5 377.0,248.0 377.0,235.5 377.3,223.0 377.8,210.5 378.6,198.0 379.6,185.5 380.9,173.0 382.4,160.5 384.2,148.0 386.2,135.5 388.5,123.0 391.0,110.5 393.7,98.0 396.7,85.5 400.0,73.0 403.5,60.5 407.2,48.0 411.2,35.5 415.5,23.0 420.0,10.5 424.7,-2.0" fill="none" stroke="#bcb2fd" opacity=".085" stroke-width=".7"/><path d="M442.1,423.0 439.5,410.5 437.1,398.0 434.9,385.5 432.8,373.0 431.0,360.5 429.3,348.0 427.9,335.5 426.6,323.0 425.5,310.5 424.6,298.0 423.8,285.5 423.3,273.0 422.9,260.5 422.8,248.0 422.8,235.5 423.0,223.0 423.4,210.5 424.0,198.0 424.7,185.5 425.7,173.0 426.8,160.5 428.1,148.0 429.6,135.5 431.3,123.0 433.2,110.5 435.3,98.0 437.5,85.5 440.0,73.0 442.6,60.5 445.4,48.0 448.4,35.5 451.6,23.0 455.0,10.5 458.6,-2.0" fill="none" stroke="#bcb2fd" opacity=".085" stroke-width=".7"/><path d="M481.4,423.0 479.7,410.5 478.1,398.0 476.6,385.5 475.2,373.0 474.0,360.5 472.9,348.0 471.9,335.5 471.0,323.0 470.3,310.5 469.7,298.0 469.2,285.5 468.9,273.0 468.6,260.5 468.5,248.0 468.5,235.5 468.7,223.0 468.9,210.5 469.3,198.0 469.8,185.5 470.4,173.0 471.2,160.5 472.1,148.0 473.1,135.5 474.2,123.0 475.5,110.5 476.9,98.0 478.4,85.5 480.0,73.0 481.7,60.5 483.6,48.0 485.6,35.5 487.7,23.0 490.0,10.5 492.4,-2.0" fill="none" stroke="#bcb2fd" opacity=".085" stroke-width=".7"/><path d="M520.7,423.0 519.8,410.5 519.0,398.0 518.3,385.5 517.6,373.0 517.0,360.5 516.4,348.0 516.0,335.5 515.5,323.0 515.2,310.5 514.9,298.0 514.6,285.5 514.4,273.0 514.3,260.5 514.3,248.0 514.3,235.5 514.3,223.0 514.5,210.5 514.7,198.0 514.9,185.5 515.2,173.0 515.6,160.5 516.0,148.0 516.5,135.5 517.1,123.0 517.7,110.5 518.4,98.0 519.2,85.5 520.0,73.0 520.9,60.5 521.8,48.0 522.8,35.5 523.9,23.0 525.0,10.5 526.2,-2.0" fill="none" stroke="#bcb2fd" opacity=".085" stroke-width=".7"/><path d="M560.0,423.0 560.0,410.5 560.0,398.0 560.0,385.5 560.0,373.0 560.0,360.5 560.0,348.0 560.0,335.5 560.0,323.0 560.0,310.5 560.0,298.0 560.0,285.5 560.0,273.0 560.0,260.5 560.0,248.0 560.0,235.5 560.0,223.0 560.0,210.5 560.0,198.0 560.0,185.5 560.0,173.0 560.0,160.5 560.0,148.0 560.0,135.5 560.0,123.0 560.0,110.5 560.0,98.0 560.0,85.5 560.0,73.0 560.0,60.5 560.0,48.0 560.0,35.5 560.0,23.0 560.0,10.5 560.0,-2.0" fill="none" stroke="#bcb2fd" opacity=".085" stroke-width=".7"/><path d="M599.3,423.0 600.2,410.5 601.0,398.0 601.7,385.5 602.4,373.0 603.0,360.5 603.6,348.0 604.0,335.5 604.5,323.0 604.8,310.5 605.1,298.0 605.4,285.5 605.6,273.0 605.7,260.5 605.7,248.0 605.7,235.5 605.7,223.0 605.5,210.5 605.3,198.0 605.1,185.5 604.8,173.0 604.4,160.5 604.0,148.0 603.5,135.5 602.9,123.0 602.3,110.5 601.6,98.0 600.8,85.5 600.0,73.0 599.1,60.5 598.2,48.0 597.2,35.5 596.1,23.0 595.0,10.5 593.8,-2.0" fill="none" stroke="#bcb2fd" opacity=".085" stroke-width=".7"/><path d="M638.6,423.0 640.3,410.5 641.9,398.0 643.4,385.5 644.8,373.0 646.0,360.5 647.1,348.0 648.1,335.5 649.0,323.0 649.7,310.5 650.3,298.0 650.8,285.5 651.1,273.0 651.4,260.5 651.5,248.0 651.5,235.5 651.3,223.0 651.1,210.5 650.7,198.0 650.2,185.5 649.6,173.0 648.8,160.5 647.9,148.0 646.9,135.5 645.8,123.0 644.5,110.5 643.1,98.0 641.6,85.5 640.0,73.0 638.3,60.5 636.4,48.0 634.4,35.5 632.3,23.0 630.0,10.5 627.6,-2.0" fill="none" stroke="#bcb2fd" opacity=".085" stroke-width=".7"/><path d="M677.9,423.0 680.5,410.5 682.9,398.0 685.1,385.5 687.2,373.0 689.0,360.5 690.7,348.0 692.1,335.5 693.4,323.0 694.5,310.5 695.4,298.0 696.2,285.5 696.7,273.0 697.1,260.5 697.2,248.0 697.2,235.5 697.0,223.0 696.6,210.5 696.0,198.0 695.3,185.5 694.3,173.0 693.2,160.5 691.9,148.0 690.4,135.5 688.7,123.0 686.8,110.5 684.7,98.0 682.5,85.5 680.0,73.0 677.4,60.5 674.6,48.0 671.6,35.5 668.4,23.0 665.0,10.5 661.4,-2.0" fill="none" stroke="#bcb2fd" opacity=".085" stroke-width=".7"/><path d="M717.2,423.0 720.7,410.5 723.9,398.0 726.9,385.5 729.6,373.0 732.0,360.5 734.2,348.0 736.2,335.5 737.9,323.0 739.4,310.5 740.6,298.0 741.6,285.5 742.3,273.0 742.8,260.5 743.0,248.0 743.0,235.5 742.7,223.0 742.2,210.5 741.4,198.0 740.4,185.5 739.1,173.0 737.6,160.5 735.8,148.0 733.8,135.5 731.5,123.0 729.0,110.5 726.3,98.0 723.3,85.5 720.0,73.0 716.5,60.5 712.8,48.0 708.8,35.5 704.5,23.0 700.0,10.5 695.3,-2.0" fill="none" stroke="#bcb2fd" opacity=".085" stroke-width=".7"/><path d="M756.5,423.0 760.9,410.5 764.9,398.0 768.6,385.5 772.0,373.0 775.0,360.5 777.8,348.0 780.2,335.5 782.4,323.0 784.2,310.5 785.7,298.0 787.0,285.5 787.9,273.0 788.4,260.5 788.7,248.0 788.7,235.5 788.4,223.0 787.7,210.5 786.7,198.0 785.5,185.5 783.9,173.0 782.0,160.5 779.8,148.0 777.3,135.5 774.4,123.0 771.3,110.5 767.8,98.0 764.1,85.5 760.0,73.0 755.6,60.5 751.0,48.0 745.9,35.5 740.6,23.0 735.0,10.5 729.1,-2.0" fill="none" stroke="#bcb2fd" opacity=".085" stroke-width=".7"/><path d="M795.9,423.0 801.0,410.5 805.8,398.0 810.3,385.5 814.3,373.0 818.0,360.5 821.3,348.0 824.3,335.5 826.9,323.0 829.1,310.5 830.9,298.0 832.3,285.5 833.4,273.0 834.1,260.5 834.5,248.0 834.4,235.5 834.0,223.0 833.2,210.5 832.1,198.0 830.6,185.5 828.7,173.0 826.4,160.5 823.7,148.0 820.7,135.5 817.3,123.0 813.6,110.5 809.4,98.0 804.9,85.5 800.0,73.0 794.8,60.5 789.1,48.0 783.1,35.5 776.8,23.0 770.0,10.5 762.9,-2.0" fill="none" stroke="#bcb2fd" opacity=".085" stroke-width=".7"/><path d="M835.2,423.0 841.2,410.5 846.8,398.0 852.0,385.5 856.7,373.0 861.0,360.5 864.9,348.0 868.3,335.5 871.3,323.0 873.9,310.5 876.0,298.0 877.7,285.5 879.0,273.0 879.8,260.5 880.2,248.0 880.2,235.5 879.7,223.0 878.8,210.5 877.4,198.0 875.6,185.5 873.4,173.0 870.8,160.5 867.7,148.0 864.2,135.5 860.2,123.0 855.8,110.5 851.0,98.0 845.7,85.5 840.0,73.0 833.9,60.5 827.3,48.0 820.3,35.5 812.9,23.0 805.0,10.5 796.7,-2.0" fill="none" stroke="#bcb2fd" opacity=".085" stroke-width=".7"/><path d="M874.5,423.0 881.4,410.5 887.8,398.0 893.7,385.5 899.1,373.0 904.0,360.5 908.5,348.0 912.4,335.5 915.8,323.0 918.8,310.5 921.2,298.0 923.1,285.5 924.6,273.0 925.5,260.5 926.0,248.0 925.9,235.5 925.4,223.0 924.3,210.5 922.8,198.0 920.7,185.5 918.2,173.0 915.2,160.5 911.6,148.0 907.6,135.5 903.1,123.0 898.1,110.5 892.6,98.0 886.5,85.5 880.0,73.0 873.0,60.5 865.5,48.0 857.5,35.5 849.0,23.0 840.0,10.5 830.5,-2.0" fill="none" stroke="#bcb2fd" opacity=".085" stroke-width=".7"/><path d="M913.8,423.0 921.5,410.5 928.8,398.0 935.4,385.5 941.5,373.0 947.0,360.5 952.0,348.0 956.4,335.5 960.3,323.0 963.6,310.5 966.3,298.0 968.5,285.5 970.1,273.0 971.2,260.5 971.7,248.0 971.6,235.5 971.0,223.0 969.9,210.5 968.1,198.0 965.8,185.5 963.0,173.0 959.6,160.5 955.6,148.0 951.1,135.5 946.0,123.0 940.3,110.5 934.1,98.0 927.4,85.5 920.0,73.0 912.2,60.5 903.7,48.0 894.7,35.5 885.1,23.0 875.0,10.5 864.3,-2.0" fill="none" stroke="#bcb2fd" opacity=".085" stroke-width=".7"/><path d="M953.1,423.0 961.7,410.5 969.7,398.0 977.1,385.5 983.9,373.0 990.1,360.5 995.6,348.0 1000.5,335.5 1004.8,323.0 1008.4,310.5 1011.5,298.0 1013.9,285.5 1015.7,273.0 1016.9,260.5 1017.5,248.0 1017.4,235.5 1016.7,223.0 1015.4,210.5 1013.5,198.0 1010.9,185.5 1007.8,173.0 1004.0,160.5 999.6,148.0 994.5,135.5 988.9,123.0 982.6,110.5 975.7,98.0 968.2,85.5 960.0,73.0 951.3,60.5 941.9,48.0 931.9,35.5 921.3,23.0 910.0,10.5 898.2,-2.0" fill="none" stroke="#bcb2fd" opacity=".085" stroke-width=".7"/><path d="M992.4,423.0 1001.9,410.5 1010.7,398.0 1018.8,385.5 1026.3,373.0 1033.1,360.5 1039.1,348.0 1044.5,335.5 1049.3,323.0 1053.3,310.5 1056.6,298.0 1059.3,285.5 1061.3,273.0 1062.6,260.5 1063.2,248.0 1063.1,235.5 1062.4,223.0 1060.9,210.5 1058.8,198.0 1056.0,185.5 1052.5,173.0 1048.4,160.5 1043.5,148.0 1038.0,135.5 1031.8,123.0 1024.9,110.5 1017.3,98.0 1009.0,85.5 1000.0,73.0 990.4,60.5 980.1,48.0 969.1,35.5 957.4,23.0 945.0,10.5 932.0,-2.0" fill="none" stroke="#bcb2fd" opacity=".085" stroke-width=".7"/><path d="M1031.7,423.0 1042.1,410.5 1051.7,398.0 1060.6,385.5 1068.7,373.0 1076.1,360.5 1082.7,348.0 1088.6,335.5 1093.7,323.0 1098.1,310.5 1101.8,298.0 1104.7,285.5 1106.9,273.0 1108.3,260.5 1108.9,248.0 1108.9,235.5 1108.0,223.0 1106.5,210.5 1104.2,198.0 1101.1,185.5 1097.3,173.0 1092.8,160.5 1087.5,148.0 1081.4,135.5 1074.6,123.0 1067.1,110.5 1058.8,98.0 1049.8,85.5 1040.1,73.0 1029.5,60.5 1018.3,48.0 1006.3,35.5 993.5,23.0 980.0,10.5 965.8,-2.0" fill="none" stroke="#bcb2fd" opacity=".085" stroke-width=".7"/><path stroke="#bcb2fd" opacity=".085" d="M0 393.0h1120"/><path stroke="#bcb2fd" opacity=".085" d="M0 355.5h1120"/><path stroke="#bcb2fd" opacity=".085" d="M0 318.0h1120"/><path stroke="#bcb2fd" opacity=".085" d="M0 280.5h1120"/><path stroke="#bcb2fd" opacity=".085" d="M0 243.0h1120"/><path stroke="#bcb2fd" opacity=".085" d="M0 205.5h1120"/><path stroke="#bcb2fd" opacity=".085" d="M0 168.0h1120"/><path stroke="#bcb2fd" opacity=".085" d="M0 130.5h1120"/><path stroke="#bcb2fd" opacity=".085" d="M0 93.0h1120"/><path stroke="#bcb2fd" opacity=".085" d="M0 55.5h1120"/><path stroke="#bcb2fd" opacity=".085" d="M0 18.0h1120"/><circle cx="530" cy="148" r="1.1" fill="#c5cbff" opacity=".36"/><circle cx="380" cy="333" r="0.6" fill="#c5cbff" opacity=".36"/><circle cx="301" cy="115" r="1.1" fill="#c5cbff" opacity=".36"/><circle cx="383" cy="66" r="0.6" fill="#c5cbff" opacity=".36"/><circle cx="1088" cy="109" r="1.1" fill="#c5cbff" opacity=".36"/><circle cx="603" cy="15" r="0.8" fill="#c5cbff" opacity=".36"/><circle cx="258" cy="350" r="1.1" fill="#c5cbff" opacity=".36"/><circle cx="29" cy="141" r="0.6" fill="#c5cbff" opacity=".36"/><circle cx="173" cy="406" r="0.8" fill="#c5cbff" opacity=".36"/><circle cx="923" cy="381" r="0.8" fill="#c5cbff" opacity=".36"/><circle cx="285" cy="406" r="0.8" fill="#c5cbff" opacity=".36"/><circle cx="728" cy="119" r="0.8" fill="#c5cbff" opacity=".36"/><circle cx="879" cy="343" r="0.8" fill="#c5cbff" opacity=".36"/><circle cx="880" cy="326" r="0.8" fill="#c5cbff" opacity=".36"/><circle cx="240" cy="177" r="1.1" fill="#c5cbff" opacity=".36"/><circle cx="538" cy="353" r="0.8" fill="#c5cbff" opacity=".36"/><circle cx="276" cy="225" r="1.1" fill="#c5cbff" opacity=".36"/><circle cx="908" cy="274" r="0.6" fill="#c5cbff" opacity=".36"/><circle cx="600" cy="103" r="0.6" fill="#c5cbff" opacity=".36"/><circle cx="1070" cy="182" r="0.8" fill="#c5cbff" opacity=".36"/><circle cx="760" cy="235" r="0.8" fill="#c5cbff" opacity=".36"/><circle cx="573" cy="202" r="0.6" fill="#c5cbff" opacity=".36"/><circle cx="1005" cy="281" r="0.6" fill="#c5cbff" opacity=".36"/><circle cx="482" cy="99" r="1.1" fill="#c5cbff" opacity=".36"/><circle cx="750" cy="67" r="0.6" fill="#c5cbff" opacity=".36"/><circle cx="881" cy="333" r="1.1" fill="#c5cbff" opacity=".36"/><circle cx="949" cy="199" r="0.6" fill="#c5cbff" opacity=".36"/><circle cx="868" cy="22" r="0.6" fill="#c5cbff" opacity=".36"/><circle cx="290" cy="254" r="1.1" fill="#c5cbff" opacity=".36"/><circle cx="911" cy="327" r="0.8" fill="#c5cbff" opacity=".36"/><circle cx="327" cy="375" r="0.8" fill="#c5cbff" opacity=".36"/><circle cx="514" cy="389" r="0.8" fill="#c5cbff" opacity=".36"/><circle cx="415" cy="361" r="1.1" fill="#c5cbff" opacity=".36"/><circle cx="767" cy="266" r="1.1" fill="#c5cbff" opacity=".36"/><circle cx="280" cy="360" r="1.1" fill="#c5cbff" opacity=".36"/><circle cx="486" cy="370" r="0.8" fill="#c5cbff" opacity=".36"/><circle cx="433" cy="316" r="0.6" fill="#c5cbff" opacity=".36"/><circle cx="79" cy="183" r="1.1" fill="#c5cbff" opacity=".36"/><circle cx="699" cy="93" r="0.8" fill="#c5cbff" opacity=".36"/><circle cx="395" cy="84" r="1.1" fill="#c5cbff" opacity=".36"/><circle cx="229" cy="115" r="0.6" fill="#c5cbff" opacity=".36"/><circle cx="141" cy="219" r="1.1" fill="#c5cbff" opacity=".36"/><circle cx="1112" cy="355" r="0.6" fill="#c5cbff" opacity=".36"/><circle cx="900" cy="175" r="1.1" fill="#c5cbff" opacity=".36"/><circle cx="189" cy="269" r="0.6" fill="#c5cbff" opacity=".36"/><circle cx="259" cy="159" r="0.6" fill="#c5cbff" opacity=".36"/><circle cx="835" cy="154" r="0.8" fill="#c5cbff" opacity=".36"/><circle cx="158" cy="240" r="1.1" fill="#c5cbff" opacity=".36"/><circle cx="750" cy="18" r="0.6" fill="#c5cbff" opacity=".36"/><circle cx="654" cy="171" r="0.6" fill="#c5cbff" opacity=".36"/><circle cx="1016" cy="286" r="1.1" fill="#c5cbff" opacity=".36"/><circle cx="1058" cy="242" r="0.6" fill="#c5cbff" opacity=".36"/><circle cx="424" cy="151" r="0.6" fill="#c5cbff" opacity=".36"/><circle cx="770" cy="256" r="1.1" fill="#c5cbff" opacity=".36"/><circle cx="321" cy="378" r="0.6" fill="#c5cbff" opacity=".36"/><circle cx="529" cy="217" r="1.1" fill="#c5cbff" opacity=".36"/><circle cx="440" cy="132" r="0.8" fill="#c5cbff" opacity=".36"/><circle cx="482" cy="182" r="0.6" fill="#c5cbff" opacity=".36"/><circle cx="588" cy="219" r="0.6" fill="#c5cbff" opacity=".36"/><circle cx="718" cy="217" r="0.6" fill="#c5cbff" opacity=".36"/><circle cx="649" cy="203" r="0.8" fill="#c5cbff" opacity=".36"/><circle cx="177" cy="35" r="0.6" fill="#c5cbff" opacity=".36"/><circle cx="8" cy="334" r="0.8" fill="#c5cbff" opacity=".36"/><circle cx="389" cy="230" r="0.8" fill="#c5cbff" opacity=".36"/><circle cx="798" cy="170" r="0.6" fill="#c5cbff" opacity=".36"/><circle cx="592" cy="270" r="0.8" fill="#c5cbff" opacity=".36"/><circle cx="280" cy="75" r="0.6" fill="#c5cbff" opacity=".36"/><circle cx="229" cy="188" r="0.6" fill="#c5cbff" opacity=".36"/><circle cx="447" cy="157" r="0.8" fill="#c5cbff" opacity=".36"/><circle cx="795" cy="148" r="0.6" fill="#c5cbff" opacity=".36"/><circle cx="711" cy="65" r="0.6" fill="#c5cbff" opacity=".36"/><circle cx="739" cy="251" r="0.8" fill="#c5cbff" opacity=".36"/><circle cx="889" cy="22" r="0.8" fill="#c5cbff" opacity=".36"/><circle cx="1095" cy="151" r="0.6" fill="#c5cbff" opacity=".36"/><circle cx="100" cy="165" r="0.6" fill="#c5cbff" opacity=".36"/><circle cx="1116" cy="378" r="0.6" fill="#c5cbff" opacity=".36"/><circle cx="10" cy="127" r="1.1" fill="#c5cbff" opacity=".36"/><circle cx="306" cy="45" r="0.8" fill="#c5cbff" opacity=".36"/><circle cx="761" cy="36" r="0.8" fill="#c5cbff" opacity=".36"/><circle cx="540" cy="410" r="0.6" fill="#c5cbff" opacity=".36"/><circle cx="96" cy="367" r="0.6" fill="#c5cbff" opacity=".36"/><circle cx="488" cy="266" r="0.8" fill="#c5cbff" opacity=".36"/><circle cx="399" cy="293" r="0.8" fill="#c5cbff" opacity=".36"/><circle cx="111" cy="280" r="0.6" fill="#c5cbff" opacity=".36"/><circle cx="236" cy="314" r="0.6" fill="#c5cbff" opacity=".36"/><circle cx="1093" cy="389" r="0.8" fill="#c5cbff" opacity=".36"/><circle cx="1092" cy="203" r="0.8" fill="#c5cbff" opacity=".36"/><circle cx="305" cy="279" r="0.8" fill="#c5cbff" opacity=".36"/><circle cx="534" cy="44" r="0.8" fill="#c5cbff" opacity=".36"/><circle cx="106" cy="15" r="0.6" fill="#c5cbff" opacity=".36"/><circle cx="31" cy="54" r="1.1" fill="#c5cbff" opacity=".36"/><circle cx="555" cy="46" r="0.8" fill="#c5cbff" opacity=".36"/><circle cx="869" cy="82" r="1.1" fill="#c5cbff" opacity=".36"/><circle cx="594" cy="390" r="0.6" fill="#c5cbff" opacity=".36"/><circle cx="224" cy="48" r="0.8" fill="#c5cbff" opacity=".36"/><circle cx="830" cy="198" r="0.8" fill="#c5cbff" opacity=".36"/><circle cx="798" cy="137" r="0.6" fill="#c5cbff" opacity=".36"/><circle cx="306" cy="230" r="0.8" fill="#c5cbff" opacity=".36"/><circle cx="7" cy="269" r="0.6" fill="#c5cbff" opacity=".36"/><circle cx="1089" cy="132" r="0.8" fill="#c5cbff" opacity=".36"/><circle cx="679" cy="115" r="0.6" fill="#c5cbff" opacity=".36"/><circle cx="767" cy="213" r="0.6" fill="#c5cbff" opacity=".36"/><circle cx="991" cy="209" r="0.8" fill="#c5cbff" opacity=".36"/><circle cx="317" cy="236" r="1.1" fill="#c5cbff" opacity=".36"/><circle cx="1099" cy="237" r="0.6" fill="#c5cbff" opacity=".36"/><circle cx="769" cy="365" r="0.8" fill="#c5cbff" opacity=".36"/><circle cx="390" cy="14" r="1.1" fill="#c5cbff" opacity=".36"/><circle cx="70" cy="246" r="1.1" fill="#c5cbff" opacity=".36"/><circle cx="366" cy="64" r="0.6" fill="#c5cbff" opacity=".36"/><circle cx="11" cy="301" r="0.6" fill="#c5cbff" opacity=".36"/><circle cx="629" cy="41" r="0.8" fill="#c5cbff" opacity=".36"/><circle cx="1067" cy="371" r="0.6" fill="#c5cbff" opacity=".36"/><circle cx="438" cy="361" r="1.1" fill="#c5cbff" opacity=".36"/><circle cx="877" cy="13" r="1.1" fill="#c5cbff" opacity=".36"/><circle cx="45" cy="397" r="1.1" fill="#c5cbff" opacity=".36"/><circle cx="293" cy="152" r="1.1" fill="#c5cbff" opacity=".36"/><circle cx="314" cy="332" r="0.6" fill="#c5cbff" opacity=".36"/><circle cx="1025" cy="219" r="0.8" fill="#c5cbff" opacity=".36"/><circle cx="462" cy="249" r="0.6" fill="#c5cbff" opacity=".36"/><circle cx="192" cy="124" r="0.8" fill="#c5cbff" opacity=".36"/><circle cx="1086" cy="258" r="0.6" fill="#c5cbff" opacity=".36"/><circle cx="920" cy="389" r="0.8" fill="#c5cbff" opacity=".36"/><circle cx="451" cy="311" r="0.6" fill="#c5cbff" opacity=".36"/><circle cx="1074" cy="358" r="0.8" fill="#c5cbff" opacity=".36"/><circle cx="482" cy="261" r="1.1" fill="#c5cbff" opacity=".36"/><circle cx="26" cy="51" r="0.8" fill="#c5cbff" opacity=".36"/><circle cx="303" cy="238" r="0.8" fill="#c5cbff" opacity=".36"/><circle cx="273" cy="348" r="0.8" fill="#c5cbff" opacity=".36"/><circle cx="464" cy="341" r="0.8" fill="#c5cbff" opacity=".36"/><circle cx="190" cy="131" r="1.1" fill="#c5cbff" opacity=".36"/><use href="#kn-earth" fill="url(#kn-color)" opacity=".13" stroke="url(#kn-color)" stroke-width="1.4"/><use href="#kn-earth" fill="url(#kn-color)" mask="url(#kn-dots)" opacity=".79"/>
<g id="kn-routes"></g><g id="kn-points"></g><g id="kn-zoom"></g></svg>
  </div>
  <button type="button" id="kn-toggle" aria-pressed="false">⤢</button><div id="kn-legend"></div>
  <div id="nodes-list"></div>
  <div id="kn-empty"></div>
</section>

    <!-- Clean IP -->
    <section class="page" id="page-addresses">
      <div class="page-header">
        <div><div class="page-title" data-en="Clean IP" data-fa="آی‌پی تمیز">Clean IP</div><div class="page-sub" data-en="Subscription alternative addresses" data-fa="آدرس‌های جایگزین اشتراک">Subscription alternative addresses</div></div>
        <div style="display:flex;gap:6px;flex-wrap:wrap">
          <button class="btn btn-ghost" onclick="importAddrs('railway')" data-en="🚄 Railway IP" data-fa="🚄 آی‌پی ریلوی">🚄 Railway IP</button>
          <button class="btn btn-danger" onclick="delAllAddrs()" data-en="Delete All" data-fa="پاک کردن همه">Delete All</button>
          <button class="btn btn-gold" onclick="showAddAddrMo()" data-en="+ Add" data-fa="+ افزودن">+ Add</button>
        </div>
      </div>
      <div class="card">
        <div style="font-size:12px;color:var(--text3);margin-bottom:12px" data-en="Add your own clean IPs or import from Railway/Cloudflare" data-fa="آی‌پی‌های تمیز خودت رو اضافه کن یا از Railway/Cloudflare ایمپورت کن">Add your own clean IPs or import from Railway/Cloudflare</div>
        <div id="addr-list"></div>
      </div>
    </section>

    <!-- Security & Settings -->
    <section class="page" id="page-security">
<div class="ks-head"><div><h2><span data-fa="مرکز امنیت" data-en="Security center">مرکز امنیت</span></h2><div class="ks-caption"><span data-fa="حساب مدیر، اعلان‌ها و گزارش رویدادها" data-en="Admin account, notifications and logs">حساب مدیر، اعلان‌ها و گزارش رویدادها</span></div></div><div class="ks-flex ks-brand" dir="ltr"><img id="ks-logo" alt="">カラス</div></div>
<div class="ks-layout">
<div class="ks-card ks-side"><div class="ks-hero"><svg width="300" height="190" viewBox="0 0 300 190"><defs><linearGradient id="ks-s" x2="1" y2=".8"><stop stop-color="#70ffcd"/><stop offset=".46" stop-color="#bcfff1"/><stop offset="1" stop-color="#a171ff"/></linearGradient><linearGradient id="ks-bg" x2=".9" y2="1"><stop stop-color="#296354"/><stop offset=".5" stop-color="#151c29"/><stop offset="1" stop-color="#4b2c6d"/></linearGradient><pattern id="ks-grid" width="11" height="11" patternUnits="userSpaceOnUse"><circle r=".75" cx="4" cy="4" fill="#af9bff" opacity=".3"/></pattern><radialGradient id="ks-light"><stop stop-color="#8b75ff" stop-opacity=".46"/><stop offset="1" stop-color="#393352" stop-opacity="0"/></radialGradient></defs><rect width="300" height="190" fill="url(#ks-grid)"/><ellipse cx="150" cy="93" rx="144" ry="91" fill="url(#ks-light)"/><g fill="none" stroke="url(#ks-s)"><circle cx="150" cy="94" r="82" opacity=".33" stroke-dasharray="2 5"/><circle cx="150" cy="94" r="72" opacity=".28"/><path opacity=".6" d="M2 92h32l15-15h35M20 133h36l13-13h24M215 98h30l18-18h36M219 123h22l15 14h22M48 44h28l15 15h20M193 58h32l19-19h24"/><ellipse cx="150" cy="95" rx="122" ry="46" transform="rotate(-17 150 95)" opacity=".35"/></g><g fill="#78fdd0"><circle cx="34" cy="92" r="3"/><circle cx="69" cy="120" r="2"/><circle cx="76" cy="44" r="2"/></g><g fill="#bc9aff"><circle cx="263" cy="80" r="3"/><circle cx="256" cy="137" r="2"/><circle cx="225" cy="58" r="2"/></g><path d="M150 22Q176 42 210 46L207 97Q204 133 150 164Q96 133 93 97L90 46Q124 42 150 22Z" fill="url(#ks-bg)" stroke="url(#ks-s)" stroke-width="3"/><path d="M150 32Q175 50 202 53L199 96Q196 128 150 154Q104 128 101 96L98 53Q125 50 150 32Z" fill="#0e1423" stroke="url(#ks-s)" stroke-width="1.2"/><path d="M150 33L150 152Q105 126 102 95L99 54Q125 50 150 33" fill="#75ffde" opacity=".06"/><path d="M150 34L201 53 100 88 99 55Z" opacity=".1" fill="#befff6"/><path d="M119 92l31 59 22-15 22-27-44 24z" fill="#ac80ff" opacity=".17"/><g fill="#a5ffea"><circle cx="82" cy="51" r="2"/><circle cx="243" cy="119" r="2"/><circle cx="216" cy="139" r="1.5"/></g></svg><img alt="" src="data:image/svg+xml;base64,PHN2ZyB4bWxucz0iaHR0cDovL3d3dy53My5vcmcvMjAwMC9zdmciIHZpZXdCb3g9IjAgLTEyIDE0NCAxNDQiIHdpZHRoPSIxNDQiIGhlaWdodD0iMTQ0Ij48ZGVmcz48bGluZWFyR3JhZGllbnQgaWQ9ImtyLWVkZ2UiIGdyYWRpZW50VW5pdHM9InVzZXJTcGFjZU9uVXNlIiB4MT0iMzgiIHkxPSIxNyIgeDI9Ijc5IiB5Mj0iMTAyIj48c3RvcCBzdG9wLWNvbG9yPSIjNjRlZmJjIi8+PHN0b3Agb2Zmc2V0PSIuNDMiIHN0b3AtY29sb3I9IiNjYWY4ZWYiLz48c3RvcCBvZmZzZXQ9Ii43NSIgc3RvcC1jb2xvcj0iI2JjOWJmZiIvPjxzdG9wIG9mZnNldD0iMSIgc3RvcC1jb2xvcj0iIzk5NTJlZCIvPjwvbGluZWFyR3JhZGllbnQ+PGxpbmVhckdyYWRpZW50IGlkPSJrci1pbmsiIGdyYWRpZW50VW5pdHM9InVzZXJTcGFjZU9uVXNlIiB4MT0iNDIiIHkxPSIxMCIgeDI9IjY3IiB5Mj0iMTA0Ij48c3RvcCBzdG9wLWNvbG9yPSIjMTk0ODNmIi8+PHN0b3Agb2Zmc2V0PSIuMzMiIHN0b3AtY29sb3I9IiMxMDFiMjIiLz48c3RvcCBvZmZzZXQ9Ii41OSIgc3RvcC1jb2xvcj0iIzBiMGIxMyIvPjxzdG9wIG9mZnNldD0iMSIgc3RvcC1jb2xvcj0iIzI4MTY0MSIvPjwvbGluZWFyR3JhZGllbnQ+PGxpbmVhckdyYWRpZW50IGlkPSJrci1xdWlsbCIgeDE9IjAiIHkxPSIxIiB4Mj0iLjgiIHkyPSIuMiI+PHN0b3Agc3RvcC1jb2xvcj0iI2FmNzRmZiIvPjxzdG9wIG9mZnNldD0iMSIgc3RvcC1jb2xvcj0iIzkyNzFlZCIgc3RvcC1vcGFjaXR5PSIwIi8+PC9saW5lYXJHcmFkaWVudD48L2RlZnM+PHBhdGggZmlsbD0idXJsKCNrci1pbmspIiBzdHJva2U9InVybCgja3ItZWRnZSkiIHN0cm9rZS13aWR0aD0iNSIgc3Ryb2tlLWxpbmVqb2luPSJyb3VuZCIgZD0iTTcgODBDMjAgNjMgMjAgMzkgMzMgMjRDNDkgNSA3NiA0IDk0IDMwQzExNyAzNSAxMzIgNDQgMTM4IDYxUTEyNiA1NSAxMDUgNTdMODggNjBRNzkgNjkgODEgODVMNzQgODBRNzEgOTggNTQgMTEyTDU3IDk0TDM0IDEwNUw0NCA4NEwxNyA5NUwyOSA3MVoiLz48cGF0aCBmaWxsPSIjNmJlZWMzIiBkPSJNMjIgNThRMzYgNSA3MiAxN0M0OCAxNSAzNyAzOCAyMiA1OFoiLz48cGF0aCBmaWxsPSIjNWZiZGFkIiBvcGFjaXR5PSIuNTgiIGQ9Ik0zMCA1OVE0NSAyMyA2NyAyMlE0OCAyOCAzMCA1OVoiLz48cGF0aCBmaWxsPSJ1cmwoI2tyLXF1aWxsKSIgZD0iTTE5IDkwTDY0IDQyUTUyIDcyIDE5IDkwTTM3IDEwMEw3NCA1M1E2NSA4MyAzNyAxMDBNNTYgMTA4TDc2IDY3UTcyIDk1IDU2IDEwOCIvPjxwYXRoIGZpbGw9IiMwYTBjMTIiIGQ9Ik00OSA0MlE3MyAyNiA5NCAzMEw4NiA1Mkw1NCA1NEw2NCA0M1oiLz48cGF0aCBmaWxsPSJ1cmwoI2tyLWVkZ2UpIiBkPSJNOTIgMzJRMTE5IDM3IDEzNCA1NlExMTEgNDQgODQgNDdaIi8+PHBhdGggZmlsbD0iIzM1NTQ1OSIgZD0iTTg4IDQ0TDk4IDM2TDEwNCAzOEw5NiAzOVoiLz48cGF0aCBmaWxsPSIjYWNhNGNjIiBkPSJNODQgNTFRMTA4IDQ4IDEyOSA1NFExMDkgNTIgODggNThaIi8+PHBhdGggZmlsbD0iIzY4ZmFjMSIgZD0iTTYxIDM2UTcyIDM2IDgyIDQxUTY5IDUxIDYxIDM2WiIvPjxjaXJjbGUgY3g9IjcyIiBjeT0iNDAiIHI9IjMiIGZpbGw9IiMwOTEzMTUiLz48Y2lyY2xlIGN4PSI3My40IiBjeT0iMzkuNCIgcj0iMS4xNSIgZmlsbD0id2hpdGUiLz48L3N2Zz4="></div><h3><span data-fa="حساب مدیر" data-en="Admin account">حساب مدیر</span></h3>
<div class="ks-row ks-line"><span class="ks-flex"><svg width="20" height="20" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linecap="round" stroke-linejoin="round"><path d="M12 2a10 10 0 1 0 .01 0M12 6v6l4 2"/></svg><span data-fa="خروج پس از بی‌کاری" data-en="Idle timeout">خروج پس از بی‌کاری</span></span><span data-fa="۱۵ دقیقه" data-en="15 min">۱۵ دقیقه</span></div>
<div class="ks-row ks-line"><span class="ks-flex"><svg width="20" height="20" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linecap="round" stroke-linejoin="round"><path d="M2 11 22 3l-4 18-7-6-4 3v-5l10-6-8 7"/></svg><span data-fa="ربات تلگرام" data-en="Telegram">ربات تلگرام</span></span><span class="ks-pill" id="ks-bot">—</span></div>
<div class="ks-row ks-line"><span class="ks-flex"><svg width="20" height="20" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linecap="round" stroke-linejoin="round"><path d="M2 12Q12-2 22 12 12 26 2 12M9 12a3 3 0 1 0 6 0 3 3 0 1 0-6 0"/></svg><span data-fa="حالت خصوصی" data-en="Privacy mode">حالت خصوصی</span></span><input class="ks-toggle" type="checkbox" id="ks-privacy" aria-label="حالت خصوصی / Privacy mode"></div>
<div class="ks-hint"><span data-fa="مقادیر فیلدها و متن لاگ‌ها پنهان می‌شوند." data-en="Hides field values and log messages.">مقادیر فیلدها و متن لاگ‌ها پنهان می‌شوند.</span></div>
<button id="ks-jump" class="ks-btn ks-green"><span data-fa="مشاهده لاگ‌های زنده" data-en="View live logs">مشاهده لاگ‌های زنده</span></button></div>
<div class="ks-stack">
<form class="ks-card" id="ks-password"><div class="ks-row"><h3 class="ks-flex"><span class="ks-icon"><svg width="20" height="20" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linecap="round" stroke-linejoin="round"><path d="M6 10V7a6 6 0 0 1 12 0v3M4 10h16v11H4zM12 14v3"/></svg></span><span data-fa="تغییر رمز عبور" data-en="Change password">تغییر رمز عبور</span></h3><span class="ks-pill"><span data-fa="حساب مدیر" data-en="Admin">حساب مدیر</span></span></div>
<div class="ks-grid"><div class="ks-control"><label for="cpw"><span data-fa="رمز فعلی" data-en="Current password">رمز فعلی</span></label><div class="ks-field"><input type="password" autocomplete="current-password" spellcheck="false" id="cpw"><button class="ks-eye" type="button" data-eye="cpw" aria-controls="cpw"><svg width="20" height="20" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linecap="round" stroke-linejoin="round"><path d="M2 12Q12-2 22 12 12 26 2 12M9 12a3 3 0 1 0 6 0 3 3 0 1 0-6 0"/></svg></button></div></div><div class="ks-control"><label for="npw"><span data-fa="رمز جدید" data-en="New password">رمز جدید</span></label><div class="ks-field"><input type="password" autocomplete="new-password" spellcheck="false" id="npw"><button class="ks-eye" type="button" data-eye="npw" aria-controls="npw"><svg width="20" height="20" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linecap="round" stroke-linejoin="round"><path d="M2 12Q12-2 22 12 12 26 2 12M9 12a3 3 0 1 0 6 0 3 3 0 1 0-6 0"/></svg></button></div></div><div class="ks-control"><label for="ks-repeat"><span data-fa="تکرار رمز جدید" data-en="Confirm new password">تکرار رمز جدید</span></label><div class="ks-field"><input type="password" autocomplete="new-password" spellcheck="false" id="ks-repeat"><button class="ks-eye" type="button" data-eye="ks-repeat" aria-controls="ks-repeat"><svg width="20" height="20" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linecap="round" stroke-linejoin="round"><path d="M2 12Q12-2 22 12 12 26 2 12M9 12a3 3 0 1 0 6 0 3 3 0 1 0-6 0"/></svg></button></div></div></div>
<div class="ks-row ks-end"><div class="ks-flex"><span class="ks-hint" id="ks-quality"></span><div id="ks-strength"><i></i><i></i><i></i><i></i></div></div><small id="ks-match" style="color:#ff859b" role="status"></small><button type="submit" class="ks-btn ks-save"><span data-fa="ذخیره رمز" data-en="Update password">ذخیره رمز</span></button></div></form>
<div class="ks-card"><div class="ks-row"><h3 class="ks-flex"><span class="ks-icon ks-blue"><svg width="20" height="20" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linecap="round" stroke-linejoin="round"><path d="M2 11 22 3l-4 18-7-6-4 3v-5l10-6-8 7"/></svg></span><span data-fa="ربات تلگرام" data-en="Telegram bot">ربات تلگرام</span></h3><span class="ks-caption"><span data-fa="تنظیمات اعلان‌ها" data-en="Notification settings">تنظیمات اعلان‌ها</span></span></div>
<div class="ks-grid"><div class="ks-control"><label for="tg-token"><span data-fa="توکن ربات" data-en="Bot token">توکن ربات</span></label><div class="ks-field"><input type="password" autocomplete="off" spellcheck="false" id="tg-token"><button class="ks-eye" type="button" data-eye="tg-token" aria-controls="tg-token"><svg width="20" height="20" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linecap="round" stroke-linejoin="round"><path d="M2 12Q12-2 22 12 12 26 2 12M9 12a3 3 0 1 0 6 0 3 3 0 1 0-6 0"/></svg></button></div></div><div class="ks-control"><label for="tg-admin-id"><span data-fa="شناسه مدیر" data-en="Admin chat ID">شناسه مدیر</span></label><div class="ks-field"><input type="password" autocomplete="off" spellcheck="false" id="tg-admin-id"><button class="ks-eye" type="button" data-eye="tg-admin-id" aria-controls="tg-admin-id"><svg width="20" height="20" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linecap="round" stroke-linejoin="round"><path d="M2 12Q12-2 22 12 12 26 2 12M9 12a3 3 0 1 0 6 0 3 3 0 1 0-6 0"/></svg></button></div></div>
<div class="ks-control"><label for="ks-notify"><span data-fa="اعلان اتصال و قطع کلاینت‌ها" data-en="Client connection alerts">اعلان اتصال و قطع کلاینت‌ها</span></label><div class="ks-field" style="height:41px;justify-content:space-between;padding:0 12px"><input class="ks-toggle" id="ks-notify" type="checkbox" style="padding:0;width:37px;height:21px;flex:none;border-radius:20px"><svg width="20" height="20" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linecap="round" stroke-linejoin="round"><path d="M4 17h16l-2-4V9a6 6 0 0 0-12 0v4zM10 20q2 3 4 0"/></svg></div></div></div>
<div class="ks-row ks-end"><span class="ks-caption" id="ks-load"></span><button class="ks-btn ks-save" id="ks-save" disabled onclick="saveSettings()"><span data-fa="ذخیره و راه‌اندازی مجدد" data-en="Save and restart bot">ذخیره و راه‌اندازی مجدد</span></button></div>
</div></div></div>
<div id="ks-logs" class="ks-card ks-log"><div class="ks-row ks-log-head"><div class="ks-flex"><h3 class="ks-flex"><span class="ks-icon"><svg width="20" height="20" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linecap="round" stroke-linejoin="round"><path d="M4 5l7 7-7 7m9 0h7"/></svg></span><span data-fa="لاگ‌های زنده" data-en="Live logs">لاگ‌های زنده</span></h3><span class="ks-pill" id="ks-stream"></span></div>
<div class="ks-tools"><input id="ks-q" type="search" aria-label="جست‌وجو / Search" data-ph-fa="جست‌وجو در لاگ‌ها" data-ph-en="Search logs"><select id="ks-level" aria-label="نوع رویداد / Level">
<option value="" data-fa="همه رویدادها" data-en="All events">همه رویدادها</option><option value="INFO" data-fa="اطلاعات" data-en="Info">اطلاعات</option><option value="WARNING" data-fa="هشدار" data-en="Warnings">هشدار</option><option value="ERROR" data-fa="خطا" data-en="Errors">خطا</option><option value="DEBUG" data-fa="اشکال‌زدایی" data-en="Debug">اشکال‌زدایی</option></select><button id="ks-pause" class="ks-btn"></button><button id="ks-size" class="ks-btn"></button></div></div><div id="log-container"></div></div>
</section>
<section class="page" id="page-settings">
<div class="page-header"><div class="page-title"><span data-fa="تنظیمات پنل" data-en="Panel settings">تنظیمات پنل</span></div><img id="kp-logo" width="54" height="45" alt=""></div>
<div class="kp-wrap">
<aside class="card"><div class="kp-art"><svg viewBox="0 0 360 176" width="100%" height="176" aria-hidden="true"><defs><linearGradient id="kpedge" x1="0" x2="1" y2=".7"><stop stop-color="#6effcb"/><stop offset="1" stop-color="#b189ff"/></linearGradient><radialGradient id="kpsph" cx=".28" cy=".2" r=".9"><stop stop-color="#194a46"/><stop offset=".72" stop-color="#16172d"/><stop offset="1" stop-color="#412c68"/></radialGradient></defs><g transform="translate(180 88)" stroke="url(#kpedge)" fill="none"><circle r="70" fill="url(#kpsph)"/><g transform="rotate(-22)" opacity=".48" stroke-width=".75"><ellipse rx="16" ry="70"/><ellipse rx="33" ry="70"/><ellipse rx="48" ry="70"/><ellipse rx="60" ry="70"/><ellipse rx="67" ry="70"/><ellipse cy="-60" rx="36.1" ry="4"/><ellipse cy="-48" rx="51.0" ry="4"/><ellipse cy="-36" rx="60.0" ry="4"/><ellipse cy="-24" rx="65.8" ry="4"/><ellipse cy="-12" rx="69.0" ry="4"/><ellipse cy="0" rx="70.0" ry="4"/><ellipse cy="12" rx="69.0" ry="4"/><ellipse cy="24" rx="65.8" ry="4"/><ellipse cy="36" rx="60.0" ry="4"/><ellipse cy="48" rx="51.0" ry="4"/><ellipse cy="60" rx="36.1" ry="4"/></g><g transform="rotate(-14)"><ellipse rx="152" ry="32" stroke-opacity=".33"/><path d="M-152 0a152 32 0 0 0 304 0" stroke-width="1.4"/><ellipse rx="123" ry="41" stroke-dasharray="2 5" opacity=".67"/></g><g stroke="none" fill="#6affcc"><circle cx="-113" cy="50" r="9" opacity=".16"/><circle cx="-113" cy="50" r="3.5"/></g><g stroke="none" fill="#c7a0ff"><circle cx="134" cy="-18" r="9" opacity=".16"/><circle cx="134" cy="-18" r="3.5"/></g><g stroke="none" fill="#c8a5ff"><circle cx="56" cy="-42" r="9" opacity=".16"/><circle cx="56" cy="-42" r="3.5"/></g><g stroke="none" fill="#65e9c0"><circle cx="-55" cy="-28" r="9" opacity=".16"/><circle cx="-55" cy="-28" r="3.5"/></g></g></svg></div>
<h3><svg width="19" height="19" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.65" stroke-linejoin="round" stroke-linecap="round" aria-hidden="true"><path d="M3 5h18v6H3zM3 14h18v6H3zM6 8h1M6 17h1"/></svg><span data-fa="نقش پنل" data-en="Panel role">نقش پنل</span></h3>
<div class="kp-role"><label><input type="radio" name="panel_role" value="master" id="prole-master"><strong>Master</strong><span data-fa="پنل مرکزی" data-en="Central panel">پنل مرکزی</span></label><label><input type="radio" name="panel_role" value="slave" id="prole-slave"><strong>Node</strong><span data-fa="نود متصل به پنل مرکزی" data-en="Managed node">نود متصل به پنل مرکزی</span></label></div>
<div class="kp-line"><span data-fa="نقش ذخیره‌شده" data-en="Saved role">نقش ذخیره‌شده</span><b id="prole-status">—</b></div></aside>
<div class="card"><h3><svg width="19" height="19" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.65" stroke-linejoin="round" stroke-linecap="round" aria-hidden="true"><path d="M3 7l9-5 9 5-9 5zM3 12l9 5 9-5M3 17l9 5 9-5"/></svg><span data-fa="مشخصات پنل" data-en="Panel details">مشخصات پنل</span></h3>
<div class="kp-pair"><div><label class="fl" for="prole-name"><span data-fa="نام پنل" data-en="Panel name">نام پنل</span></label><input class="fi" id="prole-name" maxlength="50" type="text" placeholder="Netherlands-1" dir="ltr" autocomplete="off" spellcheck="false"></div><div><label class="fl" for="prole-country"><span data-fa="کشور / پرچم" data-en="Country / flag">کشور / پرچم</span></label><div class="kp-country"><i id="kp-flag"></i><select class="fs" id="prole-country"><option value="">…</option></select></div></div></div>
<div id="prole-token-section" style="display:none"><div class="kp-connection">
<h3><svg width="19" height="19" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.65" stroke-linejoin="round" stroke-linecap="round" aria-hidden="true"><path d="M8 16l8-8M10 5l2-2a6 6 0 0 1 9 8l-3 3M6 10l-3 3a6 6 0 0 0 9 8l2-2"/></svg><span data-fa="اتصال به پنل مرکزی" data-en="Master connection">اتصال به پنل مرکزی</span></h3>
<div class="kp-pair"><div><label class="fl" for="prole-slot"><span data-fa="جایگاه نود در پنل مرکزی" data-en="Node slot">جایگاه نود در پنل مرکزی</span></label><select class="fs" id="prole-slot">__SLOT_OPTIONS__</select></div><div><label class="fl" for="prole-master-url"><span data-fa="آدرس پنل مرکزی" data-en="Master URL">آدرس پنل مرکزی</span></label><input class="fi" id="prole-master-url" type="text" placeholder="https://panel.example.com" dir="ltr" autocomplete="off" spellcheck="false"></div></div>
<div><label class="fl" for="prole-master-token"><span data-fa="توکن پنل مرکزی" data-en="Master token">توکن پنل مرکزی</span></label><input class="fi" id="prole-master-token" type="password" placeholder="" dir="ltr" autocomplete="off" spellcheck="false"></div></div>
<h3><svg width="19" height="19" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.65" stroke-linejoin="round" stroke-linecap="round" aria-hidden="true"><path d="M10 15a7 7 0 1 1 4 4L9 24H3v-6zM16 9h.5"/></svg><span data-fa="توکن این نود" data-en="Node API token">توکن این نود</span></h3>
<div class="kp-token"><input class="fi" type="password" dir="ltr" id="prole-token" readonly autocomplete="off" aria-label="Node API token">
<button class="btn btn-ghost" id="prole-copy-btn" onclick="copyPanelToken()"><span data-fa="کپی" data-en="Copy">کپی</span></button>
<button class="btn btn-danger" id="prole-regen-btn" onclick="regeneratePanelToken()"><span data-fa="توکن جدید" data-en="Regenerate">توکن جدید</span></button></div>
<p><span data-fa="این توکن را فقط در پنل مرکزی وارد کنید." data-en="Use this token only on the central panel.">این توکن را فقط در پنل مرکزی وارد کنید.</span></p></div>
<div class="kp-end"><span id="kp-pending" hidden><span data-fa="تغییرات ذخیره نشده" data-en="Unsaved changes">تغییرات ذخیره نشده</span></span><button class="btn btn-gold" onclick="savePanelRole()" id="prole-save-btn" disabled><svg width="19" height="19" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.65" stroke-linejoin="round" stroke-linecap="round" aria-hidden="true"><path d="M5 12l4 4L20 5"/></svg><span data-fa="ذخیره تنظیمات پنل" data-en="Save panel settings">ذخیره تنظیمات پنل</span></button></div>
</div></div></section>

  </main>
</div>

<!-- Modals -->
<style>
.ki-top-actions{flex-wrap:wrap}
#shared-open{color:#ffac56;background:#f6821510;border:1px solid #ff982841;gap:6px}
#shared-open svg{width:23px}
@media(max-width:590px){.ki-top-actions{width:100%}#shared-open{order:3;flex-basis:100%}}
#shared-modal .shared-inner{background:var(--card,#101017);border:1px solid #f48a344d;border-radius:18px;width:min(500px,94vw);padding:20px;max-height:88vh;overflow:auto;direction:rtl;color:var(--text);line-height:1.9;font-size:13px}
#shared-modal header,#shared-modal footer{display:flex;align-items:center;justify-content:space-between;gap:10px;flex-wrap:wrap}
#shared-modal header b{color:#ffab53;display:flex;align-items:center;gap:8px;font-size:16px}
#shared-links{width:100%;font:13px/1.65 monospace;min-height:170px;max-height:40vh;resize:vertical;margin:10px 0;white-space:pre;overflow:auto}
#shared-feedback{color:#ffbb78;min-height:28px}
</style>
<div class="mo" id="shared-modal">
<section class="shared-inner" role="dialog" aria-modal="true" aria-label="کانفیگ خارجی">
<header><b><svg viewBox="0 0 48 26" width="25" height="22" aria-label="Cloudflare" role="img"><path fill="#ff8516" d="M1 24a8 8 0 0 1 8-9 6 6 0 0 1 9-6A12 12 0 0 1 40 16l-6 8Z"/><path fill="#ffb139" d="M31 24l4-8a7 7 0 0 1 12 8Z"/><path fill="white" d="M10 19l18-1 4-4-2 5 9 1-10 1-3 3 1-4Z"/></svg> کانفیگ خارجی</b><button class="btn btn-ghost" id="shared-close">بستن</button></header>
<p style="margin:12px 0">این لینک‌ها با نشان Cloudflare در ساب همه اینباندهای فعلی و آینده نمایش داده می‌شن.</p>
<label for="shared-links">هر خط یک لینک VLESS یا Trojan</label>
<textarea class="fi" dir="ltr" id="shared-links" rows="7" autocomplete="off" spellcheck="false" placeholder="vless://…&#10;trojan://…"></textarea>
<div id="shared-feedback" role="status"></div>
<footer><small id="shared-count"></small><button class="btn btn-gold" id="shared-save">ذخیره برای همه</button></footer>
</section></div>
<div class="mo" id="mo-add" onclick="if(event.target===this)this.classList.remove('show')">
<div class="ka-shell" role="dialog" aria-modal="true" aria-labelledby="ka-title"><header><div><b id="ka-title"><span data-fa="ایجاد کلاینت" data-en="Create client">ایجاد کلاینت</span></b></div><button type="button" id="close" aria-label="بستن">×</button></header>
<main class="ip-field"><section><nav><button type="button" id="basic" aria-pressed="true"><span data-fa="مشخصات و پلن" data-en="Details & plan">مشخصات و پلن</span></button><button type="button" id="tech" aria-pressed="false"><span data-fa="تنظیمات پیشرفته" data-en="Advanced">تنظیمات پیشرفته</span></button></nav>
<div id="general"><div class="row"><label for="nl"><span data-fa="نام کلاینت" data-en="Client name">نام کلاینت</span></label><small><span data-fa="پرچم به نام اضافه می‌شود" data-en="Flag prefixes the name">پرچم به نام اضافه می‌شود</span></small></div><div class="ka-input"><button id="ka-prefix" type="button" hidden>×</button><input id="nl" data-ph-en="e.g. User 1" data-ph-fa="مثلاً کاربر ۱" dir="auto"></div><div id="flags">
<button type="button" data-flag="🇳🇱" title="Netherlands" data-title-fa="هلند" data-title-en="Netherlands" aria-pressed="false"><svg class="ka-flag" viewBox="0 0 30 20" aria-hidden="true"><rect width="30" height="20" y="0" fill="#ae1c28"/><rect width="30" height="6.67" y="6.67" fill="white"/><rect width="30" height="6.67" y="13.33" fill="#21468b"/></svg></button>
<button type="button" data-flag="🇺🇸" title="USA" data-title-fa="آمریکا" data-title-en="USA" aria-pressed="false"><svg class="ka-flag" viewBox="0 0 30 20" aria-hidden="true"><rect width="30" height="20" y="0" fill="white"/><rect width="30" height="1.54" y="0.0" fill="#b22234"/><rect width="30" height="1.54" y="3.077" fill="#b22234"/><rect width="30" height="1.54" y="6.154" fill="#b22234"/><rect width="30" height="1.54" y="9.231" fill="#b22234"/><rect width="30" height="1.54" y="12.308" fill="#b22234"/><rect width="30" height="1.54" y="15.385" fill="#b22234"/><rect width="30" height="1.54" y="18.462" fill="#b22234"/><rect width="13" height="10.77" fill="#3c3b6e"/><g fill="white"><circle cx="1.10" cy="1.05" r=".42"/><circle cx="3.26" cy="1.05" r=".42"/><circle cx="5.42" cy="1.05" r=".42"/><circle cx="7.58" cy="1.05" r=".42"/><circle cx="9.74" cy="1.05" r=".42"/><circle cx="11.90" cy="1.05" r=".42"/><circle cx="2.18" cy="2.13" r=".42"/><circle cx="4.34" cy="2.13" r=".42"/><circle cx="6.50" cy="2.13" r=".42"/><circle cx="8.66" cy="2.13" r=".42"/><circle cx="10.82" cy="2.13" r=".42"/><circle cx="1.10" cy="3.21" r=".42"/><circle cx="3.26" cy="3.21" r=".42"/><circle cx="5.42" cy="3.21" r=".42"/><circle cx="7.58" cy="3.21" r=".42"/><circle cx="9.74" cy="3.21" r=".42"/><circle cx="11.90" cy="3.21" r=".42"/><circle cx="2.18" cy="4.29" r=".42"/><circle cx="4.34" cy="4.29" r=".42"/><circle cx="6.50" cy="4.29" r=".42"/><circle cx="8.66" cy="4.29" r=".42"/><circle cx="10.82" cy="4.29" r=".42"/><circle cx="1.10" cy="5.37" r=".42"/><circle cx="3.26" cy="5.37" r=".42"/><circle cx="5.42" cy="5.37" r=".42"/><circle cx="7.58" cy="5.37" r=".42"/><circle cx="9.74" cy="5.37" r=".42"/><circle cx="11.90" cy="5.37" r=".42"/><circle cx="2.18" cy="6.45" r=".42"/><circle cx="4.34" cy="6.45" r=".42"/><circle cx="6.50" cy="6.45" r=".42"/><circle cx="8.66" cy="6.45" r=".42"/><circle cx="10.82" cy="6.45" r=".42"/><circle cx="1.10" cy="7.53" r=".42"/><circle cx="3.26" cy="7.53" r=".42"/><circle cx="5.42" cy="7.53" r=".42"/><circle cx="7.58" cy="7.53" r=".42"/><circle cx="9.74" cy="7.53" r=".42"/><circle cx="11.90" cy="7.53" r=".42"/><circle cx="2.18" cy="8.61" r=".42"/><circle cx="4.34" cy="8.61" r=".42"/><circle cx="6.50" cy="8.61" r=".42"/><circle cx="8.66" cy="8.61" r=".42"/><circle cx="10.82" cy="8.61" r=".42"/><circle cx="1.10" cy="9.69" r=".42"/><circle cx="3.26" cy="9.69" r=".42"/><circle cx="5.42" cy="9.69" r=".42"/><circle cx="7.58" cy="9.69" r=".42"/><circle cx="9.74" cy="9.69" r=".42"/><circle cx="11.90" cy="9.69" r=".42"/></g></svg></button>
<button type="button" data-flag="🇸🇬" title="Singapore" data-title-fa="سنگاپور" data-title-en="Singapore" aria-pressed="false"><svg class="ka-flag" viewBox="0 0 30 20" aria-hidden="true"><rect width="30" height="20" y="0" fill="white"/><rect width="30" height="10" y="0" fill="#ef3340"/><circle cx="5.6" cy="5" r="3.8" fill="white"/><circle cx="7.3" cy="5" r="3.8" fill="#ef3340"/><polygon fill="white" points="8.00,1.69 8.21,2.31 8.87,2.32 8.34,2.71 8.53,3.34 8.00,2.95 7.47,3.34 7.66,2.71 7.13,2.32 7.79,2.31"/><polygon fill="white" points="5.80,3.44 6.01,4.06 6.67,4.07 6.14,4.46 6.33,5.09 5.80,4.70 5.27,5.09 5.46,4.46 4.93,4.07 5.59,4.06"/><polygon fill="white" points="10.20,3.44 10.41,4.06 11.07,4.07 10.54,4.46 10.73,5.09 10.20,4.70 9.67,5.09 9.86,4.46 9.33,4.07 9.99,4.06"/><polygon fill="white" points="6.65,6.09 6.86,6.71 7.52,6.72 6.99,7.11 7.18,7.74 6.65,7.35 6.12,7.74 6.31,7.11 5.78,6.72 6.44,6.71"/><polygon fill="white" points="9.35,6.09 9.56,6.71 10.22,6.72 9.69,7.11 9.88,7.74 9.35,7.35 8.82,7.74 9.01,7.11 8.48,6.72 9.14,6.71"/></svg></button>
<button type="button" data-flag="🇩🇪" title="Germany" data-title-fa="آلمان" data-title-en="Germany" aria-pressed="false"><svg class="ka-flag" viewBox="0 0 30 20" aria-hidden="true"><rect width="30" height="20" y="0" fill="#000"/><rect width="30" height="6.67" y="6.67" fill="#d00"/><rect width="30" height="6.67" y="13.33" fill="#ffce00"/></svg></button>
<button type="button" data-flag="🇮🇳" title="India" data-title-fa="هند" data-title-en="India" aria-pressed="false"><svg class="ka-flag" viewBox="0 0 30 20" aria-hidden="true"><rect width="30" height="20" y="0" fill="white"/><rect width="30" height="6.67" y="0" fill="#ff9933"/><rect width="30" height="6.67" y="13.33" fill="#138808"/><g fill="none" stroke="#000080" stroke-width=".37"><circle cx="15" cy="10" r="2.75"/><path d="M15 7.25V12.75" transform="rotate(0 15 10)" stroke-width=".12"/><path d="M15 7.25V12.75" transform="rotate(15 15 10)" stroke-width=".12"/><path d="M15 7.25V12.75" transform="rotate(30 15 10)" stroke-width=".12"/><path d="M15 7.25V12.75" transform="rotate(45 15 10)" stroke-width=".12"/><path d="M15 7.25V12.75" transform="rotate(60 15 10)" stroke-width=".12"/><path d="M15 7.25V12.75" transform="rotate(75 15 10)" stroke-width=".12"/><path d="M15 7.25V12.75" transform="rotate(90 15 10)" stroke-width=".12"/><path d="M15 7.25V12.75" transform="rotate(105 15 10)" stroke-width=".12"/><path d="M15 7.25V12.75" transform="rotate(120 15 10)" stroke-width=".12"/><path d="M15 7.25V12.75" transform="rotate(135 15 10)" stroke-width=".12"/><path d="M15 7.25V12.75" transform="rotate(150 15 10)" stroke-width=".12"/><path d="M15 7.25V12.75" transform="rotate(165 15 10)" stroke-width=".12"/></g></svg></button>
<button type="button" data-flag="🇨🇦" title="Canada" data-title-fa="کانادا" data-title-en="Canada" aria-pressed="false"><svg class="ka-flag" viewBox="0 0 30 20" aria-hidden="true"><rect width="30" height="20" y="0" fill="white"/><path fill="#e11" d="M0 0h7v20H0zm23 0h7v20h-7zM15 2l1.5 3 1.6-.8-.9 5 2.2-2.3.4 1.4 2.2-.5-.9 2.6 1 .5-4 3.1.5 1.6-3.3-.6.1 3h-.8l.1-3-3.3.6.5-1.6-4-3.1 1-.5L8 7.8l2.2.5.4-1.4 2.2 2.3-.9-5 1.6.8Z"/></svg></button>
</div>
<div class="row"><b><span data-fa="انتخاب پلن" data-en="Plan">انتخاب پلن</span></b><small><span data-fa="مقادیر قابل ویرایش‌اند" data-en="Editable limits">مقادیر قابل ویرایش‌اند</span></small></div>
<div class="grid"><button class="ka-plan" type="button" data-plan="10,7,1"><span data-fa="هفتگی" data-en="Weekly">هفتگی</span><small><span data-fa="۱۰ گیگ · ۷ روز" data-en="10 GB · 7 days">۱۰ گیگ · ۷ روز</span></small></button><button class="ka-plan" type="button" data-plan="50,30,2"><span data-fa="ماهانه" data-en="Monthly">ماهانه</span><small><span data-fa="۵۰ گیگ · ۳۰ روز" data-en="50 GB · 30 days">۵۰ گیگ · ۳۰ روز</span></small></button><button class="ka-plan" type="button" data-plan="0,0,0"><span data-fa="نامحدود" data-en="Unlimited">نامحدود</span><small><span data-fa="بدون سقف" data-en="No limits">بدون سقف</span></small></button></div>
<div class="grid"><label><span data-fa="حجم ترافیک" data-en="Traffic">حجم ترافیک</span><span class="box"><input type="number" min="0" step="any" placeholder="∞" id="nv"><select id="nu" dir="ltr" aria-label="واحد"><option>GB</option><option>MB</option></select></span></label><label><span data-fa="مدت اعتبار" data-en="Validity">مدت اعتبار</span><span class="box"><input type="number" min="0" placeholder="∞" id="nd"><small><span data-fa="روز" data-en="Days">روز</span></small></span></label><label><span data-fa="آی‌پی هم‌زمان" data-en="IP limit">آی‌پی هم‌زمان</span><span class="box"><input type="number" min="0" step="1" max="2147483647" placeholder="∞" id="nc"><small>IP</small></span></label></div>
<small class="ka-hint"><span data-fa="صفر یا خالی یعنی نامحدود" data-en="Zero or blank means unlimited">صفر یا خالی یعنی نامحدود</span></small><div class="row"><span data-fa="پروتکل‌ها" data-en="Protocols">پروتکل‌ها</span><small><span data-fa="انتخاب هم‌زمان ممکن است" data-en="Select one or both">انتخاب هم‌زمان ممکن است</span></small></div><div class="checks"><input type="checkbox" checked id="n_vless_enabled"><label for="n_vless_enabled">VLESS</label><input type="checkbox" id="n_trojan_enabled"><label for="n_trojan_enabled">Trojan</label></div></div>
<div id="more" hidden>
      <div class="ka-variant" id="n_vless_box"><b>VLESS</b>
        <div class="fr">
          <div class="fg">
            <label class="fl" data-en="Transport" data-fa="ترابرد">Transport</label>
            <select class="fs" id="n_vless_transport" onchange="syncAlpnDefault('vless','n_vless_transport','n_vless_alpn')">
              <option value="ws">WebSocket</option>
              <option value="xhttp-packet-up">XHTTP (packet-up)</option>
              <option value="xhttp-stream-up">XHTTP (stream-up)</option>
            </select>
          </div>
          <div class="fg">
            <label class="fl" data-en="Fingerprint" data-fa="فینگرپرینت">Fingerprint</label>
            <select class="fs" id="n_vless_fp">
              <option value="chrome">chrome</option><option value="firefox">firefox</option><option value="safari">safari</option>
              <option value="ios">ios</option><option value="android">android</option><option value="edge">edge</option>
              <option value="360">360</option><option value="qq">qq</option><option value="random">random</option><option value="randomized">randomized</option>
            </select>
          </div>
        </div>
        <div class="fg">
          <label class="fl" data-en="ALPN" data-fa="ALPN">ALPN</label>
          <select class="fs" id="n_vless_alpn">
            <option value="h3">h3</option><option value="h2">h2</option><option value="http/1.1">http/1.1</option>
            <option value="h3,h2,http/1.1">h3,h2,http/1.1</option><option value="h3,h2">h3,h2</option><option value="h2,http/1.1">h2,http/1.1</option>
          </select>
        </div>
      </div>
      <div class="ka-variant" id="n_trojan_box" style="display:none"><b>Trojan</b>
        <div class="fr">
          <div class="fg">
            <label class="fl" data-en="Transport" data-fa="ترابرد">Transport</label>
            <select class="fs" id="n_trojan_transport" onchange="syncAlpnDefault('trojan','n_trojan_transport','n_trojan_alpn')">
              <option value="ws">WebSocket</option>
              <option value="xhttp-packet-up">XHTTP (packet-up)</option>
              <option value="xhttp-stream-up">XHTTP (stream-up)</option>
            </select>
          </div>
          <div class="fg">
            <label class="fl" data-en="Fingerprint" data-fa="فینگرپرینت">Fingerprint</label>
            <select class="fs" id="n_trojan_fp">
              <option value="chrome">chrome</option><option value="firefox">firefox</option><option value="safari">safari</option>
              <option value="ios">ios</option><option value="android">android</option><option value="edge">edge</option>
              <option value="360">360</option><option value="qq">qq</option><option value="random">random</option><option value="randomized">randomized</option>
            </select>
          </div>
        </div>
        <div class="fg">
          <label class="fl" data-en="ALPN" data-fa="ALPN">ALPN</label>
          <select class="fs" id="n_trojan_alpn">
            <option value="h3">h3</option><option value="h2">h2</option><option value="http/1.1">http/1.1</option>
            <option value="h3,h2,http/1.1">h3,h2,http/1.1</option><option value="h3,h2">h3,h2</option><option value="h2,http/1.1">h2,http/1.1</option>
          </select>
        </div>
      </div>
<label><span data-fa="پورت" data-en="Port">پورت</span><input id="port" value="443" readonly></label>
<div class="ka-extra">
        <input type="checkbox" id="n_external_enabled" style="width:16px;height:16px;accent-color:var(--gold)" onchange="toggleExternalBox('n')">
        <label for="n_external_enabled" style="font-weight:700;cursor:pointer" data-en="Add External Config" data-fa="کانفیگ خارجی اضافه کن">کانفیگ خارجی اضافه کن</label>
      </div>
      <div id="n_external_box" style="display:none">
        <label class="fl" data-en="External Config (vless:// or trojan://)" data-fa="کانفیگ خارجی (vless:// یا trojan://)">کانفیگ خارجی</label>
        <textarea class="fi" id="n_external_config" rows="8" placeholder="vless://... (هر خط یکی)" style="resize:vertical;font-family:monospace;font-size:11px;width:100%;min-height:160px"></textarea>
      </div>
<label for="nc" data-fa="انتخاب سریع سقف آی‌پی" data-en="Quick IP limit">انتخاب سریع سقف آی‌پی</label>
      <div class="ip-picks" dir="ltr"><button type="button" data-cap="1" aria-pressed="false">1</button><button type="button" data-cap="2" aria-pressed="false">2</button><button type="button" data-cap="3" aria-pressed="false">3</button><button type="button" data-cap="4" aria-pressed="false">4</button><button type="button" data-cap="5" aria-pressed="false">5</button><button type="button" data-cap="0" aria-pressed="false">∞</button></div>
</div></section>
<aside><div class="inner"><div class="art"><span class="brand" lang="ja">カラス</span><span class="live"><span data-fa="پیش‌نمایش زنده" data-en="Live preview">پیش‌نمایش زنده</span></span>
<svg viewBox="0 0 300 176" aria-hidden="true">
<defs>
<linearGradient id="wave"><stop stop-color="#9d67ff"/><stop offset=".25" stop-color="#c6a4ff"/><stop offset=".5" stop-color="#6a3aba" stop-opacity=".04"/><stop offset=".78" stop-color="#9d70fe"/><stop offset="1" stop-color="#c49aff"/></linearGradient>
<linearGradient id="feather" x2=".8" y2="1"><stop stop-color="#faf0ff"/><stop offset=".42" stop-color="#cca8ff"/><stop offset="1" stop-color="#693ae0"/></linearGradient>
<pattern id="dots" width="11" height="11" patternUnits="userSpaceOnUse"><circle cx="1" cy="1" r=".65" fill="#d7acf9" opacity=".2"/></pattern></defs>
<rect y="35" width="300" height="122" fill="url(#dots)"/>
<g fill="none" stroke="url(#wave)" stroke-width=".65"><path opacity="0.19" d="M-5 56 C50 142.0 72 154 146 102 S245 22 305 92"/><path opacity="0.21" d="M-5 59 C50 143.3 72 150 146 102 S245 28 305 94"/><path opacity="0.24" d="M-5 62 C50 144.6 72 146 146 102 S245 34 305 96"/><path opacity="0.26" d="M-5 65 C50 145.9 72 142 146 102 S245 40 305 98"/><path opacity="0.29" d="M-5 68 C50 147.2 72 138 146 102 S245 46 305 100"/><path opacity="0.31" d="M-5 71 C50 148.5 72 134 146 102 S245 52 305 102"/><path opacity="0.33" d="M-5 74 C50 149.8 72 130 146 102 S245 58 305 104"/><path opacity="0.36" d="M-5 77 C50 151.1 72 126 146 102 S245 64 305 106"/><path opacity="0.38" d="M-5 80 C50 152.4 72 122 146 102 S245 70 305 108"/><path opacity="0.41" d="M-5 83 C50 153.7 72 118 146 102 S245 76 305 110"/><path opacity="0.43" d="M-5 86 C50 155.0 72 114 146 102 S245 82 305 112"/><path opacity="0.45" d="M-5 89 C50 156.3 72 110 146 102 S245 88 305 114"/><path opacity="0.48" d="M-5 92 C50 157.6 72 106 146 102 S245 94 305 116"/><path opacity="0.50" d="M-5 95 C50 158.9 72 102 146 102 S245 100 305 118"/><path opacity="0.53" d="M-5 98 C50 160.2 72 98 146 102 S245 106 305 120"/><path opacity="0.55" d="M-5 101 C50 161.5 72 94 146 102 S245 112 305 122"/><path opacity="0.57" d="M-5 104 C50 162.8 72 90 146 102 S245 118 305 124"/><path opacity="0.60" d="M-5 107 C50 164.1 72 86 146 102 S245 124 305 126"/><path opacity="0.62" d="M-5 110 C50 165.4 72 82 146 102 S245 130 305 128"/><path opacity="0.65" d="M-5 113 C50 166.7 72 78 146 102 S245 136 305 130"/><path opacity="0.67" d="M-5 116 C50 168.0 72 74 146 102 S245 142 305 132"/></g>
<g fill="none" stroke="#b381ff" stroke-width=".8"><circle cx="150" cy="95" r="68" opacity=".34" stroke-dasharray="1 4"/><circle cx="150" cy="95" r="60" opacity=".44"/><path d="M94 73A60 60 0 0 1 143 35M206 117A60 60 0 0 1 157 155" stroke="#dabaff" stroke-width="1.5"/></g>
<g fill="#e5ceff"><circle cx="94" cy="73" r="2.3"/><circle cx="206" cy="117" r="2.3"/></g>
<g transform="translate(1 0)">
<path fill="#110d21" stroke="#b488ff" stroke-width=".8" d="M101 134L116 98 127 74 143 61 162 60 179 73Q201 78 203 93L180 89 165 97 157 120 130 142 136 123 113 138 120 118Z"/>
<path fill="url(#feather)" d="M101 134L116 98 127 74 143 61 162 60 179 73 153 71 131 91Z"/>
<path fill="#f2e5ff" d="M127 74L143 61 162 60 142 67 116 98Z"/>
<path fill="#8651d4" d="M131 91L153 71 137 95 113 138 120 111Z"/>
<path fill="url(#feather)" d="M113 138L137 95 158 84 142 111Z"/>
<path fill="#573895" d="M130 142L142 111 158 84 165 97 157 120Z"/>
<path fill="#b78cff" d="M130 142L156 103 149 124Z"/>
<path fill="#8756e1" d="M153 71L179 73 163 77 142 79Z"/>
<path fill="#d2afff" d="M179 73Q201 78 203 93L183 83 170 82Z"/>
<path fill="#7e55bb" d="M170 84L183 85 201 92 180 89 165 97Z"/>
<path fill="white" d="M151 80L165 78 158 83Z"/></g></svg>
<div class="name" id="nickname" dir="auto"></div><span id="modes" dir="ltr"></span></div><div class="stats" aria-live="polite"><div class="row"><small><svg viewBox="0 0 24 24" stroke="currentColor" stroke-width="1.7" fill="none" stroke-linejoin="round" stroke-linecap="round" aria-hidden="true"><path d="M7 20V4m-5 5 5-5 5 5m5-5v16m-5-5 5 5 5-5"/></svg><span data-fa="حجم ترافیک" data-en="Traffic">حجم ترافیک</span></small><b id="traffic"></b></div><div class="row"><small><svg viewBox="0 0 24 24" stroke="currentColor" stroke-width="1.7" fill="none" stroke-linejoin="round" stroke-linecap="round" aria-hidden="true"><path d="M7 3v4M17 3v4M3 10h18M5 5h14q2 0 2 2v12q0 2-2 2H5q-2 0-2-2V7q0-2 2-2M8 15l3 3 5-5"/></svg><span data-fa="مدت اعتبار" data-en="Validity">مدت اعتبار</span></small><b id="duration"></b></div><div class="row"><small><svg viewBox="0 0 24 24" stroke="currentColor" stroke-width="1.7" fill="none" stroke-linejoin="round" stroke-linecap="round" aria-hidden="true"><path d="M9 3h6v6H9zM2 15h6v6H2zM16 15h6v6h-6zM12 9v3M5 15v-3h14v3"/></svg><span data-fa="آی‌پی هم‌زمان" data-en="IP limit">آی‌پی هم‌زمان</span></small><b id="limit"></b></div></div></div></aside></main>
<footer><small><span data-fa="صفر یا خالی یعنی نامحدود" data-en="Zero or blank means unlimited">صفر یا خالی یعنی نامحدود</span></small><div><button id="cancel" type="button"><span data-fa="انصراف" data-en="Cancel">انصراف</span></button><button id="ka-create" type="button" class="primary"><span data-fa="ایجاد کلاینت" data-en="Create client">ایجاد کلاینت</span></button></div></footer>
</div>
</div>

<div class="mo" id="mo-edit" onclick="if(event.target===this)this.classList.remove('show')">
  <div class="mo-box">
    <button class="mo-close" onclick="document.getElementById('mo-edit').classList.remove('show')">✕</button>
    <div class="mo-title" id="et">EDIT INBOUND</div>
    <input type="hidden" id="eu">
    <div class="fg"><label class="fl" for="en2" data-en="Inbound name" data-fa="نام اینباند">Inbound name</label>
      <input class="fi" id="en2" dir="auto" autocomplete="off" required aria-describedby="ki-name-error ki-count-name">
      <div id="ki-name-note"><span id="ki-name-error" role="alert"></span><span id="ki-count-name" dir="ltr"></span></div>
    </div>
    <div class="fg" style="border:1px solid var(--border);border-radius:10px;padding:10px 12px;margin-top:4px">
      <div style="display:flex;align-items:center;gap:8px;margin-bottom:8px">
        <input type="checkbox" id="e_external_enabled" style="width:16px;height:16px;accent-color:var(--gold)" onchange="toggleExternalBox('e')">
        <label for="e_external_enabled" style="font-weight:700;cursor:pointer" data-en="Add External Config" data-fa="کانفیگ خارجی اضافه کن">کانفیگ خارجی اضافه کن</label>
      </div>
      <div id="e_external_box" style="display:none">
        <label class="fl" data-en="External Config (vless:// or trojan://)" data-fa="کانفیگ خارجی (vless:// یا trojan://)">کانفیگ خارجی</label>
        <textarea class="fi" id="e_external_config" rows="8" placeholder="vless://... (هر خط یکی)" style="resize:vertical;font-family:monospace;font-size:11px;width:100%;min-height:160px"></textarea>
      </div>
    </div>
    <div class="fr">
      <div class="fg"><label class="fl" data-en="Traffic Limit" data-fa="محدودیت ترافیک">Traffic Limit</label><input class="fi" id="el" type="number" min="0" step=".1" placeholder="0 = ∞"></div>
      <div class="fg" style="max-width:100px"><label class="fl" data-en="Unit" data-fa="واحد">Unit</label><select class="fs" id="eu2"><option>GB</option></select></div>
    </div>
    <div class="fg ip-field"><label for="ec" class="fl" data-fa="سقف آی‌پی هم‌زمان" data-en="Concurrent IP limit">Concurrent IP limit</label>
      <div class="ip-picks" dir="ltr"><button type="button" data-cap="1" aria-pressed="false">1</button><button type="button" data-cap="2" aria-pressed="false">2</button><button type="button" data-cap="3" aria-pressed="false">3</button><button type="button" data-cap="4" aria-pressed="false">4</button><button type="button" data-cap="5" aria-pressed="false">5</button><button type="button" data-cap="0" aria-pressed="false">∞</button></div>
      <input class="fi" id="ec" type="number" inputmode="numeric" min="0" max="2147483647" step="1" placeholder="0 = ∞" dir="ltr">
      <small data-fa="عدد دلخواه وارد کن. صفر یا خالی یعنی نامحدود. هر آی‌پی در همهٔ نودها یک‌بار شمرده می‌شود." data-en="Enter a custom number. Blank or 0 = unlimited. Each IP counts once across all nodes.">Enter a custom number. Blank or 0 = unlimited. Each IP counts once across all nodes.</small></div>
    <div class="fg"><label class="fl" data-en="Extend Days" data-fa="افزایش روزها">Extend Days</label><input class="fi" id="ed" type="number" min="0" placeholder="0 = no change"></div>
    <div class="fg" style="border:1px solid var(--border);border-radius:10px;padding:10px 12px;margin-top:4px">
      <div style="display:flex;align-items:center;gap:8px;margin-bottom:8px">
        <input type="checkbox" id="e_vless_enabled" style="width:16px;height:16px;accent-color:var(--gold)" onchange="toggleVariantBox('e','vless')">
        <label for="e_vless_enabled" style="font-weight:700;cursor:pointer">VLESS</label>
      </div>
      <div id="e_vless_box">
        <div class="fr">
          <div class="fg">
            <label class="fl" data-en="Transport" data-fa="ترابرد">Transport</label>
            <select class="fs" id="e_vless_transport" onchange="syncAlpnDefault('vless','e_vless_transport','e_vless_alpn')">
              <option value="ws">WebSocket</option>
              <option value="xhttp-packet-up">XHTTP (packet-up)</option>
              <option value="xhttp-stream-up">XHTTP (stream-up)</option>
            </select>
          </div>
          <div class="fg">
            <label class="fl" data-en="Fingerprint" data-fa="فینگرپرینت">Fingerprint</label>
            <select class="fs" id="e_vless_fp">
              <option value="chrome">chrome</option><option value="firefox">firefox</option><option value="safari">safari</option>
              <option value="ios">ios</option><option value="android">android</option><option value="edge">edge</option>
              <option value="360">360</option><option value="qq">qq</option><option value="random">random</option><option value="randomized">randomized</option>
            </select>
          </div>
        </div>
        <div class="fg">
          <label class="fl" data-en="ALPN" data-fa="ALPN">ALPN</label>
          <select class="fs" id="e_vless_alpn">
            <option value="h3">h3</option><option value="h2">h2</option><option value="http/1.1">http/1.1</option>
            <option value="h3,h2,http/1.1">h3,h2,http/1.1</option><option value="h3,h2">h3,h2</option><option value="h2,http/1.1">h2,http/1.1</option>
          </select>
        </div>
      </div>
    </div>
    <div class="fg" style="border:1px solid var(--border);border-radius:10px;padding:10px 12px">
      <div style="display:flex;align-items:center;gap:8px;margin-bottom:8px">
        <input type="checkbox" id="e_trojan_enabled" style="width:16px;height:16px;accent-color:var(--gold)" onchange="toggleVariantBox('e','trojan')">
        <label for="e_trojan_enabled" style="font-weight:700;cursor:pointer">Trojan</label>
      </div>
      <div id="e_trojan_box" style="display:none">
        <div class="fr">
          <div class="fg">
            <label class="fl" data-en="Transport" data-fa="ترابرد">Transport</label>
            <select class="fs" id="e_trojan_transport" onchange="syncAlpnDefault('trojan','e_trojan_transport','e_trojan_alpn')">
              <option value="ws">WebSocket</option>
              <option value="xhttp-packet-up">XHTTP (packet-up)</option>
              <option value="xhttp-stream-up">XHTTP (stream-up)</option>
            </select>
          </div>
          <div class="fg">
            <label class="fl" data-en="Fingerprint" data-fa="فینگرپرینت">Fingerprint</label>
            <select class="fs" id="e_trojan_fp">
              <option value="chrome">chrome</option><option value="firefox">firefox</option><option value="safari">safari</option>
              <option value="ios">ios</option><option value="android">android</option><option value="edge">edge</option>
              <option value="360">360</option><option value="qq">qq</option><option value="random">random</option><option value="randomized">randomized</option>
            </select>
          </div>
        </div>
        <div class="fg">
          <label class="fl" data-en="ALPN" data-fa="ALPN">ALPN</label>
          <select class="fs" id="e_trojan_alpn">
            <option value="h3">h3</option><option value="h2">h2</option><option value="http/1.1">http/1.1</option>
            <option value="h3,h2,http/1.1">h3,h2,http/1.1</option><option value="h3,h2">h3,h2</option><option value="h2,http/1.1">h2,http/1.1</option>
          </select>
        </div>
      </div>
    </div>
    <div class="fg" style="opacity:.6">
      <label class="fl" data-en="Port" data-fa="پورت">Port</label>
      <input class="fi" value="443" readonly style="cursor:not-allowed">
    </div>
    <div style="display:flex;gap:10px;margin-top:16px">
      <button class="btn btn-gold" id="ki-save" onclick="saveEdit()" style="flex:1;justify-content:center;padding:12px" data-en="SAVE" data-fa="ذخیره">SAVE</button>
      <button class="btn btn-danger" onclick="resetTraf()" style="padding:12px" data-en="Reset" data-fa="بازنشانی">Reset</button>
    </div>
  </div>
</div>

<div class="mo" id="mo-qr" onclick="if(event.target===this)this.classList.remove('show')">
  <div class="mo-box" style="max-width:340px">
    <button class="mo-close" onclick="document.getElementById('mo-qr').classList.remove('show')">✕</button>
        <div class="mo-title">کد QR</div>
    <div class="qr-box"><img id="qr-img" src="" alt="QR"></div>
    <div style="display:flex;gap:10px;margin-top:16px;justify-content:center">
      <button class="btn btn-gold btn-sm" onclick="dlQR()" style="padding:10px 16px" data-en="Download" data-fa="دانلود">Download</button>
      <button class="btn btn-ghost btn-sm" onclick="document.getElementById('mo-qr').classList.remove('show')" style="padding:10px 16px" data-en="Close" data-fa="بستن">Close</button>
    </div>
  </div>
</div>

<div class="mo" id="mo-addr" onclick="if(event.target===this)this.classList.remove('show')">
  <div class="mo-box">
    <button class="mo-close" onclick="document.getElementById('mo-addr').classList.remove('show')">✕</button>
    <div class="mo-title" data-en="ADD CLEAN IP" data-fa="افزودن آی‌پی تمیز">ADD CLEAN IP</div>
    <div class="fg"><label class="fl" data-en="IPs / Domains (one per line)" data-fa="آی‌پی‌ها (هر خط یک)">IPs / Domains</label><textarea class="fi" id="na" rows="5" placeholder="8.8.8.8&#10;example.com" style="resize:vertical;font-family:monospace"></textarea></div>
    <label style="display:flex;align-items:center;gap:9px;cursor:pointer;font-size:14px"><input type="checkbox" id="use-personal" style="width:17px;height:17px;accent-color:#41dcb1">دامنه شخصی برای همه اینباندها</label>
    <p style="font-size:12px;color:var(--text3);line-height:1.9">فقط یک دامنه متصل به همین پنل وارد کن. Address، Host و SNI با این دامنه ساخته می‌شوند. این گزینه آدرس نودها و کانفیگ‌های خارجی را تغییر نمی‌دهد.</p>
    <button class="btn btn-gold" onclick="addAddrs()" style="width:100%;justify-content:center;margin-top:12px;padding:12px" data-en="ADD ALL" data-fa="افزودن همه">ADD ALL</button>
  </div>
</div>
<div class="mo" id="mo-node" onclick="if(event.target===this)this.classList.remove('show')">
  <div class="mo-box">
    <button class="mo-close" onclick="document.getElementById('mo-node').classList.remove('show')">✕</button>
    <div class="mo-title" id="mo-node-title">ADD NODE</div>

    <input type="hidden" id="node-slot">

    <div class="fg" style="margin-bottom:14px">
      <div id="node-slot-info" style="padding:12px 14px;background:var(--surface3);border:1px solid var(--border);border-radius:10px;font-size:13px;text-align:center">
        <!-- اطلاعات اسلات اینجا نمایش داده می‌شه -->
      </div>
    </div>

    <div class="fg">
      <label class="fl" data-en="Node Name" data-fa="نام نود">نام نود</label>
      <input class="fi" type="text" id="node-name" placeholder="e.g. USA-1">
    </div>

    <div class="fg">
      <label class="fl" data-en="Panel Address" data-fa="آدرس پنل">آدرس پنل</label>
      <input class="fi" type="text" id="node-address" placeholder="https://usa-panel.up.railway.app" style="font-family:monospace;font-size:12px">
      <div style="font-size:10px;color:var(--text3);margin-top:4px" data-en="Full URL of the node panel (with https://)" data-fa="آدرس کامل پنل نود (با https://)">آدرس کامل پنل نود (با https://)</div>
    </div>

    <div class="fg">
      <label class="fl" data-en="API Token" data-fa="توکن API">توکن API</label>
      <input class="fi" type="text" id="node-token" placeholder="nd_xxxxxxxxxxxxxxxxxxx" style="font-family:monospace;font-size:12px">
      <div style="font-size:10px;color:var(--text3);margin-top:4px" data-en="Get this from the node panel's Settings → Panel Role → Copy Token" data-fa="از پنل نود → تنظیمات → نقش پنل → کپی توکن بگیر">از پنل نود: تنظیمات → نقش پنل → کپی توکن</div>
    </div>

    <div id="node-test-result" style="display:none;padding:10px 12px;border-radius:8px;font-size:12px;margin-bottom:10px"></div>

    <div style="display:flex;gap:8px;margin-top:16px">
      <button class="btn btn-gold" onclick="saveNode()" style="flex:1;justify-content:center;padding:12px" id="node-save-btn" data-en="SAVE" data-fa="ذخیره">ذخیره</button>
      <button class="btn btn-ghost" onclick="document.getElementById('mo-node').classList.remove('show')" style="padding:12px" data-en="Cancel" data-fa="انصراف">انصراف</button>
    </div>
  </div>
</div>

<script>
function $(s){return document.querySelector(s)}
function $m(id){return document.getElementById(id)}
function esc(s){return String(s).replace(/</g,'&lt;').replace(/>/g,'&gt;').replace(/"/g,'&quot;')}
function protoBadge(variants){
  if(!variants)return 'VLESS';
  const on=[];
  if(variants.vless&&variants.vless.enabled)on.push('VLESS');
  if(variants.trojan&&variants.trojan.enabled)on.push('TROJAN');
  return on.length?on.join('+'):'VLESS';
}

const langMap={
  en:{edit:'Edit',copy:'Copy',sub:'Sub',qr:'QR',del:'Del',gh:'View on GitHub'},
  fa:{edit:'ویرایش',copy:'کپی',sub:'اشتراک',qr:'QR',del:'حذف',gh:'مشاهده در گیت‌هاب'}
};
function tr(key){return(langMap[lang]&&langMap[lang][key])||langMap['en'][key]||key}

let lang='fa';
let theme=localStorage.getItem('theme')||'dark';
let allLinks=[];
let cf='all';
let sData={};
let tChart=null;
let allAddrs=[],selectedHost='';
// Delegated lighting also works for newly rendered cards. Never capture pointers or cancel taps.
(function karasuGlow(){
  const root=document.getElementById('dashboard-page');
  const cards='#page-inbounds .d-card,#page-inbounds .m-card,.circle-stat';
  let lit=null, off=0, touch=null;
  function target(el){return el instanceof Element && root.contains(el)?el.closest(cards):null}
  function paint(card){
    clearTimeout(off);
    if(lit===card)return;
    if(lit)lit.classList.remove('kr-lit');
    lit=card;
    if(lit)lit.classList.add('kr-lit');
  }
  function clear(){touch=null;paint(null)}
  root.addEventListener('pointerover',e=>{
    if(e.pointerType!=='touch'&&touch===null)paint(target(e.target));
  },{passive:true});
  root.addEventListener('pointerout',e=>{
    if(e.pointerType!=='touch'&&touch===null)paint(target(e.relatedTarget));
  },{passive:true});
  root.addEventListener('pointerdown',e=>{
    if(!e.isPrimary)return;
    if(e.pointerType==='touch')touch=e.pointerId;
    paint(target(e.target));
  },{passive:true,capture:true});
  window.addEventListener('pointerup',e=>{
    if(e.pointerId!==touch)return;
    touch=null;off=setTimeout(clear,480);
  },{passive:true,capture:true});
  window.addEventListener('pointercancel',clear,{passive:true,capture:true});
  window.addEventListener('blur',clear);
  document.addEventListener('visibilitychange',clear);
})();

let isAuthenticated=false;


function setTheme(t){
  theme=t;
  if(t==='light')document.body.classList.add('light-mode');
  else document.body.classList.remove('light-mode');
  localStorage.setItem('theme',t);
  const icon=t==='light'?'☀️':'🌙';
  const mb=$m('theme-btn-mob');
  const db=$m('theme-btn-desk');
  if(mb)mb.innerHTML=icon;
  if(db)db.innerHTML=icon;
  updChartColors();
}
function toggleTheme(){setTheme(theme==='dark'?'light':'dark')}

function setLang(l){
  lang=l;
  document.querySelectorAll('.lang-en').forEach(e=>e.classList.toggle('active',l==='en'));
  document.querySelectorAll('.lang-fa').forEach(e=>e.classList.toggle('active',l==='fa'));
  document.body.dir=l==='fa'?'rtl':'ltr';
  document.querySelectorAll('[data-en]').forEach(el=>{
    const v=el.getAttribute('data-'+l);
    if(v)el.textContent=v;
  });
  document.querySelectorAll('[data-ph-en]').forEach(el=>{
    const v=el.getAttribute('data-ph-'+l);
    if(v)el.placeholder=v;
  });
  kaUpdate();
  ksUI.refresh();
  knView.draw();
  userAnalytics.render();
  filterLinks();
  krShowMeters(krMeterSample);updChartColors();updChart();
}

const ksUI=(()=>{
 const g=id=>$m('ks-'+id),t=kiText,root=$m('page-security'),box=$m('log-container');
 const eyes=Array.from(root.querySelectorAll('[data-eye]'));
 let events=[],paused=false,timer=null,serial=0,active=false,connected=null,botState=null;
 g('logo').src=document.querySelector('link[rel=icon]').href;
 function reveal(b,on){
   const field=$m(b.dataset.eye);
   field.type=on?'text':'password';
   b.setAttribute('aria-pressed',String(on));
   b.title=on?t('پنهان کردن','Hide'):t('نمایش','Show');
   b.setAttribute('aria-label',b.title+' '+root.querySelector('label[for="'+field.id+'"]').textContent);
 }
 function cover(){eyes.forEach(b=>reveal(b,false))}
 eyes.forEach(b=>b.onclick=()=>reveal(b,b.getAttribute('aria-pressed')!=='true'));
 function strength(){
   const value=$m('npw').value;
   const score=!value?0:value.length<8?1:value.length<12?2:value.length<16?3:4;
   g('quality').textContent=[t('طول رمز جدید','New password length'),t('کوتاه','Short'),t('متوسط','Medium'),t('بلند','Long'),t('خیلی بلند','Very long')][score];
   Array.from(g('strength').children).forEach((i,k)=>i.style.background=k<score?['','#ff849a','#ffc477','#c9a2ff','#69e1bf'][score]:'');
   g('match').textContent=g('repeat').value&&value!==g('repeat').value?t('تکرار رمز یکسان نیست','Passwords do not match'):'';
 }
 $m('npw').oninput=g('repeat').oninput=strength;
 function indicators(){
   g('bot').textContent=botState===null?'—':botState?t('در حال اجرا','Running'):t('غیرفعال','Inactive');
   g('bot').classList.toggle('ok',botState===true);
   g('stream').textContent=paused?t('مکث','Paused'):connected===null?t('در حال دریافت','Loading'):connected?t('زنده','Live'):t('قطع ارتباط','Offline');
   g('stream').classList.toggle('ok',!paused&&connected===true);
   g('pause').textContent=paused?t('ادامه','Resume'):t('مکث','Pause');
 }
 function render(){
   const q=g('q').value.trim().toLowerCase(),level=g('level').value;
   const end=box.scrollTop+box.clientHeight>=box.scrollHeight-18||!box.querySelector('.ks-event');
   const list=document.createDocumentFragment();
   for(const line of events){
     const m=line.match(/^(?:\d{4}-\d\d-\d\d )?(\d\d:\d\d:\d\d)(?:[.,]\d+)?\s+\[([A-Z]+)\]\s*([\s\S]*)/);
     const type=m?m[2]:'INFO';
     if((level&&type!==level&&!(level==='ERROR'&&type==='CRITICAL'))||!line.toLowerCase().includes(q))continue;
     const row=document.createElement('div');row.className='ks-event';
     const time=document.createElement('time'),badge=document.createElement('b'),msg=document.createElement('span');
     time.textContent=m?m[1]:'—';badge.className=type;badge.textContent='● '+type;msg.dir='auto';
     msg.textContent=g('privacy').checked?'••••••••':m?m[3]:line;
     row.append(time,badge,msg);list.appendChild(row);
   }
   if(!list.childNodes.length){
     const empty=document.createElement('div');empty.className='ks-muted';empty.dir='auto';
     empty.textContent=connected===null?t('در حال دریافت رویدادها…','Loading events…'):!connected?t('دریافت لاگ‌ها ممکن نشد','Logs unavailable'):events.length?t('نتیجه‌ای پیدا نشد','No matching events'):t('هنوز رویدادی ثبت نشده','No events yet');
     list.appendChild(empty)
   }
   box.textContent='';box.appendChild(list);if(end)box.scrollTop=box.scrollHeight;
   indicators();
 }
 g('privacy').onchange=()=>{
   cover();eyes.forEach(b=>b.disabled=g('privacy').checked);
   g('q').value='';g('q').disabled=g('privacy').checked;render();
 };
 g('q').oninput=g('level').onchange=render;
 async function poll(){
   clearTimeout(timer);
   if(!active||paused||document.hidden||!isAuthenticated)return;
   const seq=++serial;
   try{
     const r=await fetch('/api/security/events',{cache:'no-store'});
     if(seq!==serial)return;
     if(r.status===401){showLogin();return}
     if(!r.ok)throw Error();
     const d=await r.json();if(seq!==serial)return;
     const changed=connected!==true||events.length!==d.events.length||d.events.some((v,i)=>events[i]!==v);
     events=d.events;connected=true;botState=d.bot_running;
     if(changed)render();else indicators();
   }catch(e){if(seq===serial){connected=false;render()}}
   finally{if(seq===serial&&active&&!paused)timer=setTimeout(poll,3000)}
 }
 function expand(on){
   g('logs').classList.toggle('ks-big',on);
   root.parentElement.classList.toggle('ks-expanded',on);
   g('size').setAttribute('aria-pressed',String(on));g('size').textContent=on?t('کوچک‌سازی','Restore'):t('تمام‌صفحه','Expand');
 }
 g('size').onclick=()=>expand(!g('logs').classList.contains('ks-big'));
 document.addEventListener('keydown',e=>{if(active&&e.key==='Escape')expand(false)});
 g('pause').onclick=()=>{paused=!paused;serial++;clearTimeout(timer);indicators();if(!paused)poll()};
 function sync(){
   active=isAuthenticated&&root.classList.contains('active');
   root.parentElement.classList.toggle('ks-open',active);
   serial++;clearTimeout(timer);cover();
   if(!active){expand(false);return}
   poll();
 }
 document.addEventListener('visibilitychange',()=>{if(document.hidden){cover();serial++;clearTimeout(timer)}else if(active)poll()});
 function clear(){
   sync();paused=false;events=[];connected=null;botState=null;g('q').value='';
   for(const id of ['cpw','npw','ks-repeat','tg-token','tg-admin-id'])$m(id).value='';
   g('save').disabled=true;strength();render();
 }
 function refresh(){cover();strength();render();expand(g('logs').classList.contains('ks-big'))}
 return {sync,clear,refresh,cover,strength,poll};
})();

$m('ks-jump').onclick=()=>$m('ks-logs').scrollIntoView({behavior:'smooth',block:'center'});
$m('ks-password').onsubmit=async e=>{
 e.preventDefault();
 if($m('npw').value!==$m('ks-repeat').value){toast(kiText('رمزها یکسان نیستند','Passwords do not match'),true);return}
 const btn=$m('ks-password').querySelector('[type=submit]');
 if(btn.disabled)return;
 btn.disabled=true;
 try{await chgPw()}finally{btn.disabled=false}
};
// Karasu: the server enforces both the inactivity limit and the original hard expiry.
const panelIdle = (()=>{
  const limit=15*60*1000, batch=10000;
  let end=0, timer=0, pending=0, latest=0, sent=0, generation=0, checking=false;
  function stop(){
    ++generation;clearTimeout(timer);clearTimeout(pending);
    checking=false;end=latest=sent=pending=0;
    document.documentElement.classList.remove('idle-check');
  }
  function arm(ms){
    clearTimeout(timer);
    end=Date.now()+Math.min(limit,Math.max(0,ms));
    timer=setTimeout(check,Math.max(0,end-Date.now()));
  }
  function begin(ms=limit){stop();arm(ms)}
  async function check(){
    if(!isAuthenticated||checking)return;
    // A different tab may still be in use. Hide private UI while checking.
    checking=true;
    document.documentElement.classList.add('idle-check');
    const g=generation;
    const timeout=setTimeout(()=>{if(g===generation&&checking)showLogin()},6000);
    try{
      const res=await fetch('/api/me',{cache:'no-store'});
      const state=await res.json();
      if(g!==generation)return;
      if(!res.ok||!state.authenticated||!(state.idleMs>0)){showLogin();return}
      arm(state.idleMs);
    }catch(_){if(g===generation)showLogin()}
    finally{
      clearTimeout(timeout);
      if(g===generation){checking=false;document.documentElement.classList.remove('idle-check')}
    }
  }
  async function flush(){
    clearTimeout(pending);pending=0;
    if(!isAuthenticated||checking||!latest)return;
    const now=Date.now(), age=Math.max(0,now-latest);
    if(now>=end||age>=limit){check();return}
    const g=generation,eventAt=latest;
    sent=now;
    try{
      const res=await fetch('/api/panel-activity',{method:'POST',keepalive:true,cache:'no-store',
        headers:{'X-Panel-Activity-Ms':String(age)}});
      if(g!==generation)return;
      if(res.status===401){showLogin();return}
      if(!res.ok)throw Error();
      const state=await res.json();
      if(g===generation&&!checking&&eventAt===latest&&Number.isFinite(state.idleMs))
        arm(Math.min(state.idleMs,Math.max(0,eventAt+limit-Date.now())));
    }catch(_){
      if(g===generation&&isAuthenticated&&!pending&&Date.now()<end)
        pending=setTimeout(flush,15000);
    }
  }
  function interaction(e){
    if(!e.isTrusted||!isAuthenticated||checking||document.hidden)return;
    const now=Date.now();
    if(now>=end){check();return}
    latest=now;arm(limit);
    if(now-sent>=batch)flush();
    else if(!pending)pending=setTimeout(flush,batch-(now-sent));
  }
  for(const type of ['pointerdown','pointermove','touchstart','touchmove','keydown','wheel','click'])
    document.addEventListener(type,interaction,{capture:true,passive:true});
  function resume(){if(isAuthenticated&&Date.now()>=end)check()}
  document.addEventListener('visibilitychange',()=>{
    if(document.hidden){if(pending)flush()}else resume();
  });
  window.addEventListener('pagehide',()=>{if(pending)flush()});
  window.addEventListener('focus',resume);
  window.addEventListener('pageshow',e=>{if(e.persisted&&isAuthenticated)check();else resume()});
  return {begin,stop};
})();

// A saved entry alone must never be sufficient to submit this form.
const manualEntry=(()=>{
  const field=$m('login-pw');
  let edited=false;
  function clear(){field.value='';edited=false;field.readOnly=true}
  function unlock(){if(field.readOnly){field.value='';field.readOnly=false}}
  function autoFilled(){return [':autofill',':-webkit-autofill'].some(s=>{try{return field.matches(s)}catch(_){return false}})}
  field.addEventListener('focus',unlock);
  field.addEventListener('pointerdown',unlock);
  field.addEventListener('blur',()=>{if(!field.value)clear()});
  field.addEventListener('input',e=>{
    if(autoFilled()||!e.isTrusted||!['insertText','insertCompositionText','insertFromComposition','insertFromPaste','deleteContentBackward','deleteContentForward','deleteByCut'].includes(e.inputType)){
      field.value='';edited=false;return;
    }
    edited=!!field.value;
    $m('login-err').style.display='none';
  });
  window.addEventListener('pageshow',e=>{if(e.persisted)clear()});
  function ready(){
    if(edited&&field.value&&!autoFilled())return true;
    clear();field.focus();unlock();
    const err=$m('login-err');err.textContent='رمز را خودتان وارد کنید.';err.style.display='block';return false;
  }
  return {clear,ready};
})();

async function checkAuth(){
  try{
    const r=await fetch('/api/me',{cache:'no-store'});
    const d=await r.json();
    if(d.authenticated&&d.idleMs>0)showDashboard(d.idleMs);
    else showLogin();
  }catch(e){showLogin()}
}

const sharedUI=(()=>{
 const el=k=>document.getElementById('shared-'+k),field=el('links'),save=el('save');
 let rev=null,old='',seq=0;
 function count(){const rows=field.value.split(/\r?\n/).map(x=>x.trim()).filter(Boolean);el('count').textContent=new Set(rows.map(x=>x.split('#')[0])).size.toLocaleString('fa-IR')+' کانفیگ یکتا'}
 function clear(){seq++;el('modal').classList.remove('show');field.value=old='';rev=null;save.disabled=true}
 function close(){if(field.value===old||confirm('تغییرات ذخیره نشده بسته شود؟'))clear()}
 field.oninput=count;el('close').onclick=close;
 el('open').onclick=async()=>{
   clear();const id=seq;field.disabled=true;el('modal').classList.add('show');count();el('feedback').textContent='در حال دریافت…';
   try{
     const res=await fetch('/api/shared-external',{cache:'no-store'});if(!res.ok)throw Error();
     const d=await res.json();if(seq!==id)return;
     field.value=old=d.lines.join('\n');rev=d.revision;save.disabled=field.disabled=false;count();
     el('feedback').textContent='حذف یک خط و ذخیره، آن را از همه ساب‌ها حذف می‌کند.';
   }catch{if(seq===id)el('feedback').textContent='دریافت فهرست ناموفق بود. دوباره وارد شو.'}
 };
 save.onclick=async()=>{
   if(!rev||save.disabled)return;
   if(old&&!field.value.trim()&&!confirm('همه کانفیگ‌های مشترک از ساب‌ها حذف شوند؟'))return;
   const id=seq;save.disabled=field.disabled=true;
   try{
     const res=await fetch('/api/shared-external',{method:'PUT',headers:{'Content-Type':'application/json','X-Karasu-Action':'shared'},body:JSON.stringify({text:field.value,revision:rev})});
     const d=await res.json();if(id!==seq)return;if(!res.ok)throw Error(d.detail||'ذخیره نشد');
     clear();toast(d.count.toLocaleString('fa-IR')+' کانفیگ مشترک ذخیره شد');
   }catch(e){if(id===seq){save.disabled=field.disabled=false;el('feedback').textContent=e.message}}
 };
 return {clear}
})();

function showLogin(){
  sharedUI.clear();
  isAuthenticated=false;krMetersStop();
  panelIdle.stop();manualEntry.clear();krLogin.reset();krLogin.render();
  ksUI.clear();
  document.querySelectorAll('.mo.show').forEach(el=>el.classList.remove('show'));
  $m('login-err').style.display='none';
  document.documentElement.classList.add('login-scene');
  $m('login-page').classList.remove('login-pending');
  $m('login-page').style.display='';
  $m('dashboard-page').style.display='none';
}

function showDashboard(remaining){
  isAuthenticated=true;
  panelIdle.begin(remaining);manualEntry.clear();krLogin.reset();
  document.documentElement.classList.remove('login-scene');
  $m('login-page').style.display='none';
  $m('dashboard-page').style.display='';
  krMetersSync();
  initChart();
  loadStats();
  loadLinks();
  loadAddrs();
  loadSettings();
  loadPanelRole();
  loadNodes();      
  loadNotifs();
  updateNotifBadge();
  ksUI.sync();
}

let submittingLogin=false;
const krLogin=(()=>{
  const field=$m('login-pw'),eye=$m('kr-eye'),caps=$m('kr-caps'),submit=$m('kr-submit'),err=$m('login-err');
  let until=0, tick=0;
  function reveal(on){
    field.type=on?'text':'password';
    eye.setAttribute('aria-pressed',String(on));
    eye.setAttribute('aria-label',on?'پنهان کردن رمز':'نمایش رمز');
  }
  function mask(){reveal(false);caps.hidden=true}
  function reset(){mask();err.style.display='none'}
  eye.addEventListener('mousedown',e=>e.preventDefault());
  eye.addEventListener('click',()=>{
    if(submittingLogin||until>Date.now())return;
    const start=field.selectionStart, end=field.selectionEnd;
    reveal(field.type==='password');
    field.focus({preventScroll:true});
    if(start!==null)field.setSelectionRange(start,end);
  });
  function checkCaps(e){caps.hidden=!(e.getModifierState&&e.getModifierState('CapsLock'))}
  for(const name of ['keydown','keyup','pointerdown'])field.addEventListener(name,checkCaps);
  field.addEventListener('blur',()=>{caps.hidden=true});
  field.addEventListener('keydown',e=>{
    if(e.key==='Enter'&&!e.isComposing&&!e.repeat){e.preventDefault();doLogin()}
  });
  window.addEventListener('blur',mask);
  window.addEventListener('pagehide',mask);
  document.addEventListener('visibilitychange',()=>{if(document.hidden)mask();else render()});
  function error(message){err.textContent=message;err.style.display='block'}
  function render(){
    clearTimeout(tick);
    const sec=Math.max(0,Math.ceil((until-Date.now())/1000));
    if(until&&!sec){until=0;err.style.display='none'}
    const busy=submittingLogin;
    submit.disabled=busy||sec>0;field.disabled=submit.disabled;eye.disabled=submit.disabled;
    submit.setAttribute('aria-busy',String(busy));submit.toggleAttribute('data-locked',sec>0);
    if(sec){
      const clock=String(Math.floor(sec/60)).padStart(2,'0')+':'+String(sec%60).padStart(2,'0');
      submit.textContent='تلاش مجدد · '+clock;
      tick=setTimeout(render,Math.min(1000,Math.max(1,until-Date.now())));
    }else submit.textContent=busy?'در حال بررسی…':'LOGIN';
  }
  function pause(header){
    const seconds=Number(header);
    until=Date.now()+1000*(Number.isFinite(seconds)&&seconds>0?Math.min(3600,Math.ceil(seconds)):300);
    manualEntry.clear();mask();error('ورود موقتاً محدود شده. بعد از پایان شمارش دوباره تلاش کنید.');render();
  }
  return {mask,reset,render,pause,error,locked:()=>until>Date.now()};
})();

async function doLogin(){
  if(isAuthenticated||submittingLogin||krLogin.locked()||!manualEntry.ready())return;
  submittingLogin=true;
  krLogin.reset();krLogin.render();
  const abort=new AbortController(),timeout=setTimeout(()=>abort.abort(),15000);
  let passed=false;
  try{
    const r=await fetch('/api/login',{method:'POST',cache:'no-store',signal:abort.signal,
      headers:{'Content-Type':'application/json'},body:JSON.stringify({password:$m('login-pw').value})});
    if(r.status===429)krLogin.pause(r.headers.get('Retry-After'));
    else if(r.status===401){manualEntry.clear();krLogin.error('رمز عبور اشتباه است. دوباره وارد کنید.')}
    else if(!r.ok)krLogin.error('سرور نتوانست درخواست ورود را بررسی کند. کمی بعد دوباره تلاش کنید.');
    else{
      const data=await r.json().catch(()=>null);
      if(data&&data.ok===true)passed=true;
      else krLogin.error('پاسخ سرور معتبر نیست. دوباره تلاش کنید.');
    }
  }catch(e){
    krLogin.error(e.name==='AbortError'?'زمان پاسخ سرور به پایان رسید. دوباره تلاش کنید.':'ارتباط با سرور برقرار نشد. اتصال اینترنت را بررسی کنید.');
  }finally{
    clearTimeout(timeout);submittingLogin=false;krLogin.render();
  }
  if(passed)showDashboard();
}

async function doLogout(){
  await fetch('/api/logout',{method:'POST'});
  showLogin();
}

document.querySelectorAll('.nav-item[data-page]').forEach(el=>{
  el.addEventListener('click',()=>switchPage(el.dataset.page));
});

$m('ua-logo').src=document.querySelector('link[rel=icon]').href;
// Consumption analysis shares the existing links poll and client editor.
const userAnalytics=(()=>{
  const root=$m('page-traffic'), el=id=>$m('ua-'+id), tr=kiText;
  const colors=['#68dfbd','#bd9aff','#ffc275','#ff879e','#a1b5ee'];
  const paint=i=>'--c:'+colors[i]+';--wash:'+colors[i]+'15';
  const paths=['M2 12h4l4-9 4 18 4-9h4','M7 20V4m-5 5 5-5 5 5m5-5v16m-5-5 5 5 5-5','M3 17a10 10 0 1 1 18 0M12 13l5-5M6 17h12','M7 3v4M17 3v4M3 10h18M5 5h14q2 0 2 2v12q0 2-2 2H5q-2 0-2-2V7q0-2 2-2M12 13v3l2 1','M14 5l5 5M4 20l5-1L21 7a2 2 0 0 0-5-5L4 14z'];
  const icon=i=>'<svg viewBox="0 0 24 24" aria-hidden="true"><path d="'+paths[i]+'"/></svg>';
  const num=n=>n.toLocaleString(lang==='fa'?'fa-IR':'en-US',{maximumFractionDigits:1});
  const size=n=>'<bdi dir="ltr">'+krSize(n)+'</bdi>';
  const rules={
    all:()=>true,online:u=>u.online,high:u=>u.ratio>=.9,
    soon:u=>u.time>0&&u.time<=3*86400000,zero:u=>!u.use,
    normal:u=>u.use>0&&u.ratio<.9
  };
  const sorts={use:(a,b)=>b.use-a.use,left:(a,b)=>a.left-b.left,
    days:(a,b)=>a.time-b.time,ratio:(a,b)=>b.ratio-a.ratio};
  let rows=[],filter='all',loaded=false,failed=false;
  function labels(){
    return {all:tr('همه','All'),online:tr('آنلاین','Online'),high:tr('مصرف ۹۰٪ و بیشتر','90% used or more'),
      soon:tr('تا ۳ روز اعتبار','Expires in 3 days'),zero:tr('بدون مصرف','No usage'),
      normal:tr('زیر ۹۰٪ یا نامحدود','Below 90% or unlimited')};
  }
  const count=k=>rows.filter(rules[k]).length;
  function render(){
    if(!root.classList.contains('active'))return;
    const now=Date.now(), names=labels();
    rows=allLinks.map(l=>{
      const use=Math.max(0,Number(l.used_bytes)||0),cap=Math.max(0,Number(l.limit_bytes)||0);
      const date=Date.parse(l.expires_at);
      return {uid:l.uuid,name:String(l.label||'—'),use,cap,ratio:cap?use/cap:0,
        left:cap?Math.max(0,cap-use):Infinity,time:Number.isFinite(date)?date-now:Infinity,
        online:l.active_ips==null?null:l.active_ips>0};
    });
    const known=loaded&&rows.every(u=>u.online!==null);
    const total=rows.reduce((s,u)=>s+u.use,0);
    el('notice').textContent=failed?tr('به‌روزرسانی انجام نشد. اعداد ممکن است قدیمی باشند.','Refresh failed. Values may be out of date.'):
      !loaded?tr('در حال دریافت اطلاعات…','Loading…'):!known?tr('وضعیت آنلاین در دسترس نیست.','Online status unavailable.'):'';
    const users=k=>loaded?num(count(k))+tr(' کاربر',' users'):'—';
    const tiles=[
      ['online',tr('کاربران آنلاین','Online users'),known?num(count('online'))+tr(' از ',' of ')+num(rows.length):'—'],
      ['all',tr('مجموع مصرف','Total usage'),loaded?size(total):'—'],
      ['high',names.high,users('high')],['soon',tr('انقضا تا ۳ روز','Expiring in 3 days'),users('soon')]];
    el('tiles').innerHTML=tiles.map(([k,t,val],i)=>`<button type="button" class="tile" style="${paint(i)}" data-jump="${k}"><div class="stat"><div><span>${t}</span><br><b>${val}</b></div><div class="icon">${icon(i)}</div></div></button>`).join('');
    const top=rows.filter(u=>u.use>0).sort(sorts.use).slice(0,8);
    el('bars').innerHTML=top.map((u,i)=>`<div class="rank"><span class="n">${num(i+1)}</span><bdi class="who" dir="auto"></bdi><div class="rail"><i style="width:${100*u.use/top[0].use}%"></i></div><b>${size(u.use)}</b></div>`).join('')||
      '<p class="ua-empty">'+(loaded?tr('هنوز مصرفی ثبت نشده','No usage recorded yet'):'—')+'</p>';
    el('bars').querySelectorAll('.who').forEach((node,i)=>{node.title=top[i].name;kaName(node,top[i].name)});
    el('total').textContent=loaded?num(rows.length):'—';
    let start=0;
    const arcs=[];
    el('legend').innerHTML=['normal','high','zero'].map((k,i)=>{
      const c=[1,2,4][i],n=count(k),end=start+360*n/(rows.length||1);
      if(n){
        const gap=Math.min(2,(end-start)*.08);
        arcs.push(colors[c]+' '+start+'deg '+(end-gap)+'deg,var(--ua-card) '+(end-gap)+'deg '+end+'deg');
      }
      start=end;
      return `<button class="legend" data-jump="${k}" style="${paint(c)}"><span><i class="dot"></i>${names[k]}</span><b>${loaded?num(n):'—'}</b></button>`;
    }).join('');
    el('ring').style.background=arcs.length?'conic-gradient('+arcs.join(',')+')':'var(--ua-rail)';
    table();
  }
  function table(){
    const query=el('search').value.trim().toLowerCase(),names=labels();
    const users=rows.filter(u=>rules[filter](u)&&u.name.toLowerCase().includes(query)).sort(sorts[el('sort').value]);
    el('title').textContent=tr('کاربران','Users')+' · '+(loaded?num(users.length):'—');
    el('filters').innerHTML=Object.keys(names).filter(k=>k!=='normal'||filter===k).map(k=>
      `<button class="${filter===k?'on':''}" aria-pressed="${filter===k}" data-filter="${k}">${names[k]}</button>`).join('');
    const frag=document.createDocumentFragment();
    for(const u of users){
      const c=rules.high(u)?2:u.use?0:4;
      const online=u.online==null?tr('نامشخص','Unknown'):u.online?names.online:tr('آفلاین','Offline');
      const days=u.time===Infinity?tr('بدون انقضا','No expiry'):u.time<=0?tr('منقضی','Expired'):
        num(Math.ceil(u.time/86400000))+tr(' روز',' days');
      const quota=u.cap?size(u.use)+tr(' از ',' of ')+size(u.cap):size(u.use)+' · '+tr('نامحدود','Unlimited');
      const status=!u.use?names.zero:!u.cap?tr('نامحدود','Unlimited'):u.ratio<.001?tr('کمتر از ۰٫۱٪','<0.1%'):num(Math.floor(u.ratio*1000)/10)+tr('٪','%');
      const line=document.createElement('div');
      line.className='line';
      line.innerHTML=`<div class="user"><i class="dot" title="${online}" aria-label="${online}" style="--c:${u.online==null?'#aaaaaa':u.online?colors[0]:'#656476'}"></i><b dir="auto"></b></div>
        <div class="usage" style="${paint(c)}">${quota}${u.cap?'<div class="rail"><i style="width:'+Math.min(100,u.ratio*100)+'%"></i></div>':''}</div>
        <div data-left="${tr('باقی‌مانده','Left')}">${u.cap?size(u.left):tr('نامحدود','Unlimited')}</div>
        <div class="${u.time<=0?'ua-expired':rules.soon(u)?'warn':''}">${days}</div>
        <div class="pill" style="${paint(c)}">${status}</div><button type="button" class="edit">${icon(4)}</button>`;
      const name=line.querySelector('.user b'),edit=line.querySelector('.edit');
      kaName(name,u.name);name.title=u.name;
      edit.title=tr('ویرایش ','Edit ')+u.name;
      edit.setAttribute('aria-label',edit.title);edit.onclick=()=>showEditMo(u.uid);
      frag.appendChild(line);
    }
    const list=el('rows');
    list.textContent='';list.appendChild(frag);
    el('empty').hidden=users.length>0;
    el('empty').textContent=!loaded?'—':filter==='online'&&rows.some(u=>u.online==null)?tr('وضعیت آنلاین در دسترس نیست','Online status unavailable'):
      rows.length?tr('کاربری با این مشخصات پیدا نشد.','No matching users.'):tr('هنوز کلاینتی ایجاد نشده.','No clients yet.');
  }
  root.addEventListener('click',e=>{
    const b=e.target.closest('button[data-filter],button[data-jump]');
    if(!b)return;
    filter=b.dataset.jump||b.dataset.filter;
    if(b.dataset.jump){
      el('search').value='';
      el('sort').value=filter==='high'?'ratio':filter==='soon'?'days':'use';
    }
    table();
    if(b.dataset.jump)el('list').scrollIntoView({behavior:'smooth',block:'start'});
  });
  el('search').oninput=table;el('sort').onchange=table;
  el('reset').onclick=()=>{filter='all';el('search').value='';el('sort').value='use';table()};
  return {render,update(ok){failed=!ok;if(ok)loaded=true;render()}};
})();

function switchPage(id){
  $m('page-settings').parentElement.classList.toggle('kp-open',id==='settings');
  $m('page-traffic').parentElement.classList.toggle('ua-open',id==='traffic');
  if(id==='inbounds'&&!kiWatching)kiRefresh();
  document.querySelectorAll('.page').forEach(p=>p.classList.remove('active'));
  const target=$m('page-'+id);
  if(target)target.classList.add('active');
  if(id==='traffic')userAnalytics.render();
  $m('page-nodes').parentElement.classList.toggle('kn-open',id==='nodes');
  if(id==='nodes')knView.draw();
  ksUI.sync();
  krMetersSync();
  document.querySelectorAll('.nav-item').forEach(n=>n.classList.toggle('active',n.dataset.page===id));
}

function toast(msg,err=false){
  const t=$m('toast');
  t.textContent=msg;
  t.className='toast'+(err?' err':'')+' show';
  clearTimeout(t._hide);
  t._hide=setTimeout(()=>t.classList.remove('show'),3000);
}

function fmtB(b){
  if(!b||b===0)return'0 B';
  return b>=1073741824?(b/1073741824).toFixed(2)+' GB':
         b>=1048576?(b/1048576).toFixed(2)+' MB':(b/1024).toFixed(1)+' KB';
}
function fmtLim(b){
  if(!b||b===0)return'∞';
  const g=b/1073741824;
  return(g%1===0?g.toFixed(0):g.toFixed(1))+' GB';
}
function fmtExp(ea){
  if(!ea||ea===0)return'∞';
  const d=new Date(ea)-new Date();
  if(d<=0)return'Expired';
  const days=Math.floor(d/86400000);
  if(days>0)return days+'d';
  const hours=Math.floor(d/3600000);
  if(hours>0)return hours+'h';
  return Math.floor(d/60000)+'m';
}

function setFilter(filter,el){
  cf=filter;
  document.querySelectorAll('.chip').forEach(c=>c.classList.remove('active'));
  if(el)el.classList.add('active');
  filterLinks();
}

function filterLinks(){
  const q=($m('srch')?.value||'').toLowerCase();
  let r=allLinks;
  if(cf==='active')r=r.filter(l=>l.active);
  else if(cf==='off')r=r.filter(l=>!l.active);
  if(q)r=r.filter(l=>l.label.toLowerCase().includes(q)||l.uuid.toLowerCase().includes(q));
  renderLinks(r);
}

function processAlerts(){
  const alertsList=$m('alerts-list');
  const alertsBox=$m('alerts-box');
  alertsList.innerHTML='';
  let alertCount=0;

  allLinks.forEach(l=>{
    const u=l.used_bytes||0;
    const lim=l.limit_bytes||0;
    const pct=lim>0?(u/lim)*100:0;
    if(lim>0&&pct>=90){
      alertCount++;
      alertsList.innerHTML+=`<div class="alert-item"><span style="font-weight:600">🔴 '${esc(l.label)}' near limit:</span><span>${pct.toFixed(1)}% Used</span></div>`;
    }
    if(l.expires_at){
      const diff=new Date(l.expires_at)-new Date();
      const days=diff/86400000;
      if(days>0&&days<=3){
        alertCount++;
        alertsList.innerHTML+=`<div class="alert-item"><span style="font-weight:600">🟡 '${esc(l.label)}' expiring soon:</span><span>${days.toFixed(1)} Days</span></div>`;
      }
    }
  });
  alertsBox.style.display=alertCount>0?'block':'none';

}

// A single responsive card grid, shared by mobile and desktop.
function kiIcon(key){
  const d={usage:'M2 13h5l4-10 4 17 3-7h4',ips:'M12 2l8 4.8v9.5L12 22l-8-5.7V6.8z M8 12l3 3 5-6',clock:'M12 3a9 9 0 1 0 .01 0M12 7v6l4 2',copy:'M8 8h13v13H8zM16 5V3H3v13h2',sub:'M9 15l6-6M13 5l1-1a4.4 4.4 0 1 1 6 6l-3 3a4.4 4.4 0 0 1-6 .2M11 19l-1 1a4.4 4.4 0 1 1-6-6l3-3a4.4 4.4 0 0 1 6-.2',edit:'M4 16L17 3l4 4-13 13H4zM14 6l4 4M14 20h7',qr:'M3 3h6v6H3zM15 3h6v6h-6zM3 15h6v6H3zM14 14h3v3h4M14 20h1M21 21h-2M21 13v1',more:'M5 12h.4M12 12h.4M19 12h.4',del:'M3 6h18M9 6V3h6v3M6 6l1 15h10l1-15M10 10v7m4-7v7'}[key];
  return `<svg aria-hidden="true" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="${key==='more'?3:1.75}" stroke-linecap="square" stroke-linejoin="miter"><path d="${d}"/></svg>`;
}
let kiWatching=false,kiTicket=0,kiPoll,kiHide;
function kiBusy(on){
  const b=$m('ki-refresh');b.disabled=on;b.setAttribute('aria-busy',String(on));
}
function kiNote(fa,en,warn=false){
  const e=$m('ki-sync-status');e.dataset.fa=fa;e.dataset.en=en;
  e.textContent=kiText(fa,en);e.classList.toggle('warn',warn);
}
async function kiRefresh(start=false){
  if(start&&kiWatching)return;
  const ticket=++kiTicket;clearTimeout(kiPoll);
  if(start){
    clearTimeout(kiHide);kiWatching=true;kiBusy(true);
    kiNote('در حال بررسی نودها…','Checking nodes…');
  }
  const controller=new AbortController(),timer=setTimeout(()=>controller.abort(),15000);
  try{
    const r=await fetch('/api/inbounds/refresh',{method:start?'POST':'GET',cache:'no-store',signal:controller.signal,headers:{'X-Karasu-Action':'refresh'}});
    if(ticket!==kiTicket)return;
    if(r.status===401){kiWatching=false;showLogin();return}
    if(!r.ok)throw Error();
    const d=await r.json();
    if(ticket!==kiTicket)return;
    if(d.status==='running'){
      clearTimeout(kiHide);
      kiWatching=true;kiBusy(true);
      const n=d.synced+d.failed+d.skipped;
      if(d.total)kiNote(`همگام‌سازی با نودها: ${n} از ${d.total}`,`Syncing with nodes: ${n} of ${d.total}`);
      else kiNote('در حال بررسی نودها…','Checking nodes…');
      kiPoll=setTimeout(()=>kiRefresh(),1200);return;
    }
    if(!kiWatching)return;
    if(d.status!=='done')throw Error();
    kiWatching=false;
    if(!d.users)kiNote('اینباندی برای به‌روزرسانی وجود ندارد.','No inbounds to update.',true);
    else if(!d.nodes)kiNote('ابتدا یک نود فعال اضافه کنید.','Add an enabled node first.',true);
    else if(d.failed||d.skipped){
      const slots=d.failed_slots.join(', ');
      const fa=`${d.synced} از ${d.total} ارسال موفق بود.`+
        (d.skipped?` ${d.skipped} مورد به‌دلیل حذف اینباند رد شد.`:'')+
        (d.failed?` اتصال نود ${slots} را بررسی کنید و دوباره بزنید.`:'');
      const en=`${d.synced} of ${d.total} synced.`+
        (d.skipped?` ${d.skipped} skipped after deletion.`:'')+
        (d.failed?` Check node(s) ${slots} and retry.`:'');
      kiNote(fa,en,true);
    }else kiNote(`${d.users} اینباند با ${d.nodes} نود همگام شد. با تازه‌سازی ساب، کانفیگ‌ها دریافت می‌شوند.`,`${d.users} inbounds synced with ${d.nodes} nodes. Refresh subscriptions to receive the configs.`);
    loadLinks();clearTimeout(kiHide);kiHide=setTimeout(()=>kiNote('',''),d.failed?30000:10000);
  }catch(e){
    if(ticket!==kiTicket)return;
    if(kiWatching)kiNote('نتیجه دریافت نشد. اتصال را بررسی کنید و دوباره بزنید.','Could not confirm the result. Check the connection and retry.',true);
    kiWatching=false;
  }finally{clearTimeout(timer);if(ticket===kiTicket)kiBusy(kiWatching)}
}
function ipPick(el){
  el.closest('.ip-field').querySelectorAll('[data-cap]').forEach(b=>b.setAttribute('aria-pressed',String(el.validity.valid&&Number(el.value)===Number(b.dataset.cap))));
}
document.querySelectorAll('.ip-field input#nc,.ip-field input#ec').forEach(el=>{
  el.addEventListener('input',()=>ipPick(el));
  el.closest('.ip-field').querySelectorAll('[data-cap]').forEach(b=>b.addEventListener('click',()=>{el.value=b.dataset.cap;el.dispatchEvent(new Event('input',{bubbles:true}))}));
  ipPick(el);
});
function kiText(fa,en){return lang==='fa'?fa:en}
function kiExpires(value){
  if(!value)return kiText('بدون انقضا','No expiry');
  const ms=Date.parse(value)-Date.now();if(!Number.isFinite(ms))return '–';
  if(ms<=0)return kiText('منقضی','Expired');
  const [unit,label]=ms>=86400000?[86400000,kiText('روز','d')]:ms>=3600000?[3600000,kiText('ساعت','h')]:[60000,kiText('دقیقه','min')];
  return Math.ceil(ms/unit).toLocaleString(lang==='fa'?'fa-IR':'en-US')+' '+label;
}
function kiDismiss(focus=false){
  const open=document.querySelector('#dcards .ki-more[aria-expanded=true]');if(!open)return;
  open.setAttribute('aria-expanded','false');open.nextElementSibling.hidden=true;if(focus)open.focus();
}
function renderLinks(links){
  const grid=$m('dcards'),empty=$m('lempty');
  $m('ki-count').textContent=allLinks.length.toLocaleString(lang==='fa'?'fa-IR':'en-US');
  empty.style.display=links.length?'none':'block';empty.textContent=empty.getAttribute('data-'+lang);
  const ord=new Map(allLinks.map((item,i)=>[item.uuid,allLinks.length-i]));
  const previous=new Map(Array.from(grid.children,e=>[e.dataset.uid,e]));
  links.forEach((l,idx)=>{
    const uid=l.uuid,used=l.used_bytes||0,limit=l.limit_bytes||0,current=l.active_ips,max=l.max_connections||0;
    const ipState=current==null?'':max&&current>=max?'ki-alert':max&&current>0&&current===max-1?'ip-warn':'ip-ok';
    const pct=limit?Math.min(100,100*used/limit):0;
    const level=!limit?'free':pct>=85?'high':pct>=60?'warn':'low';
    const status=l.active?kiText('فعال','Active'):kiText('غیرفعال','Off');
    const name=esc(String(l.label).replaceAll('&','&amp;'));
    let card=previous.get(uid);previous.delete(uid);
    if(!card){card=document.createElement('article');card.className='d-card ki-card';card.dataset.uid=uid}
    if(grid.children[idx]!==card)grid.insertBefore(card,grid.children[idx]||null);
    const action=(k,label)=>`<button type="button" class="ki-action ki-${k}" data-ki="${k}">${kiIcon(k)}${label}</button>`;
    const content=`<div class="ki-head"><div class="ki-identity"><span class="ki-index" dir="ltr">#${ord.get(uid)}</span><bdi class="ki-name" dir="auto" title="${name}">${name}</bdi><span class="ki-proto" dir="ltr">${protoBadge(l.variants)}</span></div>
      <div class="ki-switch"><span>${status}</span><button type="button" role="switch" aria-checked="${!!l.active}" aria-label="${kiText('فعال‌سازی','Enable')} ${name}" class="toggle ${l.active?'on':''}" data-ki="toggle"></button></div></div>
      <div class="ki-line"><span class="ki-label">${kiIcon('usage')}${kiText('مصرف','Used')}</span><bdi class="ki-num" dir="ltr">${krSize(used)} <small>/ ${limit?krSize(limit):'∞'}</small></bdi></div>
      <div class="ki-bar" data-level="${level}" title="${limit?pct.toFixed(1)+'%':kiText('نامحدود','Unlimited')}"><i style="width:${pct}%"></i></div>
      <div class="ki-info"><div class="ki-cell"><span class="ki-label">${kiIcon('ips')}${kiText('آی‌پی آنلاین','Online IPs')}</span><b dir="ltr" class="${ipState}" title="${current==null?kiText('آمار در دسترس نیست','Activity unavailable'):kiText('آی‌پی‌های دارای ترافیک در ۳۰ ثانیهٔ اخیر / سقف تنظیم‌شده','IPs with traffic in the last 30 seconds / configured limit')}">${current==null?'—':Number(current)} / ${max||'∞'}</b></div>
      <div class="ki-cell"><span class="ki-label">${kiIcon('clock')}${kiText('انقضا','Expiry')}</span><b class="${l.expires_at&&Date.parse(l.expires_at)<=Date.now()?'ki-alert':''}">${kiExpires(l.expires_at)}</b></div></div>`;
    // Keep action buttons and any open menu mounted during periodic stats updates.
    if(!card.lastElementChild){
      card.innerHTML=`<div class="ki-data"></div><div class="ki-actions"></div>`;
    }
    if(card._data!==content){
      const focused=!!document.activeElement&&document.activeElement===card.querySelector('.toggle');
      card.firstElementChild.innerHTML=content;card._data=content;
      kaName(card.querySelector('.ki-name'),String(l.label));
      const toggle=card.querySelector('.toggle');toggle.dataset.uid=uid;
      if(focused)toggle.focus({preventScroll:true});
    }
    if(card.lang!==lang){
      card.lang=lang;card.lastElementChild.innerHTML=action('copy',tr('copy'))+action('sub',tr('sub'))+action('qr','QR')+action('edit',tr('edit'))+
        `<button type="button" data-ki="more" class="ki-action ki-more" aria-label="${kiText('گزینه‌های بیشتر','More options')}" aria-expanded="false">${kiIcon('more')}</button><div class="ki-pop" hidden>${action('del',kiText('حذف اینباند','Delete inbound'))}</div>`;
    }
  });
  previous.forEach(el=>el.remove());processAlerts();
}
$m('dcards').addEventListener('click',event=>{
  const btn=event.target.closest('[data-ki]');if(!btn)return;
  const uid=btn.closest('.ki-card').dataset.uid,l=allLinks.find(x=>x.uuid===uid);if(!l)return;
  const expanded=btn.getAttribute('aria-expanded')==='true';kiDismiss();
  switch(btn.dataset.ki){
    case 'more':if(!expanded){btn.setAttribute('aria-expanded','true');btn.nextElementSibling.hidden=false}break;
    case 'toggle':togLink(btn);break;
    case 'copy':cpLink((l.vless_links||[]).join('\n'));break;
    case 'sub':cpSub(uid);break;
    case 'qr':showQR((l.vless_links||[])[0]||'');break;
    case 'edit':showEditMo(uid);break;
    case 'del':btn.parentElement.previousElementSibling.focus();delLink(uid);break;
  }
});
document.addEventListener('click',e=>{if(!e.target.closest('#dcards [data-ki]'))kiDismiss()});
document.addEventListener('keydown',e=>{if(e.key==='Escape')kiDismiss(true)});
document.addEventListener('focusin',e=>{if(!e.target.closest('.ki-actions:has(.ki-more[aria-expanded=true])'))kiDismiss()});

async function togLink(el){
  const uid=el.dataset.uid;
  const l=allLinks.find(x=>x.uuid===uid);
  if(!l)return;
  const na=!l.active;
  try{
    const r=await fetch('/api/links/'+uid,{method:'PATCH',headers:{'Content-Type':'application/json'},body:JSON.stringify({active:na})});
    if(!r.ok)throw new Error();
    l.active=na;filterLinks();loadStats();
  }catch(e){toast('Failed to toggle',true)}
}

// The prefix is stored as Unicode in the API and drawn from local SVGs in the UI.
const kaModal=$m('mo-add');
const kaFlags=Array.from(kaModal.querySelectorAll('[data-flag]'));
const kaPlans=kaModal.querySelectorAll('[data-plan]');
const kaLimits=['nv','nd','nc'].map($m);
let kaFlag='';
function kaName(el,label){
  el.textContent='';
  const b=kaFlags.find(btn=>label.startsWith(btn.dataset.flag));
  if(b){
    const svg=b.querySelector('svg').cloneNode(true);
    el.append(svg);
    label=label.slice(b.dataset.flag.length).trimStart();
  }
  el.append(document.createTextNode(label));
}
function kaLabel(){
  return (kaFlag?kaFlag+' ':'')+($m('nl').value.trim()||'New Link');
}
function kaTab(advanced){
  $m('general').hidden=advanced;
  $m('more').hidden=!advanced;
  $m('basic').setAttribute('aria-pressed',String(!advanced));
  $m('tech').setAttribute('aria-pressed',String(advanced));
  kaModal.querySelector('main').scrollTop=0;
}
function kaUpdate(){
  const vals=kaLimits.map(el=>Number(el.value));
  const unit=$m('nu').value;
  const units=[unit==='GB'?kiText('گیگ','GB'):kiText('مگ','MB'),kiText('روز','days'),kiText('آی‌پی','IP')];
  kaPlans.forEach(btn=>btn.setAttribute('aria-pressed',String(
    kaLimits.every(el=>el.validity.valid)&&kaLimits.some(el=>el.value!=='')&&
    vals.join(',')===btn.dataset.plan&&(unit==='GB'||!vals[0]))));
  kaFlags.forEach(btn=>{
    btn.title=btn.getAttribute('data-title-'+lang);
    btn.setAttribute('aria-label',btn.title);
    btn.setAttribute('aria-pressed',String(btn.dataset.flag===kaFlag));
  });
  const prefix=$m('ka-prefix');
  prefix.hidden=!kaFlag;
  prefix.title=kiText('حذف پرچم','Remove flag');
  prefix.setAttribute('aria-label',prefix.title);
  kaName(prefix,kaFlag);
  kaName($m('nickname'),kaLabel());
  ['traffic','duration','limit'].forEach((id,i)=>{
    $m(id).textContent=!kaLimits[i].validity.valid?'—':vals[i]?
      vals[i].toLocaleString(lang==='fa'?'fa-IR':'en-US',{maximumFractionDigits:10})+' '+units[i]:
      kiText('نامحدود','Unlimited');
  });
  $m('modes').textContent=[$m('n_vless_enabled').checked?'VLESS':'',
    $m('n_trojan_enabled').checked?'Trojan':'',
    $m('n_external_enabled').checked&&$m('n_external_config').value.trim()?'External':''].filter(Boolean).join(' + ')||'—';
  $m('close').setAttribute('aria-label',kiText('بستن','Close'));
}
function showAddMo(){
  kaModal.classList.add('show');
  kaTab(false);kaUpdate();
  $m('nl').focus({preventScroll:true});
}
function kaClose(){kaModal.classList.remove('show')}
$m('close').onclick=$m('cancel').onclick=kaClose;
$m('basic').onclick=()=>kaTab(false);
$m('tech').onclick=()=>kaTab(true);
kaModal.addEventListener('keydown',e=>{if(e.key==='Escape')kaClose()});
kaFlags.forEach(btn=>btn.onclick=()=>{
  kaFlag=kaFlag===btn.dataset.flag?'':btn.dataset.flag;
  kaUpdate();$m('nl').focus({preventScroll:true});
});
$m('ka-prefix').onclick=()=>{kaFlag='';kaUpdate();$m('nl').focus()};
$m('nl').addEventListener('input',e=>{
  const b=kaFlags.find(btn=>e.target.value.startsWith(btn.dataset.flag));
  if(b){kaFlag=b.dataset.flag;e.target.value=e.target.value.slice(kaFlag.length).trimStart()}
});
kaPlans.forEach(btn=>btn.onclick=()=>{
  const values=btn.dataset.plan.split(',');
  kaLimits.forEach((el,i)=>el.value=values[i]);
  $m('nu').value='GB';ipPick($m('nc'));kaUpdate();
});
for(const proto of ['vless','trojan']){
  $m('n_'+proto+'_enabled').onchange=()=>toggleVariantBox('n',proto);
}
kaModal.addEventListener('input',kaUpdate);
kaModal.addEventListener('change',kaUpdate);
$m('ka-create').onclick=async function(){
  if(this.disabled)return;
  this.disabled=true;
  try{await createLink()}finally{this.disabled=false}
};


// وقتی transport یک بلاک (vless یا trojan) عوض شد، ALPN همون بلاک رو به پیش‌فرضش ببر
const ALPN_DEFAULTS={
  'vless-ws':'http/1.1','vless-xhttp-packet-up':'h2,http/1.1','vless-xhttp-stream-up':'h2,http/1.1',
  'trojan-ws':'http/1.1','trojan-xhttp-packet-up':'h2,http/1.1','trojan-xhttp-stream-up':'h2,http/1.1',
};
function syncAlpnDefault(auth,transportId,alpnId){
  const key=auth+'-'+$m(transportId).value;
  $m(alpnId).value=ALPN_DEFAULTS[key]||'http/1.1';
}
    function toggleExternalBox(prefix) {{
        const cb = document.getElementById(prefix + '_external_enabled');
        const box = document.getElementById(prefix + '_external_box');
        if(cb && box) box.style.display = cb.checked ? '' : 'none';
    }}
function toggleVariantBox(prefix,auth){
  $m(prefix+'_'+auth+'_box').style.display=$m(prefix+'_'+auth+'_enabled').checked?'':'none';
}
function readVariantFields(prefix,auth){
  return {
    [auth+'_enabled']: $m(prefix+'_'+auth+'_enabled').checked,
    [auth+'_transport']: $m(prefix+'_'+auth+'_transport').value,
    [auth+'_fingerprint']: $m(prefix+'_'+auth+'_fp').value,
    [auth+'_alpn']: $m(prefix+'_'+auth+'_alpn').value,
  };
}
function fillVariantFields(prefix,auth,variant){
  $m(prefix+'_'+auth+'_enabled').checked=!!(variant&&variant.enabled);
  $m(prefix+'_'+auth+'_transport').value=(variant&&variant.transport)||'ws';
  $m(prefix+'_'+auth+'_fp').value=(variant&&variant.fingerprint)||'chrome';
  $m(prefix+'_'+auth+'_alpn').value=(variant&&variant.alpn)||ALPN_DEFAULTS[auth+'-ws'];
  toggleVariantBox(prefix,auth);
}

async function createLink(){
  const label=kaLabel();
  if(Array.from(label).length>60){kaTab(false);toast(kiText('نام با پرچم حداکثر ۶۰ نویسه است','Maximum 60 characters including flag'),true);return}
  for(const id of ['nv','nd','nc']){
    if(!$m(id).checkValidity()){kaTab(false);$m(id).reportValidity();return}
  }
  if(!label){toast('نام الزامی است',true);return}
  if(!$m('n_vless_enabled').checked && !$m('n_trojan_enabled').checked){kaTab(false);toast(kiText('حداقل یک پروتکل انتخاب کن','Select at least one protocol'),true);return}
  const v=parseFloat($m('nv').value)||0;
  if(!$m('nc').reportValidity())return;
  const mc=Number($m('nc').value);
  const days=parseInt($m('nd').value)||0;
  const extEnabled=$m('n_external_enabled')?.checked;
  const extConfig=extEnabled ? ($m('n_external_config')?.value||'').trim() : '';
  if(extConfig && !/^(vless|trojan):\/\//.test(extConfig)){kaTab(true);toast(kiText('کانفیگ خارجی نامعتبر است','Invalid external config'),true);return}
  const body=Object.assign({label,limit_value:v,limit_unit:$m('nu').value,max_connections:mc,days_valid:days,external_config:extConfig},readVariantFields('n','vless'),readVariantFields('n','trojan'));
  try{
    const r=await fetch('/api/links',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(body)});
    if(!r.ok)throw new Error();
    toast('Created');
    kaFlag='';$m('nu').value='GB';$m('nl').value='';$m('nv').value='';$m('nc').value='';ipPick($m('nc'));$m('nd').value='';
    $m('n_external_enabled').checked=false;
    $m('n_external_config').value='';
    $m('n_external_box').style.display='none';
    $m('mo-add').classList.remove('show');
    await loadLinks();await loadStats();
  }catch(e){toast('Error creating link',true)}
}

let kiInitial=null;
function kiNameError(message=''){
  $m('en2').setAttribute('aria-invalid',String(!!message));
  $m('ki-name-error').textContent=message;
  $m('ki-count-name').textContent=Array.from($m('en2').value.trim()).length+' / 60';
  if(message)$m('en2').focus();
}
$m('en2').addEventListener('input',()=>kiNameError());
$m('en2').addEventListener('keydown',e=>{if(e.key==='Enter'&&!e.isComposing){e.preventDefault();saveEdit()}});
function kiFields(){
  return {label:$m('en2').value.trim(),limit_value:parseFloat($m('el').value)||0,
    max_connections:Number($m('ec').value),
    external_config:$m('e_external_enabled').checked?$m('e_external_config').value.trim():'',
    ...readVariantFields('e','vless'),...readVariantFields('e','trojan')};
}
function showEditMo(uid){
  const l=allLinks.find(x=>x.uuid===uid);if(!l)return;
  $m('eu').value=uid;$m('en2').value=l.label;kiNameError();
  $m('el').value=l.limit_bytes>0?(l.limit_bytes/1073741824):'';
  $m('ec').value=l.max_connections>0?l.max_connections:'';ipPick($m('ec'));$m('ed').value='';
  $m('e_external_enabled').checked=!!l.external_config;
  $m('e_external_config').value=l.external_config||'';toggleExternalBox('e');
  const variants=l.variants||{};
  fillVariantFields('e','vless',variants.vless);fillVariantFields('e','trojan',variants.trojan);
  kiInitial=kiFields();
  $m('et').textContent=kiText('ویرایش اینباند','Edit inbound');
  const modal=$m('mo-edit');modal.classList.add('show');modal.querySelector('.mo-box').scrollTop=0;
  if(matchMedia('(pointer:fine)').matches)$m('en2').focus({preventScroll:true});
}
async function saveEdit(){
  const uid=$m('eu').value,save=$m('ki-save'),modal=$m('mo-edit');
  if(!kiInitial||save.disabled||!$m('ec').reportValidity())return;
  const current=kiFields(),label=current.label;
  if(!label)return kiNameError(kiText('نام اینباند را وارد کن.','Enter a name.'));
  if(Array.from(label).length>60)return kiNameError(kiText('نام باید حداکثر ۶۰ نویسه باشد.','Use up to 60 characters.'));
  if(!current.vless_enabled&&!current.trojan_enabled){toast(kiText('حداقل یک پروتکل را فعال کن.','Choose a protocol.'),true);return}
  const body={};
  for(const [key,value] of Object.entries(current))if(value!==kiInitial[key])body[key]=value;
  if('limit_value' in body)body.limit_unit='GB';
  const days=parseInt($m('ed').value,10)||0;if(days>0)body.days_valid=days;
  if(body.external_config&&!/^(vless|trojan):\/\//.test(body.external_config)){toast(kiText('کانفیگ خارجی نامعتبر است','Invalid external config'),true);return}
  if(!Object.keys(body).length){modal.classList.remove('show');return}
  save.disabled=true;
  try{
    const r=await fetch('/api/links/'+uid,{method:'PATCH',headers:{'Content-Type':'application/json'},body:JSON.stringify(body)});
    if(!r.ok){
      if(r.status===409)return kiNameError(kiText('این نام قبلاً استفاده شده، نام دیگری انتخاب کن.','This name is taken.'));
      if(r.status===400&&(await r.json().catch(()=>({}))).detail==='invalid_label')return kiNameError(kiText('از حروف، عدد، فاصله، پرچم یا نقطه، خط تیره و زیرخط استفاده کن.','Use letters, digits, spaces, flags, dots, dashes or underscores.'));
      throw Error();
    }
    if($m('eu').value===uid)modal.classList.remove('show');
    if(body.label&&$m('srch').value&&!label.toLowerCase().includes($m('srch').value.toLowerCase()))$m('srch').value='';
    await loadLinks();toast(kiText('تغییرات ذخیره شد','Changes saved'));
  }catch(e){toast(kiText('ذخیره انجام نشد. دوباره تلاش کن.','Could not save changes.'),true)}finally{save.disabled=false}
}

async function resetTraf(){
  const uid=$m('eu').value;
  if(!confirm('Reset traffic for this inbound?'))return;
  try{
    const r=await fetch('/api/links/'+uid,{method:'PATCH',headers:{'Content-Type':'application/json'},body:JSON.stringify({reset_usage:true})});
    if(!r.ok)throw new Error();
    const d=await r.json(),p=d.pending_slots||[];toast(p.length?kiText('ریست در انتظار اتصال نودها ','Pending reset on slots ')+p.join(', '):kiText('مصرف ریست شد','Traffic reset'),p.length>0);await loadLinks();
  }catch(e){toast('Error resetting',true)}
}

async function delLink(uid){
  const entry=allLinks.find(l=>l.uuid===uid);if(!entry)return;
  if(!confirm(kiText(`اینباند «${entry.label}» حذف شود؟ این کار قابل بازگشت نیست.`,`Delete “${entry.label}”? This cannot be undone.`)))return;
  try{
    const r=await fetch('/api/links/'+uid,{method:'DELETE'});
    if(!r.ok)throw new Error();
    toast(kiText('اینباند حذف شد','Deleted'));await loadLinks();await loadStats();
  }catch(e){toast('Error deleting',true)}
}

function cpLink(txt){
  if(!txt){toast('No link to copy',true);return}
        navigator.clipboard.writeText(txt).then(()=>toast('کپی شد!')).catch(()=>toast('کپی نشد',true));
}

async function cpSub(uid){
  try{
    await navigator.clipboard.writeText('https://'+location.host+'/sub/'+uid);
    toast('Sub URL copied!');
  }catch(e){toast('Failed to copy',true)}
}

function showQR(txt){
  if(!txt){toast('No QR data',true);return}
  $m('qr-img').src='https://api.qrserver.com/v1/create-qr-code/?size=280x280&data='+encodeURIComponent(txt);
  $m('mo-qr').classList.add('show');
}

function dlQR(){
  const a=document.createElement('a');
  a.href=$m('qr-img').src;a.download='エムエムディー-qr.png';a.click();
}

async function loadSettings(){
  $m('ks-save').disabled=true;
  try{
    const r=await fetch('/api/settings');
    if(r.ok){const d=await r.json();
      if(!isAuthenticated)return;
      $m('ks-notify').checked=!!d.notify_connections;
      $m('ks-save').disabled=false;
      $m('ks-load').textContent='';
      $m('tg-token').value=d.telegram_token||'';
      $m('tg-admin-id').value=d.telegram_admin_id||'';
    }
  }catch(e){}finally{
    if($m('ks-save').disabled)$m('ks-load').textContent=kiText('دریافت تنظیمات انجام نشد','Settings unavailable');
  }
}

async function saveSettings(){
 const b=$m('ks-save');if(b.disabled)return;
 b.disabled=true;ksUI.cover();
 try{
   const body={telegram_token:$m('tg-token').value.trim(),telegram_admin_id:$m('tg-admin-id').value.trim(),notify_connections:$m('ks-notify').checked};
   const r=await fetch('/api/settings',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(body)});
   if(!r.ok)throw Error();
   toast(kiText('تنظیمات تلگرام ذخیره شد','Telegram settings saved'));ksUI.poll()
 }catch(e){toast(kiText('ذخیره انجام نشد','Save failed'),true)}
 finally{b.disabled=!isAuthenticated}
}

// ── Node Management ─────────────────────────────────────────────────────

const knView=(()=>{
 const places=__NODE_COUNTRIES__;
 const flags=__NODE_IMAGES__;
 const get=id=>$m('kn-'+id),txt=kiText;
 const eu=new Set('gb nl fi de pl fr es se ch it at be'.split(' '));
 let snapshot=null,centered=false;
 get('raven').src=document.querySelector('link[rel=icon]').href;
 const has=code=>Object.prototype.hasOwnProperty.call(places,code);
 function flag(code){
   return has(code)?'<img alt="'+code.toUpperCase()+'" src="data:image/png;base64,'+flags[code]+'">':'';
 }
 const country=c=>has(c)?txt(places[c].fa,places[c].name):'—';
 const xy=c=>{const {lon,lat}=places[c];return [560+3.05*lon*(1-.22*(lat/90)**2),243-lat*2.5]};
 const state=n=>!n.address?'free':n.enabled===0?'disabled':['online','offline','error'].includes(n.status)?n.status:'unknown';
 const hue=k=>({online:'green',offline:'red',error:'red',unknown:'idle',disabled:'sub',free:'sub'})[k]||'purple';
 const paint=k=>'--hue:var(--kn-'+hue(k)+');--wash:'+({green:'#69e1bf14',red:'#ff839b13',purple:'#c29bff18',idle:'#f5ae7015',sub:'#aaaaaa06'})[hue(k)];
 const safe=x=>esc(String(x).replace(/&/g,'&amp;'));
 function ms(n){
   if(state(n)!=='online')return '—';
   try{const v=JSON.parse(n.last_stats_json||'{}').response_ms;return Number.isFinite(v)?v+' ms':'—'}catch{return '—'}
 }
 function card(n){
   const i=n.slot,k=state(n),c=n.country_code;
   const label={online:txt('متصل','Online'),offline:txt('قطع','Offline'),error:txt('خطا','Error'),unknown:txt('نامشخص','Unknown'),disabled:txt('غیرفعال','Disabled')}[k];
   const free=k==='free',name=free?country(c):n.name||country(c);
   return `<article tabindex="-1" id="kn-slot-${i}" class="kn-card ${free?'kn-free':''}" style="${paint(k)}">
    <div class="kn-row"><div class="kn-who">${flag(c)}<div><b dir="auto" title="${safe(name)}">${safe(name)}</b>
    <span class="kn-code" dir="ltr">#${String(i).padStart(2,'0')} · ${has(c)?c.toUpperCase():'—'}</span></div></div>
    ${free?`<button onclick="showAddNodeMo(${i})">＋ ${txt('افزودن نود','Add node')}</button>`:`<span class="kn-state">${label}</span><span dir="ltr" class="kn-time">${ms(n)}</span>`}</div>
    ${free?'':`<div class="kn-address" dir="ltr" title="${safe(n.address)}">${safe(n.address)}</div>
    <div class="kn-actions"><button onclick="showAddNodeMo(${i},true)">${tr('edit')}</button><button onclick="testNode(${i})">${txt('تست','Test')}</button><button onclick="removeNode(${i})">${tr('del')}</button></div>`}
   </article>`;
 }
 function map(nodes){
   const home=snapshot.panel_country;
   const isMaster=snapshot.panel_role==='master'&&has(home);
   const list=nodes.filter(n=>has(n.country_code));
   const europe=list.filter(n=>eu.has(n.country_code));
   const hub=isMaster?xy(home):null,arcs=[],pins=[],boxes=[];
   const mint='#69ffd2',violet='#cba6ff',red='#ff93a5';
   function color(n){return state(n)==='online'?mint:['offline','error'].includes(state(n))?red:'#ffc37c'}
   function route(x,y,k,code){
     if(!hub||home===code)return;
     const [a,b]=hub,L=Math.hypot(a-x,b-y);
     if(L<3)return;
     const cx=(a+x)/2,cy=Math.max(3,Math.min(405,(b+y)/2+(y>b+36&&x<a?-1:1)*-Math.min(146,L*.4)));
     const col=k==='online'?(x<a?mint:violet):k==='unknown'?'#ffcb87':red;
     const path='M'+a+' '+b+' Q'+cx+' '+cy+' '+x+' '+y;
     arcs.push(`<path d="${path}" stroke="${col}" stroke-width="5" stroke-opacity=".18" filter="url(#kn-blur)"/><path d="${path}" stroke="${col}" opacity=".84" stroke-width="1.55" ${k==='online'?'':'stroke-dasharray="4 5"'}/>`);
     if(k==='online'&&L>55)arcs.push(`<circle cx="${(a+2*cx+x)/4}" cy="${(b+2*cy+y)/4}" r="2.1" fill="white"/>`);
   }
   const spots=list.map(n=>xy(n.country_code));
   if(hub)spots.push(hub);
   function pin(x,y,t,c,slot,w=32,small=false){
     let u,v;
     for(const [dx,dy] of [[11,-11],[-w-11,-11],[-w/2,-34],[-w/2,13],[12,12],[-w-12,12],[12,-33],[-w-12,-33]]){
       u=Math.max(3,Math.min(1117-w,x+dx));v=Math.max(3,Math.min(396,y+dy));
       if(!boxes.some(([p,q,r])=>u<p+r+3&&p<u+w+3&&v<q+23&&q<v+23)&&!spots.some(([p,q])=>p>u-6&&p<u+w+6&&q>v-6&&q<v+26))break;
     }
     boxes.push([u,v,w]);
     return `<g ${slot?'class="kn-spot" tabindex="0" role="button" data-slot="'+slot+'"':''}><circle cx="${x}" cy="${y}" r="${small?7:14}" fill="${c}" opacity=".17"/><circle cx="${x}" cy="${y}" r="${small?5:9}" fill="#0d0b18" stroke="${c}"/><circle cx="${x}" cy="${y}" r="${small?3:4.5}" fill="${c}"/><rect x="${u}" y="${v}" width="${w}" height="20" rx="6" fill="#091317" stroke="${c}" stroke-opacity=".7"/><text x="${u+w/2}" y="${v+14}" font-family="Arial" font-weight="bold" font-size="11" fill="${c}" text-anchor="middle">${t}</text></g>`;
   }
   if(hub)pins.push(pin(...hub,'MASTER · '+home.toUpperCase(),violet,0,92));
   const grouped=europe.length>=3;
   for(const n of list){
     const code=n.country_code,[x,y]=xy(code);
     if(grouped&&eu.has(code))continue;
     route(x,y,['unknown','disabled'].includes(state(n))?'unknown':state(n),code);
     pins.push(pin(x+(home===code&&hub?18:0),y,code.toUpperCase(),color(n),n.slot));
   }
   let inset='';
   if(grouped){
     const x=hub&&eu.has(home)?495:577,y=116;
     const ok=europe.some(n=>state(n)==='online');
     const k=ok?'online':europe.some(n=>state(n)==='unknown')?'unknown':'offline';
     if(hub&&eu.has(home))arcs.push(`<path d="M${hub[0]} ${hub[1]} L${x} ${y}" stroke="${violet}" stroke-dasharray="3 4"/>`);
     else route(x,y,k,'eu');
     pins.push(pin(x,y,'EU × '+europe.length,ok?mint:k==='unknown'?'#ffc37c':red,0,62));
     inset='<rect x="10" y="199" width="268" height="213" rx="14" fill="#0d161d" stroke="#395056"/><clipPath id="kn-cut"><rect x="11" y="200" width="266" height="211" rx="13"/></clipPath><g clip-path="url(#kn-cut)"><g transform="translate(146 302) scale(2.12 2.05) translate(-587 -111)"><use href="#kn-earth" fill="#285355" stroke="#81cfbb" stroke-width=".3"/></g></g><text x="24" y="219" font-size="11" letter-spacing="2" font-family="Arial" fill="#b2f6dc">EUROPE</text>';
     const tags={gb:[23,259],fi:[238,218],se:[142,213],nl:[94,242],be:[28,307],fr:[55,340],es:[65,382],it:[149,383],ch:[110,354],at:[187,346],pl:[234,282],de:[157,261]};
     let marks='';
     for(const n of europe){
       const code=n.country_code,[a,b]=xy(code),u=146+2.12*(a-587),v=302+2.05*(b-111),[p,q]=tags[code],c=color(n);
       inset+=`<line x1="${u}" y1="${v}" x2="${p+14}" y2="${q+9}" stroke="${c}" opacity=".7"/>`;
       marks+=`<g class="kn-spot" role="button" tabindex="0" data-slot="${n.slot}"><circle cx="${u}" cy="${v}" fill="${c}" stroke="#111122" stroke-width="1.5" r="4.5"/><rect x="${p}" y="${q}" width="28" height="18" rx="5" fill="#091317" stroke="${c}" stroke-opacity=".65"/><text x="${p+14}" y="${q+13}" font-size="11" font-family="Arial" fill="${c}" text-anchor="middle">${code.toUpperCase()}</text></g>`;
     }
     inset+=marks;
   }
   get('routes').setAttribute('fill','none');
   get('routes').innerHTML=arcs.join('');
   get('points').innerHTML=pins.join('');
   get('zoom').innerHTML=inset;
   const wrap=get('world').parentElement;
   if(!centered&&wrap.clientWidth){wrap.scrollLeft=(wrap.scrollWidth-wrap.clientWidth)/2;centered=true}
 }
 function zoomLabel(){
   const large=get('world').parentElement.classList.contains('kn-large');
   get('toggle').textContent=large?txt('نمای کامل','Fit map'):txt('بزرگ‌نمایی نقشه','Zoom in');
   get('toggle').setAttribute('aria-pressed',String(large));
 }
 get('toggle').onclick=()=>{
   const wrap=get('world').parentElement;
   wrap.classList.toggle('kn-large');wrap.scrollLeft=(wrap.scrollWidth-wrap.clientWidth)/2;
   zoomLabel();
 };
 function draw(){
   zoomLabel();
   if(!snapshot)return;
   const all=snapshot.nodes.filter(n=>Number.isInteger(n.slot)&&n.slot>0);
   const full=all.filter(n=>n.address),free=all.filter(n=>!n.address);
   const online=full.filter(n=>state(n)==='online').length;
   const down=full.filter(n=>['offline','error'].includes(state(n))).length;
   const other=full.length-online-down;
   const num=v=>v.toLocaleString(lang==='fa'?'fa-IR':'en-US');
   const master=snapshot.panel_role==='master';
   get('caption').textContent=(master?txt('مستر','Master'):txt('پنل محلی','Local panel'))+' · '+country(snapshot.panel_country);
   const totals=[['total',txt('کل جایگاه‌ها','Slots'),snapshot.max_slots],['online',txt('متصل','Online'),online],['offline',txt('قطع یا خطا','Offline / error'),down],['free',txt('خالی','Empty'),free.length]];
   get('stats').innerHTML=totals.map(([k,t,v])=>`<div style="${paint(k)}"><span class="kn-label">${t}</span><b>${num(v)}</b></div>`).join('');
   get('legend').textContent=txt('موقعیت تقریبی کشورها · زمان پاسخ آخرین تست','Approximate locations · last test response time')+(other?' · '+num(other)+txt(' نامشخص یا غیرفعال',' unknown or disabled'):'');
   $m('nodes-list').innerHTML=full.map(card).join('');
   const opened=get('empty').querySelector('details');
   get('empty').innerHTML=free.length?`<details ${(!full.length||free.length<=3||(opened&&opened.open))?'open':''}><summary>${txt('جایگاه‌های خالی','Empty slots')} (${num(free.length)}) · ${txt('افزودن نود','Add node')}</summary><div class="kn-grid">${free.map(card).join('')}</div></details>`:'';
   map(full);
 }
 function jump(e){
   const g=e.target.closest('[data-slot]');if(!g)return;
   const dest=get('slot-'+g.dataset.slot);if(dest){dest.focus({preventScroll:true});dest.scrollIntoView({block:'center',behavior:'smooth'})}
 }
 get('world').addEventListener('click',jump);
 get('world').addEventListener('keydown',e=>{if(e.key==='Enter')jump(e)});
 return {update(d){snapshot=d;get('note').textContent='';draw()},draw,flag,countries:places,
   error(){get('note').textContent=txt('دریافت وضعیت نودها انجام نشد.','Could not refresh node status.')}};
})();

let knLoadTicket=0;
async function loadNodes(){
  const ticket=++knLoadTicket;
  try{
    const r = await fetch('/api/nodes');
    if(ticket!==knLoadTicket)return;
    if(!r.ok){
      knView.error();
      return;
    }
    const d = await r.json();
    if(ticket!==knLoadTicket)return;
    knView.update(d);
    
    // آپدیت badge
    const usedCount = (d.nodes || []).filter(n => n.address).length;
    const badge = $m('nodes-badge');
    if(badge){
      if(usedCount > 0){
        badge.style.display = '';
        badge.textContent = usedCount + '/' + d.max_slots;
      }else{
        badge.style.display = 'none';
      }
    }
  }catch(e){
    if(ticket===knLoadTicket)knView.error();
  }
}

async function showAddNodeMo(slot, isEdit){
  // لود کردن اطلاعات اسلات
  try{
    const r = await fetch('/api/nodes');
    if(!r.ok) throw new Error('Failed to load');
    const d = await r.json();
    const node = (d.nodes || []).find(n => n.slot === slot);
    if(!node) throw new Error('Slot not found');
    
    // تنظیم مودال
    $m('node-slot').value = slot;
    $m('mo-node-title').textContent = isEdit 
      ? (lang === 'fa' ? `ویرایش نود اسلات ${slot}` : `Edit node slot ${slot}`)
      : (lang === 'fa' ? `افزودن نود به اسلات ${slot}` : `Add node to slot ${slot}`);
    
    // نمایش اطلاعات اسلات
    $m('node-slot-info').innerHTML = `
      <div style="font-size:32px;margin-bottom:4px">${knView.flag(node.country_code)}</div>
      <div style="font-weight:700">${esc(node.name)}</div>
      <div style="font-size:11px;color:var(--text3);margin-top:2px">${lang === 'fa' ? 'اسلات' : 'Slot'} #${slot}</div>
    `;
    
    // پر کردن فیلدها
    $m('node-name').value = node.address ? node.name : '';
    $m('node-address').value = node.address || '';
    $m('node-token').value = '';
    
    // مخفی کردن نتیجه تست
    $m('node-test-result').style.display = 'none';
    
    // نمایش مودال
    $m('mo-node').classList.add('show');
  }catch(e){
    toast(e.message || 'Error', true);
  }
}

async function saveNode(){
  const slot = parseInt($m('node-slot').value);
  const name = $m('node-name').value.trim();
  const address = $m('node-address').value.trim();
  const token = $m('node-token').value.trim();
  
  if(!name){
    toast(lang === 'fa' ? 'نام نود الزامی است' : 'Node name is required', true);
    return;
  }
  if(!address){
    toast(lang === 'fa' ? 'آدرس پنل الزامی است' : 'Panel address is required', true);
    return;
  }
  if(!token){
    toast(lang === 'fa' ? 'توکن API الزامی است' : 'API token is required', true);
    return;
  }
  
  $m('node-save-btn').disabled = true;
  $m('node-save-btn').textContent = lang === 'fa' ? 'در حال ذخیره...' : 'Saving...';
  
  try{
    const r = await fetch('/api/nodes', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({
        slot: slot,
        name: name,
        address: address,
        api_token: token,
      })
    });
    
    if(!r.ok){
      const err = await r.json().catch(() => ({}));
      throw new Error(err.detail || 'Error');
    }
    
    const d = await r.json();
    
    // نمایش نتیجه تست
    const test = d.test || {};
    const resultEl = $m('node-test-result');
    resultEl.style.display = '';
    
    if(test.ok){
      resultEl.style.background = 'var(--green-dim)';
      resultEl.style.color = 'var(--green)';
      resultEl.style.border = '1px solid rgba(74,222,128,0.3)';
      resultEl.textContent = `✅ ${lang === 'fa' ? 'اتصال موفق!' : 'Connected!'}`;
    }else{
      resultEl.style.background = 'var(--red-dim)';
      resultEl.style.color = 'var(--red)';
      resultEl.style.border = '1px solid rgba(248,113,113,0.3)';
      resultEl.textContent = `❌ ${test.message || (lang === 'fa' ? 'اتصال ناموفق' : 'Connection failed')}`;
    }
    
    // آپدیت لیست
    await loadNodes();
    
    // بستن مودال بعد از ۱ ثانیه
    setTimeout(() => {
      $m('mo-node').classList.remove('show');
    }, 1200);
    
    if(test.ok){
      toast(lang === 'fa' ? '✅ نود با موفقیت اضافه شد' : '✅ Node added successfully');
    }else{
      toast(lang === 'fa' ? '⚠️ نود ذخیره شد ولی اتصال برقرار نشد' : '⚠️ Node saved but connection failed', true);
    }
    
  }catch(e){
    toast(e.message || 'Error', true);
  }finally{
    $m('node-save-btn').disabled = false;
    $m('node-save-btn').textContent = lang === 'fa' ? 'ذخیره' : 'Save';
  }
}

async function testNode(slot){
  try{
    toast(lang === 'fa' ? 'در حال تست...' : 'Testing...');
    const r = await fetch(`/api/nodes/${slot}/test`, {method: 'POST'});
    if(!r.ok) throw new Error('Test failed');
    const d = await r.json();
    
    if(d.ok){
      toast(`✅ ${d.message || 'OK'}`);
    }else{
      toast(`❌ ${d.message || 'Failed'}`, true);
    }
    
    // آپدیت لیست
    await loadNodes();
  }catch(e){
    toast(e.message || 'Error', true);
  }
}

async function testAllNodes(){
  try{
    $m('kn-test').disabled=true;
    toast(lang === 'fa' ? 'در حال تست همه نودها...' : 'Testing all nodes...');
    const r = await fetch('/api/nodes/test-all', {method: 'POST'});
    if(!r.ok) throw new Error('Test failed');
    const d = await r.json();
    
    const online = (d.results || []).filter(x => x.ok).length;
    const total = (d.results || []).length;
    
    toast(`✅ ${online}/${total} ${lang === 'fa' ? 'نود آنلاین' : 'nodes online'}`);
    await loadNodes();
  }catch(e){
    toast(e.message || 'Error', true);
  } finally { $m('kn-test').disabled=false; }
}

async function removeNode(slot){
  if(!confirm(lang === 'fa' ? 'حذف این نود؟' : 'Remove this node?')) return;
  
  try{
    const r = await fetch(`/api/nodes/${slot}`, {method: 'DELETE'});
    if(!r.ok) throw new Error('Delete failed');
    toast(lang === 'fa' ? '✅ نود حذف شد' : '✅ Node removed');
    await loadNodes();
  }catch(e){
    toast(e.message || 'Error', true);
  }
}

// وقتی کاربر روی صفحه Nodes کلیک می‌کنه
const originalSwitchPage = switchPage;
switchPage = function(id){
  originalSwitchPage(id);
  if(id === 'nodes'){
    loadNodes();
  }
};

// ── Panel Role & Node Settings ─────────────────────────────────────────
const kpRoot=$m('page-settings'),kpField=k=>$m('prole-'+k);
$m('kp-logo').src=document.querySelector('link[rel=icon]').href;
for(const [code,info] of Object.entries(knView.countries)){
  kpField('country').add(new Option(info.name,code));
}
kpField('country').remove(0);
let kpSaved='';
function kpSnapshot(){
 return JSON.stringify(Array.from(kpRoot.querySelectorAll('input:not([readonly]),select'),e=>e.type==='radio'?e.checked:e.value));
}
function kpPending(){
 $m('kp-pending').hidden=!kpSaved||kpSaved===kpSnapshot();
}
function kpRefresh(){
 const node=kpField('slave').checked;
 kpField('token-section').style.display=node?'':'none';
 kpRoot.querySelectorAll('.kp-role label').forEach(el=>el.classList.toggle('chosen',el.querySelector('input').checked));
 $m('kp-flag').innerHTML=knView.flag(kpField('country').value);
 kpPending();
}
function kpRecord(role,snapshot){
 kpSaved=snapshot;
 kpField('status').textContent=role==='slave'?'Node':'Master';
 kpRefresh();
}
kpRoot.addEventListener('input',kpPending);
kpRoot.addEventListener('change',kpRefresh);
async function loadPanelRole(){
 kpField('save-btn').disabled=true;
 try{
  const r=await fetch('/api/panel/role');
  if(!r.ok)throw Error();
  const d=await r.json();
  kpField(d.panel_role==='slave'?'slave':'master').checked=true;
  kpField('name').value=d.panel_name||'';
  kpField('country').value=d.panel_country||'nl';
  kpField('token').value=d.my_api_token||'';
  kpField('slot').value=d.panel_slot||1;
  kpField('master-url').value=d.master_url||'';
  kpField('master-token').value=d.master_token||'';
  kpRecord(d.panel_role,kpSnapshot());
  kpField('save-btn').disabled=false;
 }catch(e){kpField('status').textContent=kiText('خطا در دریافت','Load failed')}
}

async function savePanelRole(){
  const submitted=kpSnapshot();
  const role = document.querySelector('input[name="panel_role"]:checked')?.value || 'master';
  const name = $m('prole-name').value.trim();
  const country = $m('prole-country').value;
  const slot = parseInt($m('prole-slot')?.value || '1');
  const masterUrl = ($m('prole-master-url')?.value || '').trim();
  const masterToken = ($m('prole-master-token')?.value || '').trim();
  
  if(!name){
    toast('نام پنل الزامی است', true);
    return;
  }
  if(!country){
    toast('کشور را انتخاب کنید', true);
    return;
  }
  
  $m('prole-save-btn').disabled = true;
  
  try{
    const r = await fetch('/api/panel/role', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({
        panel_role: role,
        panel_name: name,
        panel_country: country,
        panel_slot: slot,
        master_url: masterUrl,
        master_token: masterToken,
      })
    });
    
    if(!r.ok){
      const err = await r.json().catch(() => ({}));
      throw new Error(err.detail || 'Error');
    }
    
    const d = await r.json();
    loadNodes();
    toast(`✅ ذخیره شد: ${d.panel_flag} ${d.panel_name} (${role})`);
    
    kpRecord(role,submitted);
    
  }catch(e){
    toast(e.message || 'خطا در ذخیره', true);
  }finally{
    $m('prole-save-btn').disabled = false;
  }
}

function copyPanelToken(){
  const tok = $m('prole-token').value;
  if(!tok){
    toast('توکن موجود نیست', true);
    return;
  }
  navigator.clipboard.writeText(tok).then(() => {
    toast('✅ توکن کپی شد!');
  }).catch(() => {
    const ta = document.createElement('textarea');
    ta.value = tok;
    ta.style.position = 'fixed';
    ta.style.left = '-9999px';
    document.body.appendChild(ta);
    ta.select();
    document.execCommand('copy');
    document.body.removeChild(ta);
    toast('✅ توکن کپی شد!');
  });
}

async function regeneratePanelToken(){
  if(!confirm('⚠️ توکن فعلی بی‌اعتبار می‌شه!\n\nاگه این پنل نود هست و مستر بهش وصله، باید توکن جدید رو توی مستر وارد کنی.\n\nادامه؟')) return;
  
  try{
    const r = await fetch('/api/panel/regenerate-token', {method: 'POST'});
    if(!r.ok) throw new Error('Error');
    const d = await r.json();
    
    $m('prole-token').value = d.my_api_token;
    toast('✅ توکن جدید تولید شد!');
    
  }catch(e){
    toast('خطا در تولید توکن', true);
  }
}

// A lightweight refresh for rings only. A failed read is never displayed as 0%.
let krMeterTimer, krMeterExpiry, krMeterFetch, krMeterSample=null;
function krMetersVisible(){return isAuthenticated&&!document.hidden&&$m('page-dashboard').classList.contains('active')}
function krShowMeters(data){
  const trm=(fa,en)=>lang==='fa'?fa:en;
  const scope=s=>s==='cgroup'?trm('کانتینر','Container'):trm('میزبان پنل','Panel host');
  for(const id of ['cpu','mem']){
    const isCPU=id==='cpu',value=isCPU?data?.cpu_percent:data?.memory_percent;
    const valid=Number.isFinite(value)&&value>=0&&value<=100;
    const number=$m(id+'-v'),arc=$m(id+'-circle'),box=arc.closest('.circle-stat');
    const color=!valid?'var(--text3)':value>80?'#f87171':isCPU?(value>50?'#fbbf24':'#4ade80'):(value>50?'#f59e0b':'#fbbf24');
    const text=valid?value.toFixed(1).replace(/\.0$/,'')+'%':'—';
    number.textContent=text;number.style.color=arc.style.color=arc.style.stroke=color;
    arc.style.opacity=valid&&value>0?'1':'0';
    arc.style.strokeDashoffset=String(100-(valid?value:0));
    const name=isCPU?'CPU':'RAM';
    let desc=trm('هنوز دادهٔ تازه‌ای در دسترس نیست','No fresh reading yet');
    if(valid){
      desc=scope(isCPU?data.cpu_scope:data.memory_scope);
      if(isCPU)desc+=` · ${data.cpu_cores} vCPU · ${trm('میانگین','Average')} ${data.cpu_seconds} s`;
      else desc+=` · ${krSize(data.memory_used)} / ${krSize(data.memory_total)} · `+(data.memory_scope==='cgroup'?trm('شامل کش','Includes cache'):trm('کل منهای حافظهٔ در دسترس','Total minus available'));
    }
    box.setAttribute('aria-label',name+' '+text+' · '+desc);
    box.querySelector('.kr-reading').textContent=desc;
  }
}
function krMetersStop(){
  clearInterval(krMeterTimer);clearTimeout(krMeterExpiry);krMeterTimer=null;
  krMeterFetch?.abort();krMeterFetch=null;krMeterSample=null;krShowMeters(null);
}
async function krMeterPoll(){
  if(!krMetersVisible()||krMeterFetch)return;
  const ctrl=new AbortController();krMeterFetch=ctrl;
  const started=performance.now(),timer=setTimeout(()=>ctrl.abort(),4200);
  try{
    const r=await fetch('/api/dashboard/resources',{cache:'no-store',signal:ctrl.signal});
    if(krMeterFetch!==ctrl)return;
    if(r.status===401){showLogin();return}
    if(!r.ok)throw Error();
    const fresh=await r.json();
    if(krMeterFetch!==ctrl||!krMetersVisible())return;
    if(!Number.isFinite(fresh.sample_age)||fresh.sample_age+(performance.now()-started)/1000>6)throw Error();
    clearTimeout(krMeterExpiry);krMeterSample=fresh;krShowMeters(fresh);
    krMeterExpiry=setTimeout(()=>{krMeterSample=null;krShowMeters(null)},6000-1000*fresh.sample_age-(performance.now()-started));
  }catch(e){if(krMeterFetch===ctrl){krMeterSample=null;krShowMeters(null)}}
  finally{clearTimeout(timer);if(krMeterFetch===ctrl)krMeterFetch=null}
}
function krMetersSync(){
  krMetersStop();
  if(krMetersVisible()){krMeterPoll();krMeterTimer=setInterval(krMeterPoll,2000)}
}
document.addEventListener('visibilitychange',krMetersSync);
window.addEventListener('pagehide',krMetersStop);
window.addEventListener('pageshow',e=>{if(e.persisted)krMetersSync()});
window.addEventListener('offline',krMetersStop);
window.addEventListener('online',krMetersSync);

async function activityFetch(url){
  const controller=new AbortController(),timeout=setTimeout(()=>controller.abort(),8500);
  try{return await fetch(url,{cache:'no-store',signal:controller.signal})}
  finally{clearTimeout(timeout)}
}
async function loadStats(){
  const request=++krRequest;
  try{
    const r=await activityFetch('/stats?window_hours='+krHours);
    if(r.status===401){showLogin();return}
    if(!r.ok)throw Error();
    const result=await r.json();if(request!==krRequest)return;
    sData=result;
    const svLinks=$m('sv-links');if(svLinks)svLinks.textContent=sData.links_count||0;
    const svUp=$m('sv-uptime');if(svUp)svUp.textContent=sData.uptime||'-';
    const svOnline=$m('sv-online');if(svOnline)svOnline.textContent=sData.online_users??'—';
    const nb=$m('nb');if(nb)nb.textContent=sData.links_count||0;
    
// ═══════════════════════════════════════════════════════════
    if($m('t-tr'))$m('t-tr').textContent=krSize((sData.total_traffic_mb||0)*1048576);
    if($m('t-rq'))$m('t-rq').textContent=(sData.total_requests||0).toLocaleString();

    updChart();
  }catch(e){if(request===krRequest){
    const online=$m('sv-online');if(online)online.textContent='—';
    krMessage(krText('به‌روزرسانی آمار انجام نشد','Stats unavailable'))
  }}
}

let kiLoadId=0;
async function loadLinks(){
  const ticket=++kiLoadId;
  try{
    const r=await activityFetch('/api/links');
    if(r.status===401){showLogin();return}
    if(!r.ok)throw new Error();
    const d=await r.json();
    if(ticket!==kiLoadId)return;
    allLinks=d.links||[];userAnalytics.update(true);filterLinks();
  }catch(e){if(ticket===kiLoadId){
    for(const l of allLinks)l.active_ips=null;userAnalytics.update(false);
    filterLinks();
  }}
}

async function chgPw(){
  const cur=$m('cpw').value;const nw=$m('npw').value;
  if(!cur||!nw){toast('Fill all fields',true);return}
  if(nw.length<4){toast('Password must be at least 4 characters',true);return}
  try{
    const r=await fetch('/api/change-password',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({current_password:cur,new_password:nw})});
    if(!r.ok){const d=await r.json().catch(()=>({}));throw new Error(d.detail||'Error')}
    toast(kiText('رمز تغییر کرد','Password updated'));$m('cpw').value='';$m('npw').value='';$m('ks-repeat').value='';ksUI.cover();ksUI.strength();
  }catch(e){toast(e.message,true)}
}

let krHours=24, krRequest=0;
const krText=(fa,en)=>lang==='fa'?fa:en;
function krSize(n, precision=2){
  if(!Number.isFinite(n))return '–';
  const i=Math.min(5,Math.floor(Math.log(Math.max(1,n))/Math.log(1024)));
  return Number((n/1024**i).toFixed(i?precision:0))+' '+['B','KB','MB','GB','TB','PB'][i];
}
function krMessage(text){
  $m('kr-empty').hidden=!text;$m('kr-empty').firstElementChild.textContent=text||'';
}
document.querySelectorAll('.kr-tabs button').forEach(b=>b.addEventListener('click',()=>{
  krHours=Number(b.dataset.hours);
  document.querySelectorAll('.kr-tabs button').forEach(k=>k.setAttribute('aria-pressed',String(k===b)));
  if(tChart){tChart.data.labels=[];tChart.data.datasets.forEach(d=>d.data=[]);tChart.tooltip?.setActiveElements([], {x:0,y:0});tChart.update('none')}
  krMessage('…');loadStats();
}));
function krTime(minute,withDay){
  const date=new Date((minute+210)*60000), two=n=>String(n).padStart(2,'0');
  const time=two(date.getUTCHours())+':'+two(date.getUTCMinutes());
  return withDay?two(date.getUTCMonth()+1)+'/'+two(date.getUTCDate())+' '+time:time;
}
function krDataset(borderColor){
  return {borderColor,data:[],fill:true,cubicInterpolationMode:'monotone',pointRadius:0,pointHoverRadius:4,
    pointHoverBorderWidth:2,borderWidth:2.2,backgroundColor:({chart, dataset})=>{
      const area=chart.chartArea;if(!area)return 'transparent';
      const grad=chart.ctx.createLinearGradient(0,area.top,0,area.bottom);
      grad.addColorStop(0,dataset.borderColor+'4d');grad.addColorStop(.6,dataset.borderColor+'15');grad.addColorStop(1,dataset.borderColor+'00');return grad;
    }};
}
function initChart(){
  const ctx=$m('tc');if(!ctx||tChart||typeof Chart==='undefined')return;
  tChart=new Chart(ctx,{
    type:'line',data:{labels:[],datasets:[krDataset('#28e5ac'),krDataset('#ba8bff')]},
    options:{responsive:true,maintainAspectRatio:false,animation:false,interaction:{mode:'index',intersect:false},
      plugins:{legend:{display:false},tooltip:{padding:12,cornerRadius:10,boxWidth:8,boxHeight:8,bodySpacing:6,
        bodyFont:{family:'Vazirmatn, sans-serif',size:12},callbacks:{
          title:items=>{const w=sData.dashboard;if(!items.length||!w||w.hours!==krHours)return '';
            const a=w.start+items[0].dataIndex*w.step;
            return krTime(a,true)+' – '+krTime(a+w.step,false)+'  (Tehran)'},
          label:p=>` ${p.dataset.label}: ${krSize(p.raw,3)} · ${p.raw.toLocaleString('en-US')} B`
        }}},
      scales:{x:{grid:{display:false},ticks:{maxRotation:0,autoSkip:true,maxTicksLimit:8,font:{size:10}}},
        y:{beginAtZero:true,grid:{color:'#88889b20'},border:{display:false},ticks:{maxTicksLimit:6,font:{size:10},callback:v=>krSize(v,1)}}}
    }
  });
  updChartColors();
}

function updChartColors(){
  if(!tChart)return;
  const light=theme==='light',shade=light?'#565e73':'#a4a4b5';
  tChart.data.datasets.forEach((d,i)=>{
    d.borderColor=d.pointBackgroundColor=i?(light?'#7740c6':'#ba8bff'):(light?'#008462':'#28e5ac');
  });
  tChart.options.scales.x.ticks.color=tChart.options.scales.y.ticks.color=shade;
  tChart.options.scales.y.grid.color=light?'#4646701c':'#b3b2c516';
  tChart.options.plugins.tooltip.rtl=lang==='fa';
  tChart.update('none');
}
function updChart(){
  const w=sData.dashboard;if(!w||w.hours!==krHours)return;
  $m('kr-today').textContent=krSize(w.today);
  if(!tChart){krMessage(krText('نمودار بارگذاری نشد','Chart unavailable'));return}
  const empty=!w.points.some(([d,u])=>d||u);
  krMessage(empty?krText('در این بازه ترافیکی ثبت نشده','No traffic recorded in this period'):'');
  const names=[krText('دانلود','Download'),krText('آپلود','Upload')];
  tChart.data.labels=w.points.map((_,i)=>krTime(w.start+i*w.step,krHours===168));
  tChart.data.datasets.forEach((d,i)=>{d.label=names[i];d.data=w.points.map(row=>row[i])});
  tChart.options.scales.x.ticks.maxTicksLimit=innerWidth<640?(krHours===168?3:5):(krHours===168?7:10);
  tChart.options.scales.y.suggestedMax=empty?1048576:undefined;
  tChart.update('none');
}

async function loadAddrs(){
  try{
    const r=await fetch('/api/addresses');
    if(!r.ok)throw new Error();
    const d=await r.json();allAddrs=d.addresses||[];selectedHost=d.config_domain||'';renderAddrs();
  }catch(e){}
}

function renderAddrs(){
  const el=$m('addr-list');
  if(!el)return;
  if(!allAddrs||!allAddrs.length){el.innerHTML='<div style="color:var(--text3);font-size:12px">No addresses added</div>';return}
  const info=selectedHost?'<div style="margin:0 0 12px;line-height:1.9;color:#48d9ae;overflow-wrap:anywhere">دامنه فعال <b dir="ltr">'+esc(selectedHost)+'</b> · سایر آدرس‌ها تا برداشتن تیک در ساب نمایش داده نمی‌شوند.</div>':'';
  el.innerHTML=info+allAddrs.map((a,i)=>`<div style="display:flex;gap:10px;flex-wrap:wrap;overflow-wrap:anywhere;align-items:center;justify-content:space-between;padding:12px 14px;background:var(--surface3);border:1px solid var(--border);border-radius:10px;margin-bottom:8px">
    <div style="display:flex;align-items:center;gap:10px">
      <span style="color:var(--gold);font-size:16px">🌐</span>
      <div><div style="font-size:14px;font-weight:600">${esc(a)}</div><div style="font-size:11px;color:var(--text3);margin-top:2px">Address #${i+1}</div></div>
    </div>
    ${isPersonalHost(a)?`<label style="display:flex;gap:6px;align-items:center;cursor:pointer;font-size:12px;color:${a===selectedHost?'#50dfb2':'var(--text2)'}"><input aria-label="دامنه شخصی" type="checkbox" style="width:17px;height:17px;accent-color:#41dcb1" ${a===selectedHost?'checked':''} onchange="chooseDomain(this,${i})">دامنه شخصی</label>`:''}
    <button class="act-btn act-del" onclick="delAddr(${i})">${tr('del')}</button>
  </div>`).join('');
}

function isPersonalHost(a){
  const parts=a.trim().replace(/\.+$/,'').split('.');
  return parts.length>1&&!/^\d+$/.test(parts[parts.length-1])&&parts.every(p=>/^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$/i.test(p));
}
async function updateDomain(address,add=false){
 const r=await fetch('/api/addresses/personal',{method:'PUT',headers:{'Content-Type':'application/json','X-Karasu-Action':'domain'},body:JSON.stringify({address,add})});
 if(!r.ok){const d=await r.json();throw Error(d.detail||'ذخیره نشد')}
 await Promise.all([loadAddrs(),loadLinks()]);
 toast(address?'دامنه شخصی فعال شد':'تنظیمات عادی برگشت');
}
async function chooseDomain(box,i){
 const target=box.checked?allAddrs[i]:'';
 box.disabled=true;
 try{await updateDomain(target)}catch(e){toast(e.message,true);await loadAddrs()}
}
function showAddAddrMo(){$m('use-personal').checked=false;$m('na').value='';$m('mo-addr').classList.add('show')}

// ── Notifications ────────────────────────────────────────────────────────
const NOTIF_ICONS = {update:'🔔',quota:'⚠️',expiry:'⏰',info:'ℹ️'};

async function loadNotifs(){
  try{
    const r=await fetch('/api/notifications');
    if(r.status===401)return;
    if(!r.ok)return;
    const d=await r.json();
    renderNotifs(d.notifications||[]);
  }catch(e){}
}

function renderNotifs(notifs){
  const el=$m('notif-list');
  if(!el)return;
  if(!notifs||!notifs.length){
    el.innerHTML='<div class="empty" style="padding:32px">'+(lang==='fa'?'هیچ اعلانی وجود ندارد':'No notifications')+'</div>';
    return;
  }
  el.innerHTML=notifs.map(n=>{
    const icon=NOTIF_ICONS[n.type]||'ℹ️';
    const cls=n.seen?'':'unseen';
    const time=new Date(n.created_at).toLocaleString();
    const linkHtml=n.link?`<a href="${esc(n.link)}" target="_blank" class="notif-link">${tr('gh')} ↗</a>`:'';
    return `<div class="notif-item ${cls}" onclick="markSeen(${n.id})">
      <div class="notif-icon ${n.type}">${icon}</div>
      <div class="notif-body">
        <div class="notif-title">${esc(n.title)}</div>
        <div class="notif-msg">${esc(n.message)}</div>
        <div class="notif-time">${time}</div>
        ${linkHtml}
      </div>
      ${n.seen?'':'<div class="notif-dot"></div>'}
    </div>`;
  }).join('');
}

async function markSeen(id){
  await fetch('/api/notifications/'+id+'/seen',{method:'POST'});
  await loadNotifs();
  await updateNotifBadge();
}

async function markAllSeen(){
  await fetch('/api/notifications/seen-all',{method:'POST'});
  await loadNotifs();
  await updateNotifBadge();
}

async function clearNotifs(){
  if(!confirm(lang==='fa'?'حذف همه اعلانات؟':'Clear all notifications?'))return;
  await fetch('/api/notifications',{method:'DELETE'});
  await loadNotifs();
  await updateNotifBadge();
}

async function updateNotifBadge(){
  try{
    const r=await fetch('/api/notifications/count');
    if(!r.ok)return;
    const d=await r.json();
    const badge=$m('notif-badge');
    if(badge){
      if(d.count>0){badge.style.display='';badge.textContent=d.count}
      else{badge.style.display='none'}
    }
  }catch(e){}
}

async function addAddrs(){
  const lines=($m('na').value||'').trim().split('\n').map(l=>l.trim()).filter(l=>l);
  if($m('use-personal').checked){
    if(lines.length!==1||!isPersonalHost(lines[0]))return toast('فقط یک دامنه مثل panel.example.com وارد کن',true);
    try{await updateDomain(lines[0],true);$m('mo-addr').classList.remove('show')}catch(e){toast(e.message,true)}
    return;
  }
  let ok=0,fail=0;
  for(const a of lines){
    if(!/^[a-zA-Z0-9\-_. ]+$/.test(a)){fail++;continue}
    try{
      const r=await fetch('/api/addresses',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({address:a})});
      if(r.ok)ok++;else fail++;
    }catch(e){fail++}
  }
  if(ok)toast('Added '+ok);
  if(fail)toast(fail+' failed',true);
  if(ok){$m('mo-addr').classList.remove('show');await loadAddrs()}
}

async function delAddr(i){
  if(!confirm('Delete this address?'))return;
  try{
    const r=await fetch('/api/addresses/'+i,{method:'DELETE'});
    if(!r.ok)throw new Error();
    toast('Deleted');await Promise.all([loadAddrs(),loadLinks()]);
  }catch(e){toast('Error deleting',true)}
}

async function delAllAddrs(){
  if(!allAddrs||!allAddrs.length){toast('No addresses to delete',true);return}
  if(!confirm('Delete ALL clean IP addresses?'))return;
  try{
    const r=await fetch('/api/addresses',{method:'DELETE'});
    if(!r.ok)throw new Error();
    toast('All addresses deleted');await Promise.all([loadAddrs(),loadLinks()]);
  }catch(e){toast('Error deleting',true)}
}

// همه‌ی آی‌پی‌های railway_ips.txt رو یکجا (یک درخواست، بدون تاخیر
// به‌ازای هر آی‌پی) به لیست Clean IP اضافه می‌کنه.
async function importAddrs(source){
  try{
    const r=await fetch('/api/addresses/import/'+source,{method:'POST'});
    const d=await r.json().catch(()=>null);
    if(!r.ok){toast((d&&d.detail)||'Error importing',true);return}
    toast((d.added||0)+' address(es) added, '+((d.total_in_file||0)-(d.added||0))+' already existed');
    await loadAddrs();
  }catch(e){toast('Error importing',true)}
}

// Stars for login page
(function generateLoginStars(){
  const c = document.getElementById('login-stars');
  if(!c) return;
  const N = 40;
  let html = '';
  for(let i = 0; i < N; i++){
    const size = (Math.random() * 2 + 1).toFixed(1);
    const top = (Math.random() * 100).toFixed(2);
    const left = (Math.random() * 100).toFixed(2);
    const dur = (Math.random() * 3 + 2).toFixed(2);
    const delay = (Math.random() * 4).toFixed(2);
    html += `<span class="ls" style="--spark:${Number(top)<50?'118,248,201':'209,165,255'};width:${size}px;height:${size}px;top:${top}%;left:${left}%;animation-duration:${dur}s;animation-delay:${delay}s"></span>`;
  }
  c.innerHTML = html;
})();


// Panel stars
(function generatePanelStars(){
  const c = document.getElementById('panel-stars');
  if(!c) return;
  const N = 35;
  let html = '';
  for(let i = 0; i < N; i++){
    const size = (Math.random() * 2 + 1).toFixed(1);
    const top = (Math.random() * 100).toFixed(2);
    const left = (Math.random() * 100).toFixed(2);
    const dur = (Math.random() * 3 + 2.5).toFixed(2);
    const delay = (Math.random() * 5).toFixed(2);
    html += `<span class="ps" style="width:${size}px;height:${size}px;top:${top}%;left:${left}%;animation-duration:${dur}s;animation-delay:${delay}s"></span>`;
  }
  c.innerHTML = html;
})();


setTheme(theme);
setLang('fa');
checkAuth();
let statsInterval=null;
function startPolling(){
  if(statsInterval)clearInterval(statsInterval);
  statsInterval=setInterval(()=>{if(isAuthenticated){loadStats();loadLinks();updateNotifBadge()}},12000);
}
startPolling();
setInterval(()=>{
  if(isAuthenticated&&!document.hidden&&$m('page-nodes').classList.contains('active')&&!$m('kn-test').disabled)loadNodes();
},60000);
function refreshPresence(){if(isAuthenticated&&!document.hidden){loadStats();loadLinks()}}
document.addEventListener('visibilitychange',refreshPresence);
window.addEventListener('online',refreshPresence);
window.addEventListener('offline',()=>{
  if(!isAuthenticated)return;
  ++krRequest;++kiLoadId;
  const el=$m('sv-online');if(el)el.textContent='—';
  allLinks.forEach(l=>l.active_ips=null);userAnalytics.update(false);filterLinks();
});

// ── Panel update notifications (checks GitHub for new releases) ────────
const PANEL_VERSION_KEY='mmd_panel_last_version';
const PANEL_GH_NOTIFIED_KEY='mmd_panel_last_notified_gh';
let loadedPanelVersion=null;

async function checkPanelVersion(isPeriodic){
  try{
    const r=await fetch('/api/version');
    if(!r.ok)return;
    const d=await r.json();
    const serverVersion=d.version;

    // Detect that this panel instance was updated since the last time we visited
    if(!loadedPanelVersion){
      loadedPanelVersion=serverVersion;
      const lastSeen=localStorage.getItem(PANEL_VERSION_KEY);
      if(lastSeen&&lastSeen!==serverVersion){
        toast('✅ پنل با موفقیت به نسخه‌ی v'+serverVersion+' آپدیت شد');
      }
      localStorage.setItem(PANEL_VERSION_KEY,serverVersion);
    }

    // Detect that GitHub has a newer release than what's currently running
    if(d.update_available&&d.latest_github_version){
      const alreadyNotified=localStorage.getItem(PANEL_GH_NOTIFIED_KEY);
      if(alreadyNotified!==d.latest_github_version){
        toast('🚀 New version available on GitHub: '+d.latest_github_version+' - pull the latest update');
        localStorage.setItem(PANEL_GH_NOTIFIED_KEY,d.latest_github_version);
      }
    }
  }catch(e){}
}
checkPanelVersion(false);
setInterval(()=>checkPanelVersion(true),5*60*1000);
</script>
</body>
</html>"""
# Embedded artwork: Natural Earth via QGIS and rasterized Noto Color Emoji glyphs.
_NODE_IMAGES = {'us': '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', 'sg': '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', 'nl': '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', 'fi': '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', 'de': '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', 'pl': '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', 'ca': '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', 'jp': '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', 'fr': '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', 'au': 'iVBORw0KGgoAAAANSUhEUgAAADgAAAAqCAYAAADmmJiOAAAPvklEQVR42p2aeXxV1bXHv3ufc6fMCQQyEI2MEkhwQAQBaYu1KCIqQlsrorSi4vAprVYcEXCsz4/48Tnrk6cgDg+BPvqRUhAVFBX6RCmJECYJJAQMCRnuzb33nL3fH+fc5N6bm0B7Pp98zrkne1i/vdb6rbX2PgJgwYIF8pFHHhGmKW3QKAVaA1T0gdH9PJ7mIdGot/TXt1xZsKjo24yjCxYHBOB/dCEPfDMo+LeV/2g1zVCDZZ08BsHDHk9eTf8C/4+7a15oBEIAGAbYNp2XFjBDwnRgl3DeVWr4QAM61oiul9t2gYBKAWXC7Rc3eL8AjLsKMu40NUixcKFauHAhQACmXgj9f+Hx5Iy0rEiZ1oFCpQwB7Wiy6JOdjsedJa13Pl5/FpCB1r2AAgxDE422q901bSfzBjxV8+SDFxwZvf6l+m9WfPCtdcGEvXfXjTzYePiZehDHARs+4BSXcHCKGGAX9MJk8AG4vgKMKyB9KvjKQWAK01Svf/rp8MHR0A11NZGpry/9cfCWL1oIhYJANqYpEMLQtm1qnz9b+zIyyHOnM7PS8HizgHQMIyC0HRW23SYyC0rkjbOG5l6fcyC338sPVqg9VUyYcwtNU66FWZuBu2qFCBzVOnIIGvaBfy94a+Dwcdh/HA6ehOZmwHIAiXggHuibC2fkQ3kxWEPBMxZ854BnEPjdZu0alDY/u+bad7Mbm6b2GTPaP+SidH4xQ6kj1U165Qf7efm1/bK2NiSE8AnDkMLrTccX8OEBJIDfh9cbwJB+IhEJIpOrZ1/EwgnNlH/4lGbdeh2cdp2Wby3V/sGDRPjgUaGsbyT4ikAXgT4PcgEFRAGvhtIWEEEwQ6DahVAhrZUlhDC0FgFHU1Y6qCzw+cFHooZ9CgICjktoF+bQT9b9svXDD/D1LrDTpk0Tnjk3y7KK4ZQNK+Tm287hlRd28tKr1dTXt2FZUVAa2xXJRBONWNgqwshLR7BgZi5X7FgKt71KdNR4ITd9KdJGXwDA6pXVPPPst7S0pmsh0For7SjIBiwNXgEBA3SWI7wCNFo7wjt3HeeGAkcMjwJDgClASsDotGQb8c6fl0eHi0ajvP57wf/+BaoPYZ93Afr2OzFvvB4Q1Bxu4f4/fUagXz9erfgae+YcZ4r3lzF761B6h46xeOA/8T//NMqbC0uWIC+fBMCmjT+waNE2PvnsiCucmcQXOu6utQMM3SlkMrAYQQFI1z9VUlsB1AEhBN4lumRgPqMuGsTVYwNMlHsoWPUWrPkLeuBA1L33Ydx0PUiD+kabvu++DnPnOtMsW0bTNdeR+8R8eHcl9k03I+f9Hvw+tn5ykMWPfs26jT90cIBAxNGiTiLJ7ohTxQFTSf9LRbgqDmA7phENUVNZQ01lAytf15QMKeLhx/+T3z73PGLrF8ihZSjpQQB9cyVEo53rH4mQ67VQd96DWPQU0h3aAuqsNMrHD6JwUBE1B5vYW3WcuiNthC1SANEpI4IQ4PNJhgzJRQjYs6eRUMiJBokmq7tdJAGLNHgZO66MaTPL+MnPiinNCJPT3oSo3gPffAM7d6IPH4YfGxB1tdDQ4PTOzUXn5CJysiEzC/JyoW8B9CuGsgFw9kAoKgZfFm0yjepai4vPXUrLyRBCyCQhE4FLKVAqyvDhvXnzzUlopbnxpvVUVtYjpYlSKknLyQtV72hw8hX9mXnbSH7581LYuQ3eeAn+/jHs+C4hMItUEaqxEdHYmDJ4qZixmF5EURHpQ/ozpHgAnsgwh4O1StGrq1YHDMhh5MgCAAYPyqaysi5JU8nPOt5XMZ9bMJDMdcs1f1olrF3/7DAzISV4vU47207KQrq5pHQyFiGQgFQK7Cj60EH0oYOE+BjN40BGF0GSQTqZlKS2tpXdu09g2zaHapoAA6VSEVDyb2eJxXc5vXRGUwNnAXg8zv/i/KwzTwig8/IQkQgcP+68Ky5Gp6UjTjZBMAhtbTHJOowmxo8SaDSzGGDdRyPpCGx0x3/p0Zcum1SKZSs2bPjBNWu6ARavwaNAGNNoakB6PBCNoqJRNGAUFcGoUVBRASNGwPnnozxeZEYa/NebMG+eM/bixYjrfo1qbkVaUYiEobkFdu5EHjsMhw7B93uheh92bR12MHxagOIv0xR8tG6fY26miWWphLZC6BS+3DmeCWBHo6jiEuR102DGVaiB56BzsjFimnjgIWSml7b5D5Hu98fRnOQkfrLz/ahgCF59FaltwvP+wJd7oZcMUVLoI9tjY4Qa6bVzH+LS7dBmu6rV3Zpo7G5ZGiGk+2wnMqTQaK2S+qs4u7ExGTFCZ91+i5AzZ/L9CR/vvLOHfv/4gdm3VKAOHIRJlyFLe/HSoDvY/VglSwqdTEYCwm8wb/5XDO+r+cP80fCzn2JdfwPet5Zy7MYlTF9Sh2xpYMDZhZw1KI/is3IIC+mmZeKU4GLPzjokt7MwDA8lJTnU1Z0kEtFxzKo7nESGly5jhTmKy6dvYWjxi/zf+u+ZMasCWVmFHDMaOXE8iye+wNzX6jlxtBU8Zqcrm5LGpgh/vG8Dt926gdZhFZjf7cAeWsH0Z3/Fx/dnkHd2KV98vovlS7fz5wXraWsNd0m9hOgeXOKfctva5OWlc8cdI3nttcsZN+4MtA47iVpCf4Gcfu1Gcdfsv/LR2kpmXDOQteunkfPtV8jxF9E6Zy7Xid/y8L2fICLt+AKeOLNyTMzrkUjp4eVXdjBx9Ap27z6B+c4y2ufcw/B517J5ygGmzPopoPGafoQQKTRku8IngkkN2tFMe3uU228/j4kTSxkzul/HojljqI62ct++EwBcNWUQb6+cTHTjJzDp5xyb9yCX7byYFS9uwef1ohFYlo2lwEZiI51npVBK4fcH+Hr7ES4ev4KP1u7Ff/89RFesodcTD7M6dxV3zZ9AxLZB2wnaEUKTne1j1KhChgzJxjRjWqKL9jo1blNWlgtaEwpG2VV5DJBJ/uiECQkWF5zbl+Wrp2Bs3IRnxpX88MAzXLa5nC2rt2OaadjK6eAPmJgZ4EPhQWFmCrw+E9BYlo1heDl2PMyVV6/hmSe/xDPlcuyvtmP9zyqe2/0Yzz4xFiNgIoUjiJSgtUVxcSZvvDGJV16exLCyPmgddc2tazB3TNtgx446nnzycx597HPWratGawsh4g3MCRfm4P45vPTeVfi3fY2c9Sv23fsfTP6wiN1bv8M007EshWE4VcD3O47y9vEw9VyIhZdea4JUV9UDJkpplNJIKbFtzd33fcquqgZefHMy/pq9MGUyv1/+OxZ659AUSiTR8vLeDB/eG4DsnACpKwkdlwRobFvy7ntVtLW14vV6XQ3qBIIBjfjrZ7v1uaqGwjmz2HfD/Vy6ppT92yoxjHRsWyUFz4hTbpHmvgu69ZyZOKgQSAm2HWL82DP5zY0jOGtALllPPsil64toEfkIHXU2I7Smf/8s3n9/Kjk5AW69dR0bNuyPy1UTwcX8NAZGCOGaZjx7CjcXDSIObd2oG66dzY6B1/B42yVUb6/CMAIuuMQyREiBgYYYHRsCWwu0UikDtSHBVhE3LPjx5WURaWyOExzXVDUTJpTg93tYt26/K7DoJue0OxiyM8iTpLm4evC2oTfrNVUmtYwCmpDSmxRPeqrDRA91nfNsSIGQAtuycSKo0cX0YpUDSAxDJi1uZyjR2qKgIIfm5hDBYHtSLE2W2UnVjO0/Tn6kReQjEQhpuolsquQ1Fq8UgYCB1yuJRu04xksdy7TWHclxqhARayOlk+YnlkHxZqnIzg7w0Ue/IT8/nU8/rUZK09VgqnKpDbCQhlAI3Y7qGFylBBcbxDBsxowp5MIL+2AYtksUqodAnQikuwRZKd3FdJOri2AwzNG6Nvbta3TjpkoBLtFNTFv3VFt1gktP9xGNRolEmrnkkhLa2qJs2rSLjIx8tIa2tnCSyejTSMX0Kap7nVC92zZMn/Ges/mFJ8mUVYoxLAwY+4jjF+ndmKXTOT8/wDvLJ2ErybRpZ1NYmIHP6+Ohh8awdm01oZCVFKBPB8DpgNYJWrRtK4416cbSNNACWPFbXDrl5FqDYZjU1jawp/oEK1ZcTSRiIwVMmnQW8+dvoqGhOY55/x0Ap6/drsFcdUN+HXx6r3Y2T/PjKDiRQR2WC5Odlc7+A78jLy8AwJEjLQzo/wrhSNhlX/0vC3z6bVWKvqqb37GCtx2ZmmbjYp8QaG1TWJjFW29fTl5eoCNrKS7OZNXqaZSW5rqpku6GslPdFV33NEnxW7sLn9xXpdgB6urDMjUDJscpmH1TBWeemcHhmhakFEgp2Lu3ifR0g6lTh8SVPMmCdndPNZ/qZuuqJzdS3YzjvBdwT5yJptYiCPf0q4mnn76Cu+++EIAHH9zMY4+tQ4jMuKL0XyGU7vZEO8HGp2JdM5fuNn7jtg1Tx6VUAgnAx7BhfVm0aAt+v0lFRS+E8CClwLbt09xrOdU+THxZJNA6gmF4AYVtRxDCG1cWdWcJnSRj9hykO9/btsLn87N162GeemorXq9k7tzzMU0/0ah9Cm30FBt7ypos+vXLZty4QRiGYPPmampqGl3gqTTXdbEE/DGFiaa2e6/XwOOBtrYIAGlpXiKRaJedrtPTYE9s6GyxKhVm6NB+bN16KyAYM+YVqqoOJDF2KlOVbrIdjGdR3Q2bdnaORCza2qIIIRFCEAyGuwHXcz3XPRt2NbXy8kICAZO0NJPy8r6xk8ke5ohVHA539GCi8Vm0do+z0I6j23G1mE5xrBWfgutTxLPUZqwUCGGwYUMVq1btBjTr11cihHRz5p5IJrb7pJSAeRq8QN/4HE5BVENYQ1SCdsOJ3YPfiDigwgapnUNJwy2REM7Mogdtd00yvF6T3r0zsW1FU1Mr4XDEHUql+DZBARHlHF83G64GY4NFFQQ1tLuAbBdQBGhvB9EMnjawg9AedLSlAV86GH6IBkClAZngMxIPOokzLaGco2pDOweYCOceO8xM3FOJRGxqaxviQMg4P9OArR2FhIGgAEs676NhiK5x9xqiAhpcLbUDVjW074DQ55BeBTuPwKHjUN/oludddtghKwtKs6GoN/TqA5ESsAaCbwB4z4BIIXgLwStjX5bQcdQTL7xU7rOOLUosiXDCgwJsAZZw5FYCLMM9CgfsvSDWQOt/w4adbqC3gNBOCK0Bey0s+45OKVIdc8X5mNCc1lWQD+MLHOCRoZAxGMQZYBWBpwSMbBAy0eRkN5lNjES0huhRULvA3gaRv8GubVAXdL+lkQJu/gJanoctq+FwHKjpRudHNmU67ruUHj7OQcB0AccE/MT9sAfgfdXDQgTgylzQvaGlxNF2Rj74csHKBNvvfligQYTA0wrBemg9AEY1iEPw92OJQ043XJnV/wOQKzfSt9SRgwAAAABJRU5ErkJggg==', 'es': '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', 'se': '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', 'ch': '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', 'gb': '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', 'ae': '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', 'kr': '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', 'br': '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', 'tr': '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', 'il': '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', 'it': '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', 'at': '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', 'ru': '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', 'in': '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', 'hk': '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', 'ir': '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', 'be': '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'}
PANEL_HTML = (PANEL_HTML
    .replace("__NODE_COUNTRIES__", json.dumps(COUNTRIES, ensure_ascii=False))
    .replace("__NODE_IMAGES__", json.dumps(_NODE_IMAGES))
    .replace("__SLOT_OPTIONS__", "".join(
        f'<option value="{slot["slot"]}">{slot["slot"]} - {slot["country_code"].upper()} · {html.escape(slot["label"])}</option>'
        for slot in DEFAULT_SLOTS
    )))


@app.get("/login", response_class=HTMLResponse)
async def login_page(request: Request):
    return HTMLResponse(content=PANEL_HTML)

@app.get("/dashboard", response_class=HTMLResponse)
async def dashboard_page(request: Request):
    return HTMLResponse(content=PANEL_HTML)

@app.get("/kdb", response_class=HTMLResponse)
async def panel_page(request: Request):
    return HTMLResponse(content=PANEL_HTML)

# ═══════════════════════════════════════════════════════════════════════
# 🌐 NODE API — مدیریت نودها (روی مستر)
# ═══════════════════════════════════════════════════════════════════════

# Karasu 06: manual backfill. Subscriptions already read live node configs by UUID.
from copy import deepcopy
from weakref import WeakValueDictionary

_ki_writes = WeakValueDictionary()
_ki_job = None
_ki_state = {'status': 'idle'}


def _ki_lock(uid):
    # Serialize outbound edits/deletes and backfill for this UUID only.
    return _ki_writes.setdefault(uid, asyncio.Lock())


async def _ki_write(uid, fn, value):
    async with _ki_lock(uid):
        return await fn(value)


def _ki_payload(uid, link):
    return {
        'uuid': uid, 'label': link['label'], 'active': link['active'],
        'limit_bytes': link['limit_bytes'], 'used_bytes': link['used_bytes'],
        'expires_at': link.get('expires_at'), 'valid_from':link.get('valid_from') or link.get('created_at'), 'max_connections': link.get('max_connections', 0),
        'variants': deepcopy(link['variants']), 'port': link.get('port', DEFAULT_PORT),
    }


def _ki_same_node(node):
    current = get_node_by_slot(node['slot'])
    return (current and current.get('enabled', True) and current.get('address') == node['address']
            and current.get('id') == node.get('id'))


async def _ki_refresh(state):
    capacity = asyncio.Semaphore(4)

    async def worker(node, ids):
        slot = node['slot']
        remaining = len(ids)
        def fail(count):
            state['failed'] += count
            if slot not in state['failed_slots']:
                state['failed_slots'].append(slot)
        try:
            async with capacity:
                if not _ki_same_node(node) or not (await asyncio.wait_for(test_node_connection(slot), 22)).get('ok'):
                    fail(remaining)
                    return
            for uid in ids:
                async with _ki_lock(uid), capacity:
                    async with LINKS_LOCK:
                        link = LINKS.get(uid)
                        if link is None:
                            state['skipped'] += 1
                            remaining -= 1
                            continue
                        data = _ki_payload(uid, link)
                    if not _ki_same_node(node):
                        fail(remaining)
                        return
                    try:
                        ok = (await asyncio.wait_for(push_user_to_node(slot, data), 22)).get('ok')
                    except Exception:
                        ok = False
                    if ok:
                        state['synced'] += 1
                    else:
                        fail(1)
                    remaining -= 1
        except Exception:
            fail(remaining)

    try:
        async with LINKS_LOCK:
            ids = tuple(LINKS)
        nodes = [n for n in get_all_nodes() if (n.get('address') or '').strip() and n.get('enabled', True)]
        state.update(users=len(ids), nodes=len(nodes), total=len(ids)*len(nodes))
        if ids and nodes:
            await asyncio.gather(*(worker(n, ids) for n in nodes))
        state['status'] = 'done'
    except asyncio.CancelledError:
        state['status'] = 'error'
        raise
    except Exception:
        state['status'] = 'error'


@app.get('/api/inbounds/refresh')
async def ki_refresh_status(_=Depends(require_auth)):
    return JSONResponse(_ki_state, headers={'Cache-Control': 'no-store'})


@app.post('/api/inbounds/refresh')
async def ki_start_refresh(request: Request, _=Depends(require_auth)):
    global _ki_job, _ki_state
    if request.headers.get('x-karasu-action') != 'refresh':
        raise HTTPException(status_code=403, detail='Invalid action')
    if _ki_job is None or _ki_job.done():
        _ki_state = dict(status='running', users=0, nodes=0, total=0, synced=0,
                         failed=0, skipped=0, failed_slots=[])
        _ki_job = asyncio.create_task(_ki_refresh(_ki_state))
    return JSONResponse(_ki_state, status_code=202, headers={'Cache-Control': 'no-store'})


@app.get("/api/nodes")
async def api_list_nodes(_=Depends(require_auth)):
    """Return configured and empty node slots plus the local panel location."""
    nodes = get_all_nodes()
    return {
        "nodes": nodes,
        "max_slots": MAX_NODES,
        "panel_country": CONFIG.get("panel_country", "nl"),
        "panel_role": get_panel_role(),
        "used_slots": sum(1 for n in nodes if n.get("address")),
    }


@app.post("/api/nodes")
async def api_add_node(request: Request, _=Depends(require_auth)):
    """افزودن نود به یه اسلات."""
    body = await request.json()
    slot = int(body.get("slot") or 0)
    name = str(body.get("name") or "").strip()
    address = str(body.get("address") or "").strip()
    token = str(body.get("api_token") or "").strip()
    
    # اعتبارسنجی
    if slot < 1 or slot > MAX_NODES:
        raise HTTPException(status_code=400, detail=f"Slot must be between 1 and {MAX_NODES}")
    if not name:
        raise HTTPException(status_code=400, detail="Name is required")
    if not address:
        raise HTTPException(status_code=400, detail="Address is required")
    if not token:
        raise HTTPException(status_code=400, detail="API token is required")
    
    # چک کن اسلات وجود داره
    existing = get_node_by_slot(slot)
    if existing is None:
        raise HTTPException(status_code=404, detail=f"Slot {slot} not found")
    
    # ذخیره توی دیتابیس
    if existing.get("address") and _origin(existing)!=_origin({"address":address}):
        await _final_sample(existing)
    ok = update_node(slot, name, address, token)
    if not ok:
        raise HTTPException(status_code=500, detail="Failed to update node")
    
    # تست اتصال خودکار
    test_result = await test_node_connection(slot)
    
    logger.info(f"[NODE API] Node added to slot {slot}: {name}")
    
    return {
        "ok": True,
        "slot": slot,
        "name": name,
        "test": test_result,
    }


@app.delete("/api/nodes/{slot}")
async def api_remove_node(slot: int, _=Depends(require_auth)):
    """خالی کردن یه اسلات (پاک کردن اطلاعات نود)."""
    if slot < 1 or slot > MAX_NODES:
        raise HTTPException(status_code=400, detail="Invalid slot")
    
    node = get_node_by_slot(slot)
    if node is None:
        raise HTTPException(status_code=404, detail=f"Slot {slot} not found")
    
    if node.get("address"):
        await _final_sample(node)
    current=get_node_by_slot(slot)
    if not current or current.get("address")!=node.get("address"):
        raise HTTPException(409,"Slot changed while removing node")
    ok = clear_node(slot)
    if not ok:
        raise HTTPException(status_code=500, detail="Failed to clear node")
    
    logger.info(f"[NODE API] Slot {slot} cleared")
    return {"ok": True, "slot": slot}


@app.post("/api/nodes/{slot}/test")
async def api_test_node(slot: int, _=Depends(require_auth)):
    """تست اتصال با یه نود."""
    if slot < 1 or slot > MAX_NODES:
        raise HTTPException(status_code=400, detail="Invalid slot")
    
    result = await test_node_connection(slot)
    return result


@app.post("/api/nodes/test-all")
async def api_test_all_nodes(_=Depends(require_auth)):
    """تست همه‌ی نودها."""
    results = await test_all_nodes()
    return {"results": results}


# ═══════════════════════════════════════════════════════════════════════
# 🌐 NODE API — پاسخ به مستر (روی همه پنل‌ها فعاله)
# ═══════════════════════════════════════════════════════════════════════

@app.get("/api/node/handshake")
async def api_node_handshake(request: Request):
    """پاسخ به تست اتصال از مستر.
    
    این endpoint روی همه‌ی پنل‌ها فعاله.
    مستر با فرستادن توکن درخواست می‌ده و این پاسخ می‌ده.
    """
    # توکن رو از هدر بگیر
    token = request.headers.get("X-Node-Token", "")
    my_token = CONFIG.get("my_api_token", "")
    
    if not my_token:
        raise HTTPException(status_code=500, detail="This panel has no API token set")
    if token != my_token:
        logger.warning(f"[NODE] Handshake failed: invalid token from {get_request_ip(request)}")
        raise HTTPException(status_code=401, detail="Invalid token")
    
    # پاسخ با اطلاعات پنل
    async with connections_lock:
        active_conns = len(connections)
    
    return {
        "status": "ok",
        "panel_name": get_panel_name(),
        "panel_flag": get_panel_flag(),
        "panel_role": get_panel_role(),
        "version": PANEL_VERSION,
        "stats": {
            "users_count": len(LINKS),
            "active_connections": active_conns,
            "total_traffic_mb": round(stats["total_bytes"] / (1024 * 1024), 2),
            "uptime": uptime(),
        }
    }


@app.post("/api/node/receive-user")
async def api_node_receive_user(request: Request):
    """دریافت کاربر از مستر.
    
    وقتی مستر یه کاربر جدید می‌سازه، این endpoint روی همه نودها صدا زده
    می‌شه تا کاربر رو اینجا هم بسازه.
    """
    # چک توکن
    token = request.headers.get("X-Node-Token", "")
    my_token = CONFIG.get("my_api_token", "")
    if not my_token or token != my_token:
        logger.warning(f"[NODE] receive-user: invalid token from {get_request_ip(request)}")
        raise HTTPException(status_code=401, detail="Invalid token")
    
    body = await request.json()
    uid = body.get("uuid")
    label = body.get("label")
    
    if not uid or not label:
        raise HTTPException(status_code=400, detail="uuid and label are required")
        
        # ⭐ اسم خالص رو بدون پرچم جدا کن + پرچم این نود رو اضافه کن
    import re as _re
    clean_label = _re.sub(r'^[\U0001F1E6-\U0001F1FF]{2}\s+', '', label).strip()
    my_flag = get_panel_flag()
    final_label = f"{my_flag} {clean_label}"
    
    # اگه کاربر از قبل هست، آپدیت کن
    variants = body.get("variants") or default_variants()
    limit_bytes = int(body.get("limit_bytes") or 0)
    expires_at = body.get("expires_at")
    max_connections = int(body.get("max_connections") or 0)
    active = bool(body.get("active", True))  
    
    async with LINKS_LOCK:
        created=uid not in LINKS
        if uid in LINKS:
            # آپدیت
            LINKS[uid]["label"] = final_label
            LINKS[uid]["limit_bytes"] = limit_bytes
            LINKS[uid]["expires_at"] = expires_at
            if body.get("valid_from"):
                LINKS[uid]["valid_from"]=body["valid_from"]
            LINKS[uid]["max_connections"] = max_connections
            LINKS[uid]["variants"] = variants
            LINKS[uid]["active"] = active 
            logger.info(f"[NODE] Updated existing user '{label}' ({uid[:8]})")
        else:
            # ساخت جدید
            LINKS[uid] = {
                "valid_from": body.get("valid_from"),
                "label": final_label, 
                "limit_bytes": limit_bytes,
                "used_bytes": 0,
                "max_connections": max_connections,
                "created_at": datetime.now(timezone.utc).isoformat(),
                "active": active,
                "expires_at": expires_at,
                "variants": variants,
                "port": DEFAULT_PORT,
                "external_config": "",
            }
            logger.info(f"[NODE] Received new user '{label}' ({uid[:8]}) from master")
    
    await save_db()
    return {"status": "ok", "uuid": uid, "action": "created" if created else "updated"}


@app.get("/api/node/stats")
async def api_node_stats(request: Request):
    """آمار کامل یه نود (برای مستر)."""
    token = request.headers.get("X-Node-Token", "")
    my_token = CONFIG.get("my_api_token", "")
    if not my_token or token != my_token:
        raise HTTPException(status_code=401, detail="Invalid token")
    
    async with connections_lock:
        active_conns = len(connections)
    
    return {
        "status": "ok",
        "panel_name": get_panel_name(),
        "panel_flag": get_panel_flag(),
        "users_count": len(LINKS),
        "active_connections": active_conns,
        "total_traffic_mb": round(stats["total_bytes"] / (1024 * 1024), 2),
        "uptime": uptime(),
        **{key: value for key, value in _kr_current().items() if key in ("cpu_percent", "memory_percent")},
    }
    
# ═══════════════════════════════════════════════════════════════════════
# 🌐 PANEL ROLE API — مدیریت نقش پنل (Master/Slave)
# ═══════════════════════════════════════════════════════════════════════

@app.get("/api/panel/role")
async def api_get_panel_role(_=Depends(require_auth)):
    """اطلاعات نقش این پنل رو برمی‌گردونه."""
    return {
        "panel_role": CONFIG.get("panel_role", "master"),
        "panel_name": CONFIG.get("panel_name", "Master-Panel"),
        "panel_country": CONFIG.get("panel_country", "nl"),
        "panel_flag": CONFIG.get("panel_flag", "🇳🇱"),
        "my_api_token": CONFIG.get("my_api_token", ""),
        "panel_slot": int(CONFIG.get("panel_slot") or 1),
        "master_url": CONFIG.get("master_url", ""),
        "master_token": CONFIG.get("master_token", ""),
    }


@app.post("/api/panel/role")
async def api_set_panel_role(request: Request, _=Depends(require_auth)):
    """نقش پنل رو عوض می‌کنه (master/slave) + نام و کشور رو آپدیت می‌کنه."""
    body = await request.json()
    
    role = str(body.get("panel_role") or "").strip().lower()
    if role not in ("master", "slave"):
        raise HTTPException(status_code=400, detail="Role must be 'master' or 'slave'")
    
    name = str(body.get("panel_name") or "").strip()[:50]
    country = str(body.get("panel_country") or "").strip().lower()
    
    if not name:
        raise HTTPException(status_code=400, detail="Panel name is required")
    if country not in COUNTRIES:
        raise HTTPException(status_code=400, detail=f"Invalid country code: {country}")
    
    flag = COUNTRIES[country]["flag"]
    
    # آپدیت CONFIG
    CONFIG["panel_role"] = role
    CONFIG["panel_name"] = name
    CONFIG["panel_country"] = country
    CONFIG["panel_flag"] = flag
    
    # ⭐ فیلدهای Master
    if "panel_slot" in body:
        slot = int(body.get("panel_slot") or 1)
        if slot < 1 or slot > MAX_NODES:
            raise HTTPException(status_code=400, detail=f"Slot must be between 1 and {MAX_NODES}")
        CONFIG["panel_slot"] = slot
    
    if "master_url" in body:
        CONFIG["master_url"] = str(body.get("master_url") or "").strip()
    if "master_token" in body:
        CONFIG["master_token"] = str(body.get("master_token") or "").strip()
    
    # ذخیره توی دیتابیس
    await save_db()
    
    logger.info(f"[PANEL] Role updated: {role}, name: {name}, country: {country}")
    
    return {
        "ok": True,
        "panel_role": role,
        "panel_name": name,
        "panel_country": country,
        "panel_flag": flag,
    }

@app.post("/api/panel/regenerate-token")
async def api_regenerate_token(_=Depends(require_auth)):
    """توکن API این پنل رو دوباره تولید می‌کنه.
    
    ⚠️ توجه: اگه این پنل slave باشه و مستر بهش وصل باشه،
    باید توی مستر هم توکن جدید رو وارد کنی.
    """
    new_token = generate_node_token()
    CONFIG["my_api_token"] = new_token
    await save_db()
    
    logger.warning(f"[PANEL] API token regenerated. Old token is now invalid!")
    
    return {
        "ok": True,
        "my_api_token": new_token,
        "warning": "Old token is now invalid. Update it in master panel if this is a slave.",
    }


@app.get("/api/countries")
async def api_list_countries(_=Depends(require_auth)):
    """لیست همه‌ی کشورهای موجود برای انتخاب."""
    countries = []
    for code, data in COUNTRIES.items():
        countries.append({
            "code": code,
            "name": data["name"],
            "flag": data["flag"],
        })
    return {"countries": countries}
    
@app.post("/api/node/delete-user")
async def api_node_delete_user(request: Request):
    """حذف کاربر از این نود (از طرف مستر)."""
    token = request.headers.get("X-Node-Token", "")
    my_token = CONFIG.get("my_api_token", "")
    if not my_token or token != my_token:
        raise HTTPException(status_code=401, detail="Invalid token")
    
    body = await request.json()
    uid = body.get("uuid")
    if not uid:
        raise HTTPException(status_code=400, detail="uuid is required")
    
    await _remove_link(uid)
    
    logger.info(f"[NODE] Deleted user {uid[:8]} by master request")
    return {"status": "ok", "uuid": uid}

@app.post("/api/node/reset-usage")
async def api_node_reset_usage(request: Request):
    """ریست مصرف کاربر روی این نود."""
    token = request.headers.get("X-Node-Token", "")
    my_token = CONFIG.get("my_api_token", "")
    if not my_token or token != my_token:
        raise HTTPException(status_code=401, detail="Invalid token")
    
    body = await request.json()
    uid = body.get("uuid")
    if not uid:
        raise HTTPException(status_code=400, detail="uuid is required")
    
    rid=body.get('reset_id') or uuid.uuid4().hex
    async with LINKS_LOCK:
        if uid not in LINKS:
            return {"status":"ok","uuid":uid,"used_bytes":0}
        if _meter(LINKS[uid])!=rid:
            db=get_db()
            try:
                _local_reset(db,uid,rid)
                db.commit()
                _reset_memory(uid,rid)
            finally:
                db.close()
        return {"status":"ok","uuid":uid,"used_bytes":LINKS[uid]["used_bytes"],"meter_id":rid}


@app.post("/api/node/disable-user")
async def api_node_disable_user(request: Request):
    """غیرفعال کردن کاربر روی این نود."""
    token = request.headers.get("X-Node-Token", "")
    my_token = CONFIG.get("my_api_token", "")
    if not my_token or token != my_token:
        raise HTTPException(status_code=401, detail="Invalid token")
    
    body = await request.json()
    uid = body.get("uuid")
    if not uid:
        raise HTTPException(status_code=400, detail="uuid is required")
    
    async with LINKS_LOCK:
        if uid in LINKS:
            LINKS[uid]["active"] = False
    await save_db()
    await close_connections_for_link(uid)
    
    logger.info(f"[NODE] Disabled user {uid[:8]} by master request")
    return {"status": "ok", "uuid": uid}
 
@app.get("/api/node/get-usage")
async def api_node_get_usage(request: Request, uuid: str):
    """مصرف یه کاربر رو برمی‌گردونه (برای Master).
    
    Master از Node می‌پرسه: مصرف کاربر X روی تو چقدره؟
    Node جواب می‌ده.
    """
    token = request.headers.get("X-Node-Token", "")
    my_token = CONFIG.get("my_api_token", "")
    if not my_token or token != my_token:
        raise HTTPException(status_code=401, detail="Invalid token")
    
    async with LINKS_LOCK:
        link = LINKS.get(uuid)
        if link is None:
            raise HTTPException(status_code=404, detail="User not found")
        return {"status":"ok","used_bytes":int(link.get("used_bytes",0)),"meter_id":_meter(link)}


@app.get("/api/node/get-config")
async def api_node_get_config(request: Request, uuid: str):
    """کانفیگ کاربر رو با پرچم و نام این پنل می‌سازه.
    
    این endpoint روی همه‌ی پنل‌ها (مستر و نود) فعاله.
    مستر با فرستادن uuid، از نود می‌پرسه کانفیگ کاربر چیه.
    """
    # چک توکن
    token = request.headers.get("X-Node-Token", "")
    my_token = CONFIG.get("my_api_token", "")
    if not my_token or token != my_token:
        raise HTTPException(status_code=401, detail="Invalid token")
    
    # کاربر رو پیدا کن
    async with LINKS_LOCK:
        link = LINKS.get(uuid)
        if link is None:
            raise HTTPException(status_code=404, detail="User not found")
        link = dict(link)
    
    # چک فعال/منقضی
    if not link.get("active", True):
        raise HTTPException(status_code=403, detail="User inactive")
    
    expires_at = parse_expires_at(link.get("expires_at"))
    if expires_at is not None and expires_at < datetime.now(timezone.utc):
        raise HTTPException(status_code=403, detail="User expired")
    
    # کانفیگ‌ها رو بساز (با پرچم و نام این پنل)
    configs = links_for_all_variants(link, uuid)
    
    if not configs:
        raise HTTPException(status_code=404, detail="No configs found")
    
    # اولین کانفیگ رو برگردون
    return {"status": "ok", "config": configs[0]}   


@app.post("/api/node/report-usage")
async def api_node_report_usage(request: Request):
    """دریافت گزارش مصرف از نودها.
    
    هر نود هر ۳۰ ثانیه مصرف کاربراش رو به مستر گزارش می‌ده.
    """
    # چک توکن
    token = request.headers.get("X-Node-Token", "")
    my_token = CONFIG.get("my_api_token", "")
    if not my_token or token != my_token:
        raise HTTPException(status_code=401, detail="Invalid token")
    
    body = await request.json()
    reports = body.get("reports") or []  # لیست [{uuid, used_bytes}, ...]
    
    if not reports:
        return {"status": "ok", "updated": 0}
    
    # ذخیره توی node_usage
    # این نود، slot شماره‌ی خودش رو باید بفرسته
    node_slot = int(body.get("node_slot") or 0)
    if node_slot < 1 or node_slot > MAX_NODES:
        raise HTTPException(status_code=400, detail="Invalid node_slot")
    
    node=get_node_by_slot(node_slot)
    if not node or not node.get('address'):
        return {"status":"ok","updated":0}
    origin=_origin(node)
    db=get_db()
    try:
        ids=set()
        for rep in reports:
            uid=rep.get('uuid')
            if _record(db,uid,origin,int(rep.get('used_bytes') or 0),rep.get('meter_id',''),push=True):
                ids.add(uid)
        _commit_samples(db,ids,origin)
        return {"status":"ok","updated":len(ids)}
    finally:
        db.close()

if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=CONFIG["port"])
    
# QR Code for JavaScript (bundled in karasu_cf.py)
# Copyright (c) 2009 Kazuhiko Arase
# Source: qrcode-terminal/vendor/QRCode
# 
# Permission is hereby granted, free of charge, to any person obtaining a copy
# of this software and associated documentation files (the "Software"), to deal
# in the Software without restriction, including without limitation the rights
# to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
# copies of the Software, and to permit persons to whom the Software is
# furnished to do so, subject to the following conditions:
# 
# The above copyright notice and this permission notice shall be included in all
# copies or substantial portions of the Software.
# 
# THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
# IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
# FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
# AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
# LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
# OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
# SOFTWARE.
