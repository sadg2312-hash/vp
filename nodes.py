# ═══════════════════════════════════════════════════════════════════════
# nodes.py — منطق سیستم نود (Node System)
# ═══════════════════════════════════════════════════════════════════════
#
# این فایل مسئول ارتباط پنل مستر با نودهاست.
# وقتی مستر یه کاربر می‌سازه، از توابع این فایل استفاده می‌کنه تا کاربر
# رو روی همه‌ی نودها هم بسازه.
#
# ═══════════════════════════════════════════════════════════════════════

import asyncio
import json
import time
from datetime import datetime, timezone

import httpx

from main import (
    logger,
    get_db,
    CONFIG,
    generate_node_token,
    COUNTRIES,
    MAX_NODES, LINKS, LINKS_LOCK, _meter,
)


# ═══════════════════════════════════════════════════════════════════════
# Slot order is defined once in main.COUNTRIES.
import re
DEFAULT_SLOTS = [
    {"slot": i, "country_code": code, "flag": country["flag"],
     "label": "America" if code == "us" else country["name"]}
    for i, (code, country) in enumerate(COUNTRIES.items(), start=1)
]


def _expand_node_slots(conn):
    """Widen the existing SQLite constraint inside the caller's transaction."""
    sql = conn.execute("SELECT sql FROM sqlite_master WHERE type='table' AND name='nodes'").fetchone()[0]
    pattern = r"(?i)(\bslot\s+BETWEEN\s+1\s+AND\s+)([0-9]+)\b"
    match = re.search(pattern, sql)
    if not match or int(match.group(2)) >= MAX_NODES:
        return
    # Preserve columns, unique constraints, custom indexes and triggers.
    expanded = sql[:match.start(2)] + str(MAX_NODES) + sql[match.end(2):]
    definition = expanded[expanded.index("("):]
    objects = conn.execute(
        "SELECT sql FROM sqlite_master WHERE tbl_name='nodes' "
        "AND type IN ('index','trigger') AND sql IS NOT NULL"
    ).fetchall()
    conn.execute("CREATE TABLE nodes_expanding " + definition)
    conn.execute("INSERT INTO nodes_expanding SELECT * FROM nodes")
    conn.execute("DROP TABLE nodes")
    conn.execute("ALTER TABLE nodes_expanding RENAME TO nodes")
    for obj in objects:
        conn.execute(obj[0])


def init_default_slots():
    """Expand capacity and add missing slots atomically, preserving existing rows."""
    conn = get_db()
    try:
        conn.execute("PRAGMA foreign_keys=OFF")
        conn.execute("BEGIN IMMEDIATE")
        _expand_node_slots(conn)
        existing = {row[0] for row in conn.execute("SELECT slot FROM nodes")}
        now = datetime.now(timezone.utc).isoformat()
        for item in DEFAULT_SLOTS:
            if item["slot"] in existing:
                continue
            conn.execute(
                "INSERT INTO nodes (slot,name,country_code,flag,address,api_token,status,enabled,created_at) "
                "VALUES (?,?,?,?, '', '', 'empty', 1, ?)",
                (item["slot"], item["label"], item["country_code"], item["flag"], now),
            )
        if conn.execute("PRAGMA foreign_key_check(nodes)").fetchone():
            raise RuntimeError("Invalid node references")
        conn.commit()
    except Exception:
        conn.rollback()
        logger.exception("Could not initialize node slots")
        raise
    finally:
        conn.close()


def get_all_nodes() -> list[dict]:
    """لیست همه‌ی اسلات‌ها (چه خالی چه پر) رو برمی‌گردونه."""
    conn = get_db()
    try:
        cur = conn.execute("""
            SELECT id, slot, name, country_code, flag, address, api_token,
                   status, enabled, last_check, last_stats_json, created_at
            FROM nodes
            ORDER BY slot ASC
        """)
        nodes = []
        for row in cur.fetchall():
            node = dict(row)
            # api_token رو توی خروجی نذار (امنیت)
            node["has_token"] = bool(node.pop("api_token", None))
            # آدرس رو کامل برنگردون
            node["address"] = node.get("address", "")
            nodes.append(node)
        return nodes
    finally:
        conn.close()


def get_node_by_slot(slot: int) -> dict | None:
    """یه نود رو بر اساس شماره اسلات برمی‌گردونه (با توکن کامل — فقط برای استفاده داخلی)."""
    conn = get_db()
    try:
        cur = conn.execute("""
            SELECT id, slot, name, country_code, flag, address, api_token,
                   status, enabled, last_check, last_stats_json, created_at
            FROM nodes
            WHERE slot = ?
        """, (slot,))
        row = cur.fetchone()
        if row is None:
            return None
        return dict(row)
    finally:
        conn.close()


def update_node(slot: int, name: str, address: str, api_token: str) -> bool:
    """اطلاعات یه نود رو آپدیت می‌کنه (وقتی ادمین آدرس و توکن وارد می‌کنه)."""
    conn = get_db()
    try:
        # چک کن اسلات وجود داره
        cur = conn.execute("SELECT id FROM nodes WHERE slot = ?", (slot,))
        if cur.fetchone() is None:
            logger.warning(f"[NODE] Slot {slot} not found")
            return False
        
        conn.execute("""
            UPDATE nodes
            SET name = ?, address = ?, api_token = ?, status = 'unknown', last_check = NULL, last_stats_json = NULL
            WHERE slot = ?
        """, (name, address, api_token, slot))
        conn.commit()
        logger.info(f"[NODE] Slot {slot} updated: name='{name}', address='{address}'")
        return True
    finally:
        conn.close()


def clear_node(slot: int) -> bool:
    """اطلاعات یه نود رو پاک می‌کنه (اسلات خالی می‌شه)."""
    conn = get_db()
    try:
        # اول اطلاعات اسلات رو از دست نده (فقط آدرس و توکن رو پاک کن)
        cur = conn.execute("SELECT country_code, flag, name FROM nodes WHERE slot = ?", (slot,))
        row = cur.fetchone()
        if row is None:
            return False
        
        default = next((s for s in DEFAULT_SLOTS if s["slot"] == slot), None)
        if default:
            conn.execute("""
                UPDATE nodes
                SET name = ?, address = '', api_token = '', status = 'empty', last_check = NULL, last_stats_json = NULL
                WHERE slot = ?
            """, (default["label"], slot))
        else:
            conn.execute("""
                UPDATE nodes
                SET address = '', api_token = '', status = 'empty', last_check = NULL, last_stats_json = NULL
                WHERE slot = ?
            """, (slot,))
        
        conn.commit()
        logger.info(f"[NODE] Slot {slot} cleared")
        return True
    finally:
        conn.close()


def update_node_status(slot: int, status: str, stats_json: str | None = None):
    """وضعیت یه نود رو آپدیت می‌کنه (online/offline/error)."""
    conn = get_db()
    try:
        conn.execute("""
            UPDATE nodes
            SET status = ?, last_check = ?, last_stats_json = ?
            WHERE slot = ?
        """, (status, time.time(), stats_json, slot))
        conn.commit()
    finally:
        conn.close()


# ═══════════════════════════════════════════════════════════════════════
# تست اتصال با نود (Handshake)
# ═══════════════════════════════════════════════════════════════════════

async def test_node_connection(slot: int) -> dict:
    """
    با یه نود تماس می‌گیره و چک می‌کنه در دسترسه یا نه.
    
    Returns:
        {
            "ok": bool,
            "status": str,  # "online" / "offline" / "error"
            "message": str,
            "stats": dict | None
        }
    """
    node = get_node_by_slot(slot)
    if not node:
        return {"ok": False, "status": "error", "message": f"Slot {slot} not found"}
    
    address = (node.get("address") or "").strip()
    token = (node.get("api_token") or "").strip()
    
    if not address:
        update_node_status(slot, "empty")
        return {"ok": False, "status": "empty", "message": "Address not set"}
    if not token:
        update_node_status(slot, "error")
        return {"ok": False, "status": "error", "message": "Token not set"}
    
    # آدرس رو نرمال کن
    if not address.startswith("http"):
        address = "https://" + address
    address = address.rstrip("/")
    
    try:
        async with httpx.AsyncClient(timeout=10.0, follow_redirects=True) as client:
            started = time.monotonic()
            r = await client.get(
                f"{address}/api/node/handshake",
                headers={"X-Node-Token": token},
            )
            if r.status_code == 200:
                data = r.json()
                stats = data.get("stats", {})
                elapsed_ms = round((time.monotonic() - started) * 1000)
                update_node_status(slot, "online", json.dumps({**(stats or {}), "response_ms": elapsed_ms}))
                logger.info(f"[NODE] Slot {slot} ({node['name']}) is ONLINE")
                return {
                    "ok": True,
                    "status": "online",
                    "message": "Connected successfully",
                    "stats": stats,
                }
            elif r.status_code == 401:
                update_node_status(slot, "error")
                return {"ok": False, "status": "error", "message": "Invalid token (401)"}
            else:
                update_node_status(slot, "error")
                return {"ok": False, "status": "error", "message": f"HTTP {r.status_code}"}
    except httpx.TimeoutException:
        update_node_status(slot, "offline")
        return {"ok": False, "status": "offline", "message": "Connection timeout"}
    except Exception as e:
        update_node_status(slot, "offline")
        logger.warning(f"[NODE] Slot {slot} connection failed: {e}")
        return {"ok": False, "status": "offline", "message": str(e)}

async def usage_sample(slot: int, uid: str) -> dict | None:
    """از یه نود می‌پرسه مصرف این کاربر چقدره.
    اگه نود آفلاین/خطا بود، None برمی‌گردونه."""
    node = get_node_by_slot(slot)
    if not node:
        return None
    
    address = (node.get("address") or "").strip()
    token = (node.get("api_token") or "").strip()
    if not address or not token:
        return None
    
    if not address.startswith("http"):
        address = "https://" + address
    address = address.rstrip("/")
    
    try:
        async with httpx.AsyncClient(timeout=8.0, follow_redirects=True) as client:
            r = await client.get(
                f"{address}/api/node/get-usage",
                headers={"X-Node-Token": token},
                params={"uuid": uid},
            )
            if r.status_code == 200:
                data = r.json()
                return {"used_bytes":int(data["used_bytes"]), "meter_id":data.get("meter_id","")}
            elif r.status_code == 404:
                return None
            else:
                logger.warning(f"[NODE] get-usage from slot {slot} returned {r.status_code}")
                return None
    except Exception as e:
        logger.warning(f"[NODE] get-usage from slot {slot} failed: {e}")
        return None


async def get_usage_from_node(slot,uid):
    sample=await usage_sample(slot,uid)
    return sample['used_bytes'] if sample else None

async def fetch_all_nodes_usage(uid: str) -> int:
    """از همه نودهای فعال می‌پرسه مصرف این کاربر چقدره و جمعش رو برمی‌گردونه."""
    total = 0
    for s in DEFAULT_SLOTS:
        slot = s["slot"]
        node = get_node_by_slot(slot)
        if not node or not node.get("address"):
            continue
        usage = await get_usage_from_node(slot, uid)
        if usage is not None:
            total += usage
    return total


async def test_all_nodes() -> list[dict]:
    """همه‌ی نودهای پر رو تست می‌کنه."""
    results = []
    for s in DEFAULT_SLOTS:
        slot = s["slot"]
        node = get_node_by_slot(slot)
        if not node or not node.get("address"):
            continue
        result = await test_node_connection(slot)
        result["slot"] = slot
        result["name"] = node.get("name", "")
        results.append(result)
    return results


# ═══════════════════════════════════════════════════════════════════════
# ارسال کاربر به نودها
# ═══════════════════════════════════════════════════════════════════════

async def push_user_to_node(slot: int, user_data: dict) -> dict:
    """
    یه کاربر رو به یه نود می‌فرسته.
    
    Args:
        slot: شماره اسلات نود
        user_data: اطلاعات کاربر شامل:
            - uuid
            - label
            - limit_bytes
            - used_bytes
            - expires_at
            - variants
            - port
    
    Returns:
        {"ok": bool, "message": str}
    """
    node = get_node_by_slot(slot)
    if not node:
        return {"ok": False, "message": f"Slot {slot} not found"}
    
    address = (node.get("address") or "").strip()
    token = (node.get("api_token") or "").strip()
    if not address or not token:
        return {"ok": False, "message": "Node not configured"}
    
    if not address.startswith("http"):
        address = "https://" + address
    address = address.rstrip("/")
    
    try:
        async with httpx.AsyncClient(timeout=15.0, follow_redirects=True) as client:
            r = await client.post(
                f"{address}/api/node/receive-user",
                headers={
                    "X-Node-Token": token,
                    "Content-Type": "application/json",
                },
                json=user_data,
            )
            if r.status_code == 200:
                return {"ok": True, "message": "User pushed successfully"}
            else:
                return {"ok": False, "message": f"HTTP {r.status_code}: {r.text[:200]}"}
    except Exception as e:
        logger.warning(f"[NODE] Push to slot {slot} failed: {e}")
        return {"ok": False, "message": str(e)}


async def push_user_to_all_nodes(user_data: dict) -> dict:
    """یه کاربر رو به همه‌ی نودهای فعال می‌فرسته."""
    results = {}
    for s in DEFAULT_SLOTS:
        slot = s["slot"]
        node = get_node_by_slot(slot)
        if not node or not node.get("address"):
            continue
        result = await push_user_to_node(slot, user_data)
        results[slot] = result
        if result["ok"]:
            logger.info(f"[NODE] User '{user_data.get('label')}' pushed to slot {slot} ✅")
        else:
            logger.warning(f"[NODE] User '{user_data.get('label')}' push to slot {slot} failed: {result['message']}")
    return results


# ═══════════════════════════════════════════════════════════════════════
# Health Check خودکار (هر ۶۰ ثانیه)
# ═══════════════════════════════════════════════════════════════════════

async def node_health_check_loop():
    """هر ۶۰ ثانیه همه‌ی نودها رو چک می‌کنه."""
    await asyncio.sleep(30)  # تاخیر اولیه
    while True:
        try:
            await test_all_nodes()
        except Exception as e:
            logger.error(f"[NODE] Health check loop error: {e}")
        await asyncio.sleep(60)


# ═══════════════════════════════════════════════════════════════════════
# توابع اضافی برای sync تغییرات کاربر با نودها
# ═══════════════════════════════════════════════════════════════════════

async def delete_user_from_all_nodes(uid: str) -> dict:
    """کاربر رو از همه نودهای فعال حذف می‌کنه."""
    results = {}
    for s in DEFAULT_SLOTS:
        slot = s["slot"]
        node = get_node_by_slot(slot)
        if not node or not node.get("address"):
            continue
        
        address = node["address"].rstrip("/")
        if not address.startswith("http"):
            address = "https://" + address
        
        try:
            async with httpx.AsyncClient(timeout=15.0, follow_redirects=True) as client:
                r = await client.post(
                    f"{address}/api/node/delete-user",
                    headers={
                        "X-Node-Token": node["api_token"],
                        "Content-Type": "application/json",
                    },
                    json={"uuid": uid},
                )
                results[slot] = {"ok": r.status_code == 200}
                if r.status_code == 200:
                    logger.info(f"[NODE] User {uid[:8]} deleted from slot {slot} ✅")
        except Exception as e:
            results[slot] = {"ok": False, "message": str(e)}
            logger.warning(f"[NODE] Delete from slot {slot} failed: {e}")
    return results


async def sync_user_to_all_nodes(user_data: dict) -> dict:
    """اطلاعات کاربر رو روی همه نودها sync می‌کنه."""
    results = {}
    for s in DEFAULT_SLOTS:
        slot = s["slot"]
        node = get_node_by_slot(slot)
        if not node or not node.get("address"):
            continue
        result = await push_user_to_node(slot, user_data)
        results[slot] = result
    return results


async def reset_one(slot,uid,rid):
    node=get_node_by_slot(slot)
    address=node["address"].strip().rstrip("/")
    if not address.startswith("http"):
        address="https://"+address
    async with httpx.AsyncClient(timeout=5.0) as client:
        r=await client.post(address+"/api/node/reset-usage",
            headers={"X-Node-Token":node["api_token"]},
            json={"uuid":uid,"reset_id":rid})
        if r.status_code==200:
            data=r.json()
            if data.get("status")=="ok":
                return {"used_bytes":int(data.get("used_bytes",0)), "meter_id":data.get("meter_id","")}
    return None

async def reset_usage_on_all_nodes(uid: str) -> dict:
    """مصرف کاربر رو روی همه نودها صفر می‌کنه."""
    results = {}
    for s in DEFAULT_SLOTS:
        slot = s["slot"]
        node = get_node_by_slot(slot)
        if not node or not node.get("address"):
            continue
        
        address = node["address"].rstrip("/")
        if not address.startswith("http"):
            address = "https://" + address
        
        try:
            async with httpx.AsyncClient(timeout=15.0, follow_redirects=True) as client:
                r = await client.post(
                    f"{address}/api/node/reset-usage",
                    headers={
                        "X-Node-Token": node["api_token"],
                        "Content-Type": "application/json",
                    },
                    json={"uuid": uid},
                )
                results[slot] = {"ok": r.status_code == 200}
        except Exception as e:
            results[slot] = {"ok": False, "message": str(e)}
    return results

async def get_config_from_node(slot: int, uid: str) -> str | None:
    """
    از یه نود می‌پرسه کانفیگ کاربر چیه.
    
    Returns:
        کانفیگ (vless://... یا trojan://...) یا None اگه نود آفلاین/خطا بود
    """
    node = get_node_by_slot(slot)
    if not node:
        return None
    
    address = (node.get("address") or "").strip()
    token = (node.get("api_token") or "").strip()
    if not address or not token:
        return None
    
    if not address.startswith("http"):
        address = "https://" + address
    address = address.rstrip("/")
    
    try:
        async with httpx.AsyncClient(timeout=10.0, follow_redirects=True) as client:
            r = await client.get(
                f"{address}/api/node/get-config",
                headers={"X-Node-Token": token},
                params={"uuid": uid},
            )
            if r.status_code == 200:
                data = r.json()
                return data.get("config")
            else:
                logger.warning(f"[NODE] get-config from slot {slot} returned {r.status_code}")
                return None
    except Exception as e:
        logger.warning(f"[NODE] get-config from slot {slot} failed: {e}")
        return None


# ═══════════════════════════════════════════════════════════════════════
# گزارش‌دهی خودکار مصرف به مستر (روی نودها اجرا می‌شه)
# ═══════════════════════════════════════════════════════════════════════

async def report_usage_to_master_loop():
    """
    هر ۳۰ ثانیه، مصرف همه کاربرا رو به مستر گزارش می‌ده.
    
    فقط روی پنل‌هایی اجرا می‌شه که role=slave هستن.
    """
    await asyncio.sleep(15)  # تاخیر اولیه
    
    while True:
        try:
            # اگه master هستیم، کاری نکن
            role = CONFIG.get("panel_role", "master")
            if role != "slave":
                await asyncio.sleep(30)
                continue
            
            # master_url و master_token رو بگیر
            master_url = (CONFIG.get("master_url") or "").strip()
            master_token = (CONFIG.get("master_token") or "").strip()
            
            if not master_url or not master_token:
                await asyncio.sleep(30)
                continue
            
            # آدرس رو نرمال کن
            if not master_url.startswith("http"):
                master_url = "https://" + master_url
            master_url = master_url.rstrip("/")
            
            # slot این پنل رو از مستر بپرس (یا از CONFIG)
            my_slot = int(CONFIG.get("panel_slot") or 0)
            if my_slot < 1 or my_slot > MAX_NODES:
                logger.warning(f"[NODE] Invalid panel_slot: {my_slot}, skipping report")
                await asyncio.sleep(30)
                continue
            
            # مصرف همه کاربرا رو جمع کن
            reports = []
            async with LINKS_LOCK:
                for uid, link in LINKS.items():
                    reports.append({
                        "uuid": uid,
                        "used_bytes": int(link.get("used_bytes", 0)), "meter_id": _meter(link),
                    })
            
            if not reports:
                await asyncio.sleep(30)
                continue
            
            # بفرست به مستر
            try:
                async with httpx.AsyncClient(timeout=15.0, follow_redirects=True) as client:
                    r = await client.post(
                        f"{master_url}/api/node/report-usage",
                        headers={
                            "X-Node-Token": master_token,
                            "Content-Type": "application/json",
                        },
                        json={
                            "node_slot": my_slot,
                            "reports": reports,
                        },
                    )
                    if r.status_code == 200:
                        logger.debug(f"[NODE] Reported {len(reports)} users to master")
                    else:
                        logger.warning(f"[NODE] Report failed: HTTP {r.status_code}")
            except Exception as e:
                logger.warning(f"[NODE] Report to master failed: {e}")
        
        except Exception as e:
            logger.error(f"[NODE] report_usage loop error: {e}")
        
        await asyncio.sleep(30)  # ۳۰ ثانیه صبر
