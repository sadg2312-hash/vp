"""Shared IP seats per inbound. One SQLite authority; no transport or account data here."""
import asyncio
import hashlib
import hmac
import ipaddress
import os
import secrets
import sqlite3
import time
from contextlib import closing
from urllib.parse import urlsplit

import httpx
from fastapi import HTTPException

TTL = 60
GRACE = 5
RENEW = 15
SAFETY = 8


def ip_text(raw):
    try:
        addr = ipaddress.ip_address(str(raw).strip().split('%', 1)[0])
        return str(getattr(addr, 'ipv4_mapped', None) or addr)
    except ValueError:
        raise HTTPException(400, 'Client IP unavailable') from None


def peer_ip(request):
    # Normally let the ASGI server resolve trusted proxies. Only use an explicit
    # hop count behind an ingress that cannot be bypassed and appends the peer.
    try:
        hops = int(os.getenv('PANEL_IP_TRUSTED_HOPS', '0'))
    except ValueError:
        raise HTTPException(503, 'Invalid proxy configuration') from None
    if hops > 0:
        chain = ','.join(request.headers.getlist('x-forwarded-for')).split(',')
        if len(chain) < hops:
            raise HTTPException(400, 'Missing proxy IP')
        return ip_text(chain[-hops])
    return ip_text(request.client.host if request.client else '')


def limit_value(value):
    if value is None or value == '':
        return 0
    text = str(value)
    if not text.isdecimal() or len(text) > 10 or int(text) > 2147483647:
        raise HTTPException(400, 'Expected 0 (unlimited) or a positive integer')
    return int(text)


class Registry:
    def __init__(self, path, secret, clock=time.time):
        self.path, self.secret, self.clock = path, secret.encode(), clock

    def init(self):
        with closing(sqlite3.connect(self.path)) as db:
            db.executescript('''
            CREATE TABLE IF NOT EXISTS panel_ip_seats(
              uid TEXT NOT NULL, addr TEXT NOT NULL, holder TEXT NOT NULL,
              deadline REAL NOT NULL, live INTEGER NOT NULL,
              PRIMARY KEY(uid,addr,holder));
            CREATE INDEX IF NOT EXISTS panel_ip_deadline ON panel_ip_seats(deadline);
            ''')

    def run(self, op, uid='', ip='', holder='', limit=None):
        with closing(sqlite3.connect(self.path, timeout=2)) as db, db:
            if op == 'counts':
                return dict(db.execute('SELECT uid,COUNT(DISTINCT addr) FROM panel_ip_seats WHERE deadline>? GROUP BY uid', (self.clock(),)))
            if op not in ('take', 'renew', 'drop', 'sweep'):
                raise HTTPException(400, 'Bad operation')
            db.execute('BEGIN IMMEDIATE')  # serialize competing nodes before counting
            now = self.clock()
            db.execute('DELETE FROM panel_ip_seats WHERE deadline<=?', (now,))
            if op == 'sweep':
                return True
            key = (uid, hmac.new(self.secret, (uid+'|'+ip_text(ip)).encode(), hashlib.sha256).hexdigest(), holder)
            match = ' WHERE uid=? AND addr=? AND holder=?'
            if op == 'drop':
                db.execute('UPDATE panel_ip_seats SET live=0,deadline=MIN(deadline,?)'+match, (now+GRACE,*key))
                return True
            if limit is None:
                return False
            if op == 'renew':
                return bool(db.execute('UPDATE panel_ip_seats SET deadline=?'+match+' AND live=1', (now+TTL,*key)).rowcount)
            if limit:
                used, same = db.execute('SELECT COUNT(DISTINCT addr), MAX(addr=?) FROM panel_ip_seats WHERE uid=?', (key[1],uid)).fetchone()
                if not same and used >= limit:
                    return False
            db.execute('INSERT OR REPLACE INTO panel_ip_seats VALUES (?,?,?,?,1)', (*key, now+TTL))
            return True


class Seats:
    """One local lease per (inbound, IP), shared by all transports and streams."""
    def __init__(self, registry, config, active_limit, http):
        self.db, self.cfg, self.limit, self.http = registry, config, active_limit, http
        self.groups = {}
        self.tasks = set()
        self.locks = [asyncio.Lock() for _ in range(257)]

    def spawn(self, coro):
        task = asyncio.create_task(coro)
        self.tasks.add(task)
        task.add_done_callback(self.tasks.discard)
        return task

    async def local(self, op, uid='', ip='', holder=''):
        cap = self.limit(uid) if op in ('take','renew') else None
        try:
            return await asyncio.to_thread(self.db.run, op, uid, ip, holder, cap)
        except sqlite3.Error:
            raise HTTPException(503, 'IP registry busy') from None

    async def rpc(self, op, uid='', ip='', holder='', *, rows=None):
        if self.cfg.get('panel_role','master') == 'master':
            return await self.local(op, uid, ip, holder)
        url = (self.cfg.get('master_url') or '').strip().rstrip('/')
        token = self.cfg.get('master_token')
        if '://' not in url:
            url = 'https://' + url
        try:
            target = urlsplit(url)
            if not token or target.scheme != 'https' or not target.hostname or target.username or target.query or target.fragment:
                raise ValueError()
            response = await asyncio.wait_for(self.http().post(url+'/api/node/ip-seats',
                json=({'op':op,'rows':rows} if rows is not None else dict(op=op,uid=uid,ip=ip,holder=holder)), headers={'X-Node-Token':token},
                follow_redirects=False,timeout=4), 5)
            response.raise_for_status()
            result = response.json()['result']
            if (op in ('counts','presence') and isinstance(result,dict)) or (op not in ('counts','presence') and type(result) is bool):
                return result
        except (httpx.HTTPError, asyncio.TimeoutError, ValueError, TypeError, KeyError, AttributeError):
            pass
        raise HTTPException(503, 'IP authority unavailable')

    async def counts(self):
        try:
            return await self.rpc('counts')
        except HTTPException:
            return None  # unavailable must never look like 0

    async def join(self, uid, ip, on_loss):
        key = uid, ip_text(ip)
        if self.limit(uid) is None:
            raise HTTPException(403, 'Inactive inbound')
        async with self.locks[hash(key)%len(self.locks)]:
            g = self.groups.get(key)
            if g is not None and time.monotonic() >= g['until']:
                self._lost(key,g)
                g = None
            if g is None:
                holder = secrets.token_hex(16)
                start = time.monotonic()
                try:
                    allowed = await self.rpc('take', *key, holder)
                except HTTPException as exc:
                    # An explicitly unlimited account may continue offline. A limited
                    # account never gets a fallback local seat during a partition.
                    if exc.status_code != 503 or self.limit(uid) != 0:
                        raise
                    allowed = None
                if allowed is False:
                    raise HTTPException(403, 'Concurrent IP limit reached')
                g = {'holder':holder, 'members':{}, 'until':start+TTL-SAFETY, 'online':bool(allowed)}
                self.groups[key] = g
                g['task'] = self.spawn(self._watch(key,g))
            member = object()
            g['members'][member] = on_loss

        def leave():
            if g['members'].pop(member,None) is not None and not g['members'] and self.groups.get(key) is g:
                del self.groups[key]
                g['task'].cancel()
                self.spawn(self._drop(key,g))
        return leave

    async def _drop(self,key,g):
        try:
            await self.rpc('drop', *key, g['holder'])
        except HTTPException:
            pass  # deadlines also recover after lost releases or process crashes

    def _lost(self,key,g):
        if self.groups.get(key) is g:
            del self.groups[key]
            for close in list(g['members'].values()):
                self.spawn(self._close(close))
            g['members'].clear()

    async def _close(self,close):
        try:
            await close()
        except Exception:
            pass

    async def _watch(self,key,g):
        delay = RENEW
        try:
            while self.groups.get(key) is g:
                await asyncio.sleep(min(delay,max(0,g['until']-time.monotonic())))
                if self.groups.get(key) is not g:
                    return
                now = time.monotonic()
                if now >= g['until']:
                    if self.limit(key[0]) != 0:
                        return
                    g.update(online=False,until=now+TTL-SAFETY)
                try:
                    ok = await asyncio.wait_for(self.rpc('renew' if g['online'] else 'take', *key, g['holder']),g['until']-now)
                except (HTTPException,asyncio.TimeoutError):
                    delay = 4
                    continue
                if not ok:
                    return
                g.update(online=True,until=now+TTL-SAFETY)
                delay = RENEW
        finally:
            self._lost(key,g)

    async def sweep(self):
        while True:
            try:
                await self.local('sweep')
            except HTTPException:
                pass
            await asyncio.sleep(TTL)

    async def stop(self):
        for key,g in list(self.groups.items()):
            self.groups.pop(key,None)
            g['task'].cancel()
            self.spawn(self._drop(key,g))
        if self.tasks:
            await asyncio.gather(*list(self.tasks),return_exceptions=True)


# Display only: leases/heartbeats, open sockets and protocol headers are NOT traffic.
# One process per panel, just like the panel's existing in-memory LINKS/connection state.
PRESENCE_SECONDS = 30


class Presence:
    def __init__(self, seats, clock=time.monotonic):
        self.seats = seats
        self.clock = clock
        self.pending = {}
        self.recent = {}
        self._key = secrets.token_bytes(32)
        self._last_response = None
        self._read_lock = asyncio.Lock()

    def traffic(self, connection, size):
        if size <= 0 or not connection or not connection.get('uuid') or not connection.get('ip'):
            return
        stamp = self.clock()
        uid, ip = connection['uuid'], connection['ip']
        if self.seats.cfg.get('panel_role','master') == 'master':
            # Hash only once per connection, not on each chunk.
            key = connection.get('_presence_key')
            if key is None:
                key = self._address(uid, ip)
                connection['_presence_key'] = key
            self.recent[key] = stamp
        else:
            # Coalesce all streams at the node. Send only changed timestamps.
            self.pending[uid, ip] = stamp

    def _address(self, uid, ip):
        digest = hmac.new(self._key, (uid+'|'+ip_text(ip)).encode(), hashlib.sha256).hexdigest()
        return uid, digest

    def accept(self, rows):
        if not isinstance(rows, list) or len(rows) > 500:
            raise HTTPException(400, 'Invalid activity report')
        now = self.clock()
        updates = {}
        for row in rows:
            if not isinstance(row, list) or len(row) != 3:
                raise HTTPException(400, 'Invalid activity row')
            uid, ip, age_ms = row
            if (not isinstance(uid,str) or not 1 <= len(uid) <= 128 or not isinstance(ip,str)
                    or len(ip)>80 or type(age_ms) is not int or age_ms<0):
                raise HTTPException(400, 'Invalid activity row')
            if age_ms >= PRESENCE_SECONDS*1000 or self.seats.limit(uid) is None:
                continue
            key = self._address(uid, ip)
            updates[key] = max(updates.get(key, float('-inf')), now-age_ms/1000)
        for key, stamp in updates.items():
            self.recent[key] = max(self.recent.get(key, float('-inf')), stamp)
        return True

    def prune(self):
        cutoff = self.clock() - PRESENCE_SECONDS
        for table in (self.recent, self.pending):
            for key, stamp in list(table.items()):
                if stamp <= cutoff:
                    table.pop(key, None)

    def snapshot(self):
        self.prune()
        counts = {}
        for uid, _ in self.recent:
            counts[uid] = counts.get(uid, 0) + 1
        return counts

    async def flush(self):
        self.prune()
        if self.seats.cfg.get('panel_role','master') == 'master':
            self.pending.clear()
            return
        self.recent.clear()
        # Failed reports stay pending until superseded or expired. Never send an
        # idle connection as new activity after a restart or a network delay.
        items = list(self.pending.items())
        for start in range(0,len(items),500):
            part = items[start:start+500]
            now = self.clock()
            rows = [[uid,ip,max(0,int((now-stamp)*1000))] for (uid,ip),stamp in part
                    if now-stamp < PRESENCE_SECONDS]
            if rows and not await self.seats.rpc('traffic', rows=rows):
                break
            for key, stamp in part:
                if self.pending.get(key) == stamp:
                    del self.pending[key]

    async def run(self):
        while True:
            await asyncio.sleep(2)
            try:
                await self.flush()
            except HTTPException:
                pass  # best effort only: this service cannot alter connection limits

    async def counts(self):
        if self.seats.cfg.get('panel_role','master') == 'master':
            return self.snapshot()
        async with self._read_lock:
            # Only coalesce simultaneous /stats and /api/links polls on a node.
            if self._last_response and self.clock()-self._last_response[0] < 0.5:
                return self._last_response[1]
            try:
                data = await self.seats.rpc('presence')
            except HTTPException:
                data = None
            self._last_response = self.clock(), data
            return data
