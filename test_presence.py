"""Local-only regression tests: python -m unittest -v test_presence"""
import asyncio, os, tempfile, unittest, time
from pathlib import Path
from unittest.mock import AsyncMock, Mock, patch
import httpx
import ip_slots

U='11111111-1111-4111-8111-111111111111'
A='192.0.2.1'
B='192.0.2.2'

class PresenceTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        td=tempfile.TemporaryDirectory();self.addCleanup(td.cleanup)
        self.t=1000.0
        self.clock=lambda:self.t
        root=Path(td.name);(root/'client').mkdir()
        import sys
        cwd=os.getcwd();sys.path.insert(0,cwd)
        try:
            os.chdir(root)
            with patch.dict(os.environ,SECRET_KEY='only-for-test'):
                import main as m
                import xhttp_transport as x
        finally:
            os.chdir(cwd);sys.path.pop(0)
        self.m,self.x=m,x
        def use(obj,name,value):
            ctx=patch.object(obj,name,value);ctx.start();self.addCleanup(ctx.stop)
        use(m,'CONFIG',dict(m.CONFIG,panel_role='master',my_api_token='test-only'))
        use(m,'DB_FILE',str(root/'unit.db'))
        self.r=ip_slots.Registry(m.DB_FILE,'temporary-key',self.clock);self.r.init()
        self.seats=ip_slots.Seats(self.r,m.CONFIG,m.ip_account_limit,lambda:None)
        self.p=ip_slots.Presence(self.seats,self.clock)
        for mod in m,x:
            use(mod,'ip_seats',self.seats);use(mod,'presence',self.p)
            use(mod,'check_and_add_usage',AsyncMock(return_value=True))
            use(mod,'_log_connection_event',AsyncMock())
        m.LINKS.clear();m.connections.clear();x.xhttp_sessions.clear()
        m.LINKS[U]=dict(active=True,label='Demo',max_connections=1,created_at='2026-01-01',limit_bytes=0,used_bytes=0,variants=m.default_variants())
        self.c=dict(uuid=U,ip=A,bytes=0,last_seen=time.time());m.connections['c']=self.c
        self.client=httpx.AsyncClient(transport=httpx.ASGITransport(app=m.app),base_url='https://example.invalid')
        self.addAsyncCleanup(self.client.aclose)
        self.addAsyncCleanup(self.seats.stop)
    def node(self):
        cfg=dict(panel_role='slave',master_url='https://example.invalid',master_token='test-only')
        n=ip_slots.Seats(None,cfg,self.m.ip_account_limit,lambda:self.client)
        return ip_slots.Presence(n,self.clock)
    async def check(self, count):
        self.assertEqual((await self.m.get_stats())['online_users'],int(count>0))
        self.assertEqual((await self.m.list_links())['links'][0]['active_ips'], count)
    async def test_idle_open_stream_and_renewals(self):
        self.assertTrue(self.r.run('take',U,A,'holder',1))
        await self.check(0)
        self.p.traffic(self.c,10);await self.check(1)
        for increment in [15,14,1,60]:
            self.t+=increment
            self.c['last_seen']=time.time()
            self.p.traffic(self.c,0)
            if self.t < 1090:self.assertTrue(self.r.run('renew',U,A,'holder',1))
            await self.check(int(self.t<1030))
            if self.t==1030:
                self.assertEqual(self.r.run('counts'),{U:1})
                self.assertFalse(self.r.run('take',U,B,'other',1))
        self.p.traffic(self.c,1);await self.check(1)
    async def test_closed_stream_and_no_more_bytes(self):
        self.p.traffic(self.c,3);self.m.connections.clear();self.t+=30
        await self.check(0)
    async def test_multi_node_dedup_and_expiry(self):
        nodes=[self.node() for _ in range(17)]
        for n in nodes:n.traffic(self.c,12)
        await asyncio.gather(*(n.flush() for n in nodes));await self.check(1)
        self.t+=12
        self.m.LINKS[U]['max_connections']=2
        self.p.traffic(dict(uuid=U,ip=B),5);await self.check(2)
        self.assertEqual(await nodes[0].counts(),{U:2})
        self.t+=18;await self.check(1)
        self.t+=12;await self.check(0)
        self.assertEqual(await nodes[-1].counts(),{})
    async def test_two_users_same_ip(self):
        self.m.LINKS['second']=dict(self.m.LINKS[U])
        self.p.traffic(self.c,14);self.p.traffic(dict(uuid='second',ip=A),15)
        self.assertEqual((await self.m.get_stats())['online_users'],2)
        self.m.LINKS[U]['active']=False
        self.assertEqual((await self.m.get_stats())['online_users'],1)
    async def test_delayed_report_does_not_reset_window(self):
        n=self.node();n.traffic(self.c,18);self.t+=25
        await n.flush();await self.check(1)
        self.t+=5;await self.check(0)
        n.traffic(self.c,25);self.t+=60;await n.flush();await self.check(0)
    async def test_unavailable_counts(self):
        n=self.node();n.seats.cfg['master_url']='';self.assertIsNone(await n.counts())
        with patch.object(self.m,'presence',n):
            self.assertIsNone((await self.m.get_stats())['online_users'])
            self.assertIsNone((await self.m.list_links())['links'][0]['active_ips'])
    async def test_ws_traffic_up_and_down(self):
        ws=AsyncMock();ws.receive.side_effect=[{'type':'websocket.receive','bytes':b'abc'}, {'type':'websocket.disconnect'}]
        w=Mock();w.drain=AsyncMock()
        await self.m.ws_to_tcp(ws,w,'c',U);await self.check(1)
        self.t+=31;await self.check(0)
        reader=AsyncMock();reader.read.side_effect=[b'abc',b'']
        await self.m.tcp_to_ws(ws,reader,'c',U);await self.check(1)
        self.t+=31;await self.check(0)
    async def test_xhttp_download(self):
        q=asyncio.Queue();q.put_nowait(b'abc');q.put_nowait(None)
        gen=self.x._downstream_gen(dict(conn_id='c',down_q=q))
        self.assertEqual([part async for part in gen],[b'abc']);await self.check(1)
        self.t+=31;await self.check(0)
    async def test_xhttp_uploads(self):
        x=self.x
        w=Mock();w.drain=AsyncMock();w.transport.get_write_buffer_size.return_value=0
        sess=dict(writer=w,conn_id='c',next_seq=1,seq_buf={},closed=False)
        async def stream():yield b'data'
        request=Mock();request.stream=stream;request.body=AsyncMock(return_value=b'data')
        with patch.object(x,'ensure_reaper'),patch.object(x.ip_slots,'peer_ip',return_value=A),patch.object(x,'_get_or_create_session',AsyncMock(return_value=sess)):
            await x.packet_up_upload('vless',U,'sid',1,request);await self.check(1)
            self.t+=30;await self.check(0)
            await x.stream_up_upload('vless',U,'sid',request);await self.check(1)
            self.t+=30;await self.check(0)

if __name__=='__main__':unittest.main()
