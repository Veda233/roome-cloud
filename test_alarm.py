import asyncio
import copy
import json
import unittest
from aiohttp import web
from aiohttp.test_utils import TestClient, TestServer
from alarm import Alarms, FIELDS, packet, decode
import server

def fixture(n):
    return dict(wakeup_on=1,wakeup_hour=7 if n==1 else 23,wakeup_min=0 if n==1 else 30,
                wakeup_music_mode=0,wakeup_volume=30,wakeup_light_on=1,wakeup_brightness=90,
                wakeup_ai=1,snooze=5,sleep_on=0,sleep_hour=23,sleep_min=0,
                sleep_light_on=0,sleep_volume=50,repeat=254)

class AlarmTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.values={1:fixture(1),2:fixture(2)}
        self.calls=[];self.ignore=None
        async def exchange(p):
            self.calls.append(copy.deepcopy(p))
            self.assertEqual(p['k'][0],102);self.assertEqual(p['src'],4)
            self.assertEqual(len(p['k']),len(p['v']))
            n=p['v'][0]; out=[1]
            for k,v in zip(p['k'][1:],p['v'][1:]):
                f=next(f for f,(r,_,_) in FIELDS.items() if k in (r,r+1))
                if k%2:out.append(self.values[n][f])
                else:
                    if f!=self.ignore:self.values[n][f]=v
                    out.append(0)
            return {**p,'v':out,'c':200}
        def same_origin(r):
            if r.headers.get('Origin')!='http://test':raise web.HTTPForbidden()
        m=Alarms(exchange,lambda ip:True,same_origin,{object()})
        app=web.Application();m.routes(app)
        self.c=TestClient(TestServer(app));await self.c.start_server()
        self.h={'Origin':'http://test'}
    async def asyncTearDown(self):
        await self.c.close()
    async def save(self,n,changes,baseline=None):
        return await self.c.post('/alarms/'+str(n),json={'changes':changes,'baseline':baseline or fixture(n),'confirm':True},headers=self.h)
    async def test_read_both(self):
        for n in (1,2):
            r=await self.c.get('/alarms/'+str(n));self.assertEqual(r.status,200)
            self.assertEqual((await r.json())['values'],fixture(n))
        self.assertEqual(self.calls[0],{'k':[102]+list(range(103,132,2)), 'v':[1]+[0]*15,'src':4})
    async def test_write_only_changed_and_verify(self):
        r=await self.save(1,{'wakeup_hour':8,'wakeup_volume':25,'repeat':62})
        self.assertEqual(r.status,200,await r.text())
        self.assertEqual(self.calls[1],{'k':[102,106,112,132],'v':[1,8,25,62],'src':4})
        self.assertEqual(self.values[2],fixture(2));self.assertEqual(self.values[1]['wakeup_music_mode'],0)
        self.assertEqual(len(self.calls),3)
    async def test_reject_stale_or_unknown(self):
        self.values[1]['wakeup_hour']=9
        r=await self.save(1,{'wakeup_hour':8});self.assertEqual(r.status,409);self.assertEqual(len(self.calls),1)
        r=await self.save(1,{'wakeup_music_mode':1});self.assertEqual(r.status,400)
        r=await self.save(1,{'wakeup_hour':24});self.assertEqual(r.status,400)
        r=await self.save(1,{'wakeup_on':True});self.assertEqual(r.status,400)
    async def test_partial_mismatch(self):
        self.ignore='wakeup_volume'
        r=await self.save(2,{'wakeup_hour':6,'wakeup_volume':20});self.assertEqual(r.status,409)
        d=await r.json();self.assertEqual(d['mismatch'],['wakeup_volume']);self.assertEqual(d['values']['wakeup_hour'],6)

class TcpTest(unittest.IsolatedAsyncioTestCase):
    async def test_correlation(self):
        # Real local stream and protocol receiver; emulate firmware echoing src/sn.
        listener=await asyncio.start_server(server.tcp,'127.0.0.1',0)
        rd,wr=await asyncio.open_connection('127.0.0.1',listener.sockets[0].getsockname()[1])
        try:
            for _ in range(30):
                if server.clients:break
                await asyncio.sleep(.01)
            req=packet(1,['wakeup_hour'])
            task=asyncio.create_task(server.exchange_alarm(req))
            wire=json.loads(await asyncio.wait_for(rd.read(4096),2))
            self.assertEqual(wire['k'],[102,105]);self.assertEqual(wire['v'],[1,0]);self.assertEqual(wire['src'],4)
            wr.write(json.dumps({**wire,'sn':'stale','v':[1,99],'c':200}).encode());await wr.drain()
            await asyncio.sleep(.02);self.assertFalse(task.done())
            wr.write(json.dumps({**wire,'v':[1,7],'c':200}).encode());await wr.drain()
            self.assertEqual(decode(await asyncio.wait_for(task,2),req),[7])
            task=asyncio.create_task(server.exchange(205,0))
            wire=json.loads(await asyncio.wait_for(rd.read(4096),2))
            wr.write(json.dumps({**wire,'v':[{'config':{},'list':[]}],'c':200}).encode());await wr.drain()
            self.assertTrue((await asyncio.wait_for(task,2))['sent'])
        finally:
            wr.close();await wr.wait_closed();listener.close();await listener.wait_closed()
            for _ in range(30):
                if not server.clients:break
                await asyncio.sleep(.01)

if __name__=='__main__':unittest.main()
