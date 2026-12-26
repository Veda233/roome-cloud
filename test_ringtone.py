import copy
import hashlib
import tempfile
import unittest
from pathlib import Path
from aiohttp import web
from aiohttp.test_utils import TestClient, TestServer
from ringtone import Ringtones

class Peer:
    def get_extra_info(self,k): return ('127.0.0.1',9898)

class TestRingtones(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.cfg={'config':{k:121 for k in ('wakeup1_voice_id','wakeup2_voice_id','sleep1_voice_id','sleep2_voice_id','morning_greeting_id','holiday_blessing_id','daily_greeting_id','tell_hour_id')},'list':[{'id':121,'url':'http://example.invalid/121.mp3','size':148,'sec':36},{'id':1001,'url':'/data/sys/./1001.mp3','size':3174,'sec':203}]}
        self.cfg['config'].update(wakeup1_ring_id=1001,wakeup2_ring_id=142,sleep_aid_ids=[121],wakeup1_music_ids=[121],wakeup2_music_ids=[121])
        self.orig=copy.deepcopy(self.cfg)
        self.calls=[]
        async def exchange(k,v):
            self.calls.append(k)
            if k==206:self.cfg=copy.deepcopy(v)
            return {'reply':{'c':200,'v':[copy.deepcopy(self.cfg) if k==205 else 1]}}
        def same_origin(r):
            if r.headers.get('Origin')!='http://local':raise web.HTTPForbidden()
        self.rt=Ringtones('127.0.0.1',exchange,same_origin,lambda ip:ip=='127.0.0.1',{Peer()},self.tmp.name)
        app=web.Application(client_max_size=5*1024*1024)
        self.rt.routes(app);self.c=TestClient(TestServer(app));await self.c.start_server()
        self.h={'Origin':'http://local'}
        self.token=self.rt.token
    async def asyncTearDown(self):
        await self.c.close();self.tmp.cleanup()
    async def poll(self,files='1001'):
        r=await self.c.get('/ringtone-agent/poll',params={'token':self.token,'files':files})
        self.assertEqual(r.status,200)
        return await r.text()
    async def report(self,job,ok='1'):
        r=await self.c.get('/ringtone-agent/report',params={'token':self.token,'job':job,'ok':ok});self.assertEqual(r.status,200)
    async def upload(self,replace=0):
        raw=b'ID3'+b'x'*200
        r=await self.c.post('/ringtones/upload',params={'replace':replace,'sec':10,'name':'custom.mp3'},data=raw,headers=self.h)
        self.assertEqual(r.status,200,await r.text())
        j=await r.json()
        return j,raw
    async def test_install_select_replace_delete(self):
        await self.poll()
        j,raw=await self.upload()
        self.assertEqual(j['ring'],1002)
        self.assertEqual(await self.poll(),f"{j['id']} install 1002 {hashlib.md5(raw).hexdigest()}")
        r=await self.c.get('/ringtone-agent/file',params={'token':self.token,'job':j['id']})
        self.assertEqual(await r.read(),raw)
        await self.report(j['id'])
        self.assertEqual(self.rt.job['state'],'done')
        self.assertEqual(self.cfg['config'],self.orig['config'])
        self.assertEqual(self.cfg['list'][:2],self.orig['list'])
        self.assertEqual(self.cfg['list'][-1]['url'],'/data/sys/./1002.mp3')
        await self.poll('1002,1001')
        r=await self.c.post('/ringtones/select',json={'alarm':2,'id':1002},headers=self.h);self.assertEqual(r.status,200)
        r=await self.c.post('/ringtones/delete',json={'id':1002},headers=self.h);self.assertEqual(r.status,409)
        r=await self.c.post('/ringtones/delete',json={'id':141},headers=self.h);self.assertEqual(r.status,400)
        j,raw=await self.upload(1002);await self.report(j['id'])
        self.assertEqual(self.cfg['config']['wakeup2_ring_id'],1002)
        r=await self.c.post('/ringtones/select',json={'alarm':2,'id':142},headers=self.h);self.assertEqual(r.status,200)
        r=await self.c.post('/ringtones/delete',json={'id':1002},headers=self.h);self.assertEqual(r.status,200);j=await r.json()
        await self.report(j['id'])
        self.assertEqual(self.cfg['config'],self.orig['config'])
        self.assertEqual(self.cfg['list'],self.orig['list'])
        self.assertFalse((Path(self.tmp.name)/'1002.mp3').exists())
    async def test_failure_and_auth(self):
        r=await self.c.get('/ringtone-agent/poll',params={'token':'bad'});self.assertEqual(r.status,403)
        r=await self.c.post('/ringtones/select',json={'alarm':1,'id':142});self.assertEqual(r.status,403)
        await self.poll()
        j,_=await self.upload()
        await self.report(j['id'],'0')
        self.assertEqual(self.cfg,self.orig)
        self.assertEqual(self.rt.job['state'],'failed')
        self.assertNotIn(206,self.calls)
    async def test_status_and_large_chinese_upload(self):
        r=await self.c.get('/ringtones/status')
        self.assertEqual(await r.json(),{'agent':False,'device':True,'job':None})
        self.assertEqual(self.calls,[])
        await self.poll()
        r=await self.c.get('/ringtones/status')
        self.assertTrue((await r.json())['agent'])
        self.assertEqual(self.calls,[])
        raw=b'ID3'+b'x'*(4300000-3)
        r=await self.c.post('/ringtones/upload',params={'name':'早安铃声.mp3','sec':203},data=raw,headers=self.h)
        self.assertEqual(r.status,200,await r.text())
        j=await r.json()
        await self.poll()
        await self.report(j['id'])
        r=await self.c.get('/ringtones/status')
        self.assertEqual((await r.json())['job']['state'],'done')
        r=await self.c.get('/ringtones')
        self.assertIn('早安铃声.mp3',[f['name'] for f in (await r.json())['files']])
        self.rt.clients.clear()
        r=await self.c.get('/ringtones/status')
        status=await r.json()
        self.assertFalse(status['device'])
        self.assertFalse(status['agent'])

    async def test_setup_and_inventory(self):
        r=await self.c.post('/ringtones/setup',json={},headers=self.h);self.assertEqual(r.status,200)
        self.assertIn(self.token,(await r.json())['command'])
        r=await self.c.get('/ringtone-agent/setup',params={'token':self.token});self.assertEqual(r.status,200)
        script=await r.text();self.assertIn(self.token,script);self.assertNotIn('@TOKEN@',script)
        await self.poll('1001,1003,141')
        r=await self.c.get('/ringtones');data=await r.json()
        self.assertEqual([x['id'] for x in data['files']],[1001,1003])
        self.assertTrue(data['files'][0]['used'])
        self.assertFalse(data['files'][1]['registered'])

if __name__=='__main__':unittest.main()
