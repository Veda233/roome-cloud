"""Local ringtone management. The helper only operates on numeric custom MP3 files."""
import asyncio
import hashlib
import hmac
import json
import os
import re
import secrets
import time
from pathlib import Path
from aiohttp import web

FIRST, LAST = 1001, 1999
MAX_BYTES = 5 * 1024 * 1024
def custom(n):
    return type(n) is int and FIRST <= n <= LAST

def refs(obj, n):
    if isinstance(obj, dict):
        return any(refs(v, n) for v in obj.values())
    if isinstance(obj, list):
        return any(refs(v, n) for v in obj)
    return type(obj) is int and obj == n

class Ringtones:
    def __init__(self, ip, exchange, same_origin, allowed, clients, folder='/data/ringtones'):
        self.ip, self.exchange, self.same_origin = ip, exchange, same_origin
        self.allowed, self.clients = allowed, clients
        self.folder = Path(folder)
        self.folder.mkdir(parents=True, exist_ok=True)
        key = self.folder / 'agent.key'
        if not key.exists():
            with key.open('x') as f:
                os.fchmod(f.fileno(), 0o600)
                f.write(secrets.token_hex(32))
        self.token = key.read_text().strip()
        self.inventory = set()
        self.last_seen = 0
        self.agent_ip = None
        self.job = None
        self.lock = asyncio.Lock()

    def guard(self, r, write=False):
        if not self.allowed(r.remote):
            raise web.HTTPForbidden()
        if write:
            self.same_origin(r)

    def agent_guard(self, r):
        self.guard(r)
        if not hmac.compare_digest(r.query.get('token', ''), self.token):
            raise web.HTTPForbidden()
        # Only the peer currently connected to the original device protocol.
        peers = {w.get_extra_info('peername')[0] for w in self.clients}
        if len(self.clients) != 1 or peers != {r.remote}:
            raise web.HTTPServiceUnavailable(text='等待小易唯一 TCP 连接')

    def online(self):
        return (self.agent_ip is not None and time.monotonic() - self.last_seen < 20
                and len(self.clients) == 1
                and {w.get_extra_info('peername')[0] for w in self.clients} == {self.agent_ip})

    def pending(self):
        return self.job and self.job['state'] in ('queued','running')

    async def read_config(self):
        if len(self.clients) != 1:
            raise web.HTTPServiceUnavailable(text='需要唯一的小易连接')
        reply = (await self.exchange(205, 0)).get('reply')
        if not isinstance(reply, dict) or reply.get('c') != 200:
            raise web.HTTPServiceUnavailable(text='205 读取失败；未修改配置')
        v = reply.get('v')
        if not isinstance(v, list) or len(v) != 1 or not isinstance(v[0], dict):
            raise web.HTTPBadGateway(text='205 返回结构异常')
        data = v[0]
        c, entries = data.get('config'), data.get('list')
        required = ('wakeup1_ring_id','wakeup2_ring_id','wakeup1_voice_id','wakeup2_voice_id',
                    'sleep1_voice_id','sleep2_voice_id','morning_greeting_id','holiday_blessing_id',
                    'daily_greeting_id','tell_hour_id')
        if (not isinstance(c, dict) or any(type(c.get(k)) is not int for k in required)
            or any(not isinstance(c.get(k),list) or any(type(v) is not int for v in c[k])
                   for k in ('wakeup1_music_ids','wakeup2_music_ids','sleep_aid_ids'))
            or not isinstance(entries, list) or any(not isinstance(x,dict) or type(x.get('id')) is not int
                  or not isinstance(x.get('url'),str) for x in entries)
            or len({x['id'] for x in entries}) != len(entries)):
            raise web.HTTPBadGateway(text='音乐配置不完整；拒绝覆盖')
        return data

    async def save_config(self, data):
        if len(json.dumps(data, ensure_ascii=False).encode()) > 8192:
            raise web.HTTPBadRequest(text='音乐列表过大')
        ack = await self.exchange(206, data)
        # A lost ACK alone does not mean the write failed. Always read back.
        actual = await self.read_config()
        if actual != data:
            raise web.HTTPBadGateway(text='206 回读不一致，请重新读取设备确认')
        return actual

    def public_job(self):
        return {k:v for k,v in self.job.items() if k in ('id','op','ring','state','message')} if self.job else None

    def require_agent(self):
        if not self.online():
            raise web.HTTPServiceUnavailable(text='本机文件助手未连接')
        if self.pending():
            raise web.HTTPConflict(text='已有文件操作，稍后再试')

    def check_idle(self):
        if self.pending():
            raise web.HTTPConflict(text='文件操作进行中')

    async def status(self, r):
        self.guard(r)
        return web.json_response({'agent':self.online(),'device':len(self.clients)==1,
                                  'job':self.public_job()},
                                 headers={'Cache-Control':'no-store'})

    async def state(self, r):
        self.guard(r)
        async with self.lock:
            data = await self.read_config()
            files = []
            entries = {x['id']:x for x in data['list'] if custom(x['id'])}
            for n in sorted(set(entries) | (self.inventory if self.online() else set())):
                meta = {}
                try:
                    meta = json.loads((self.folder/f'{n}.json').read_text())
                except (OSError,ValueError):
                    pass
                files.append({'id':n,'registered':n in entries,
                    'present':n in self.inventory if self.online() else None,
                    'used':refs(data['config'],n),'name':meta.get('name',f'{n}.mp3'),
                    'preview':(self.folder/f'{n}.mp3').is_file()})
            return web.json_response({'config':data['config'],'files':files,
                'agent':self.online(),'job':self.public_job()})

    async def select(self,r):
        self.guard(r,True)
        d = await r.json()
        alarm, n = d.get('alarm'), d.get('id')
        if type(alarm) is not int or alarm not in (1,2) or type(n) is not int:
            raise web.HTTPBadRequest(text='无效参数')
        async with self.lock:
            self.check_idle()
            data = await self.read_config()
            if not 141 <= n <= 150:
                if not custom(n) or not any(x['id']==n for x in data['list']):
                    raise web.HTTPBadRequest(text='铃声未登记')
                if self.online() and n not in self.inventory:
                    raise web.HTTPConflict(text='小易本机缺少此文件')
            data['config'][f'wakeup{alarm}_ring_id'] = n
            await self.save_config(data)
            return web.json_response({'ok':True})

    async def upload(self,r):
        self.guard(r,True)
        try:
            replace = int(r.query.get('replace','0'))
            sec = int(r.query.get('sec','0'))
        except ValueError:
            raise web.HTTPBadRequest(text='无效参数')
        if (replace and not custom(replace)) or not 0 <= sec <= 86400:
            raise web.HTTPBadRequest(text='无效编号或时长')
        raw = await r.read()
        if not 128 <= len(raw) <= MAX_BYTES or not (raw.startswith(b'ID3') or raw[0]==255 and raw[1]&224==224):
            raise web.HTTPBadRequest(text='请选择不超过 5 MiB 的 MP3')
        name = r.query.get('name','MP3')[:120]
        async with self.lock:
            self.require_agent()
            cfg = await self.read_config()
            reserved = {x['id'] for x in cfg['list']} | self.inventory
            if replace:
                if replace not in self.inventory:
                    raise web.HTTPConflict(text='要替换的设备文件不存在')
                n = replace
            else:
                n = next((v for v in range(FIRST,LAST+1) if v not in reserved and not refs(cfg['config'],v)), None)
                if n is None:
                    raise web.HTTPConflict(text='编号已满')
            jobid = secrets.token_hex(12)
            stage = self.folder/f'{jobid}.part'
            stage.write_bytes(raw)
            self.job = {'id':jobid, 'op':'replace' if replace else 'install', 'ring':n,
                        'md5':hashlib.md5(raw).hexdigest(),'state':'queued','name':name,
                        'size':(len(raw)+1023)//1024,'sec':sec,'stage':stage,
                        'message':'等待小易下载并校验'}
            return web.json_response(self.public_job())

    async def delete(self,r):
        self.guard(r,True)
        d = await r.json()
        n = d.get('id')
        if not custom(n):
            raise web.HTTPBadRequest(text='禁止删除原厂铃声')
        async with self.lock:
            self.require_agent()
            cfg = await self.read_config()
            if refs(cfg['config'],n):
                raise web.HTTPConflict(text='铃声仍被设备配置使用，请先切换')
            if n not in self.inventory:
                raise web.HTTPConflict(text='本机文件不存在；未执行删除')
            old = cfg['list']
            cfg['list'] = [x for x in old if x['id']!=n]
            if old != cfg['list']:
                await self.save_config(cfg)
            self.job = {'id':secrets.token_hex(12),'op':'delete','ring':n,
                        'state':'queued','message':'已解除登记，等待设备删除文件'}
            return web.json_response(self.public_job())

    async def setup_command(self,r):
        self.guard(r,True)
        url = f'http://{self.ip}:28688/ringtone-agent/setup?token={self.token}'
        command = f"umask 077; /bin/busybox wget -O /data/roome-ringtone-agent.sh '{url}' && /bin/busybox chmod 700 /data/roome-ringtone-agent.sh && /bin/busybox sh /data/roome-ringtone-agent.sh"
        return web.json_response({'command':command})

    async def setup(self,r):
        self.agent_guard(r)
        script = Path(__file__).with_name('ringtone-agent.sh').read_text()
        return web.Response(text=script.replace('@SERVER@',f'http://{self.ip}:28688')
                            .replace('@TOKEN@',self.token),content_type='text/plain')

    async def poll(self,r):
        self.agent_guard(r)
        inv = r.query.get('files','')
        if len(inv)>6000 or not re.fullmatch(r'[0-9,]*',inv):
            raise web.HTTPBadRequest()
        async with self.lock:
            self.inventory = {int(x) for x in inv.split(',') if x and custom(int(x))}
            self.last_seen = time.monotonic()
            self.agent_ip = r.remote
            j = self.job
            if not self.pending():
                return web.Response(text='idle')
            j['state'] = 'running'
            return web.Response(text=f"{j['id']} {j['op']} {j['ring']} {j.get('md5','-')}")

    async def transfer(self,r):
        self.agent_guard(r)
        j = self.job
        if not self.pending() or j['id']!=r.query.get('job') or j['op']=='delete':
            raise web.HTTPNotFound()
        return web.FileResponse(j['stage'],headers={'Content-Type':'audio/mpeg'})

    async def report(self,r):
        self.agent_guard(r)
        async with self.lock:
            j = self.job
            if not j or j['id']!=r.query.get('job'):
                raise web.HTTPNotFound()
            if not self.pending():
                return web.Response(text='ok')
            ok = r.query.get('ok')=='1'
            n = j['ring']
            if not ok:
                j.update(state='failed',message='设备文件操作失败；请检查剩余空间或网络')
                if j.get('stage'): j['stage'].unlink(missing_ok=True)
                return web.Response(text='ok')
            if j['op']=='delete':
                self.inventory.discard(n)
                for ext in ('mp3','json'):
                    (self.folder/f'{n}.{ext}').unlink(missing_ok=True)
                j.update(state='done',message='小易本机文件已删除')
            else:
                self.inventory.add(n)
                j['stage'].replace(self.folder/f'{n}.mp3')
                (self.folder/f'{n}.json').write_text(json.dumps({'name':j['name']},ensure_ascii=False))
                try:
                    cfg = await self.read_config()
                    entry = {'id':n,'url':f'/data/sys/./{n}.mp3','size':j['size'],'sec':j['sec']}
                    cfg['list'] = [x for x in cfg['list'] if x['id']!=n]+[entry]
                    await self.save_config(cfg)
                    j.update(state='done',message='设备文件 MD5 已校验，206 登记回读成功')
                except Exception:
                    j.update(state='failed',message='文件已安装，但 206 登记未确认；请检查设备配置')
            return web.Response(text='ok')

    async def preview(self,r):
        self.guard(r)
        n=int(r.match_info['id'])
        if not custom(n) or not (self.folder/f'{n}.mp3').is_file():
            raise web.HTTPNotFound()
        return web.FileResponse(self.folder/f'{n}.mp3',headers={'Content-Type':'audio/mpeg'})

    def routes(self, app):
        for method,path,handler in [
            ('GET','/ringtones',self.state),('GET','/ringtones/status',self.status),('POST','/ringtones/select',self.select),
            ('POST','/ringtones/upload',self.upload),('POST','/ringtones/delete',self.delete),
            ('POST','/ringtones/setup',self.setup_command),('GET','/ringtones/preview/{id:[0-9]+}.mp3',self.preview),
            ('GET','/ringtone-agent/setup',self.setup),('GET','/ringtone-agent/poll',self.poll),
            ('GET','/ringtone-agent/file',self.transfer),('GET','/ringtone-agent/report',self.report)]:
            app.router.add_route(method,path,handler)
