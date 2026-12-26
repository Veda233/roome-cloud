"""XY-1 alarm packet format, reconstructed from libhomi.so."""
import asyncio
from aiohttp import web

# Field names match config-clock-user.json; codes are read commands, write = read+1.
FIELDS = {
    'wakeup_on': (103,0,1), 'wakeup_hour': (105,0,23), 'wakeup_min': (107,0,59),
    'wakeup_music_mode': (109,0,255), 'wakeup_volume': (111,0,100),
    'wakeup_light_on': (113,0,1), 'wakeup_brightness': (115,0,100),
    'wakeup_ai': (117,0,1), 'snooze': (119,0,60),
    'sleep_on': (121,0,1), 'sleep_hour': (123,0,23), 'sleep_min': (125,0,59),
    'sleep_light_on': (127,0,1), 'sleep_volume': (129,0,100), 'repeat': (131,0,255),
}
# Music mode semantics are not confirmed; changing it could affect custom ringtone playback.
WRITABLE = set(FIELDS) - {'wakeup_music_mode'}

def alarm_number(n):
    if type(n) is not int or n not in (1,2):
        raise web.HTTPBadRequest(text='闹钟编号必须为 1 或 2')
    return n

def valid(field, value):
    _, low, high = FIELDS[field]
    return type(value) is int and low <= value <= high

def packet(n, fields, changes=None):
    alarm_number(n)
    if changes is None:
        return {'k':[102]+[FIELDS[f][0] for f in fields],
                'v':[n]+[0]*len(fields),'src':4}
    return {'k':[102]+[FIELDS[f][0]+1 for f in fields],
            'v':[n]+[changes[f] for f in fields],'src':4}

def decode(reply, request):
    if not isinstance(reply,dict) or reply.get('c')!=200 or reply.get('k')!=request['k'] or reply.get('src')!=request['src']:
        raise web.HTTPBadGateway(text='未收到匹配的闹钟回复')
    v=reply.get('v')
    if not isinstance(v,list) or len(v)!=len(request['k']) or any(type(x) is not int for x in v) or v[0]!=1:
        raise web.HTTPBadGateway(text='闹钟回复格式异常')
    return v[1:]

class Alarms:
    def __init__(self, exchange, allowed, same_origin, clients):
        self.exchange, self.allowed, self.same_origin, self.clients = exchange, allowed, same_origin, clients
        self.lock=asyncio.Lock()

    def guard(self,r,write=False):
        if not self.allowed(r.remote):
            raise web.HTTPForbidden()
        if write: self.same_origin(r)
        if len(self.clients)!=1:
            raise web.HTTPServiceUnavailable(text='需要唯一的小易连接')

    async def read(self,n):
        fields=list(FIELDS)
        req=packet(n,fields)
        reply=await self.exchange(req)
        result=dict(zip(fields,decode(reply,req)))
        # Unknown / out-of-range field values may be displayed as raw state but cannot
        # be changed via a normal editor until explicitly understood.
        return result

    async def get(self,r):
        self.guard(r)
        n=alarm_number(int(r.match_info['n']))
        async with self.lock:
            result=await self.read(n)
        return web.json_response({'alarm':n,'values':result})

    async def save(self,r):
        self.guard(r,True)
        n=alarm_number(int(r.match_info['n']))
        d=await r.json()
        if not isinstance(d,dict) or d.get('confirm') is not True:
            raise web.HTTPBadRequest(text='需要确认保存')
        changes, baseline=d.get('changes'),d.get('baseline')
        if not isinstance(changes,dict) or not changes or not isinstance(baseline,dict):
            raise web.HTTPBadRequest(text='请先读取闹钟')
        if any(f not in WRITABLE or not valid(f,v) or f not in baseline or type(baseline[f]) is not int for f,v in changes.items()):
            raise web.HTTPBadRequest(text='包含无效或暂不允许修改的字段')
        async with self.lock:
            before=await self.read(n)
            if any(before[f]!=baseline[f] for f in changes):
                return web.json_response({'ok':False,'error':'闹钟已被其他操作修改，请重新读取','values':before},status=409)
            changed=[f for f in FIELDS if f in changes and changes[f]!=before[f]]
            if not changed: return web.json_response({'ok':True,'values':before})
            # Disabling before time edits / enabling after them reduces transient alarms.
            for f in ('wakeup_on','sleep_on'):
                if f in changed:
                    changed.remove(f)
                    changed.insert(0,f) if changes[f]==0 else changed.append(f)
            req=packet(n,changed,changes)
            ack_error=None
            try:
                ack=decode(await self.exchange(req),req)
                if any(x!=0 for x in ack): ack_error='设备返回非零写入状态'
            except web.HTTPException:
                ack_error='写入回复未确认'
            # Never report success from a 200 ACK alone, and never blindly resend.
            after=await self.read(n)
            mismatch=[f for f in changed if after[f]!=changes[f]]
            if mismatch:
                return web.json_response({'ok':False,'error':'回读不一致，可能已部分修改；请检查设备','mismatch':mismatch,'values':after},status=409)
            return web.json_response({'ok':True,'values':after,'warning':ack_error})

    def routes(self,app):
        app.router.add_get('/alarms/{n:[12]}',self.get)
        app.router.add_post('/alarms/{n:[12]}',self.save)
