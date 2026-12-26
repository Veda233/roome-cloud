import asyncio, json, ssl, os, time, collections, logging, subprocess, ipaddress, secrets
from pathlib import Path
from aiohttp import web
from ringtone import Ringtones
from alarm import Alarms
logging.basicConfig(level=logging.INFO,format='%(asctime)s %(message)s')
IP=str(ipaddress.IPv4Address(os.getenv('ROOME_IP','192.168.50.236')))
DEVICE=str(ipaddress.IPv4Address(os.getenv('DEVICE_IP','192.168.50.24')))
DEVICE_NETWORK=ipaddress.ip_network(os.getenv('DEVICE_NETWORK','192.168.50.0/24'),strict=False)
TOKEN=os.getenv('ROOME_TOKEN','roome-local-token-2026')
logs=collections.deque(maxlen=200); clients=set(); decoder=json.JSONDecoder()
last_heartbeat=0; last_reply={}
reply_waiters={}; command_lock=asyncio.Lock(); control_lock=asyncio.Lock()
MUSIC=Path('/data/music')
ALARM_READ=set(range(103,132,2)); ALARM_WRITE=set(range(104,133,2))
LOGIN_ACK=os.getenv('ROOME_LOGIN_ACK',os.getenv('ROOME_HEARTBEAT_ACK','1'))=='1'
HEARTBEAT_ACK=os.getenv('ROOME_HEARTBEAT_ACK','1')=='1'
AUTO_TIME=os.getenv('ROOME_AUTO_TIME','1')=='1'
def log(s):
    logs.append(f'{time.strftime("%H:%M:%S")} {s}'); logging.info(s)
def allowed(ip):
    try: return ipaddress.ip_address(ip) in DEVICE_NETWORK or ipaddress.ip_address(ip).is_loopback
    except ValueError: return False
async def auth(r):
    if not allowed(r.remote): raise web.HTTPForbidden()
    if r.query.get('d') != os.getenv('ROOME_DEVICE_CODE','a0191e63'):
        log(f'拒绝未知设备认证 {r.remote}')
        raise web.HTTPForbidden()
    log(f'认证请求 {r.method} {r.path} 来源={r.remote} 参数名={list(r.query)}')
    return web.json_response({'access_token':TOKEN,'ssid':'ROOME_LOCAL_WIFI','server':IP})
async def tcp(reader,writer):
    global last_heartbeat
    ip=writer.get_extra_info('peername')[0]
    if not allowed(ip): writer.close(); return
    clients.add(writer); connected_at=time.monotonic(); close_reason='unknown'; log(f'设备连接 {ip} peer={writer.get_extra_info("peername")}'); buf=''
    import codecs
    utf=codecs.getincrementaldecoder('utf-8')(errors='replace')
    try:
        while True:
            data=await reader.read(4096)
            if not data:
                close_reason=f'EOF from peer, at_eof={reader.at_eof()}'
                break
            buf+=utf.decode(data)
            if len(buf)>65536:
                close_reason=f'buffer overflow {len(buf)} bytes'
                break
            while buf.strip():
                buf=buf.lstrip()
                try: obj,end=decoder.raw_decode(buf)
                except json.JSONDecodeError: break
                buf=buf[end:]
                if not isinstance(obj,dict): continue
                keys=obj.get('k',[])
                if not isinstance(keys,list): continue
                if 1 in keys and 'c' not in obj:
                    log('设备登录 (token hidden)')
                    if LOGIN_ACK:
                        writer.write(b'{"k":[1],"v":[0],"c":200}')
                        await writer.drain()
                        log('TX experimental login ACK')
                    if AUTO_TIME:
                        writer.write(json.dumps({'k':[10],'v':[int(time.time())]},separators=(',',':')).encode())
                        await writer.drain()
                        log('TX automatic time sync')
                elif 2 in keys and 'c' not in obj:
                    last_heartbeat=time.time()
                    log('RX heartbeat')
                    if HEARTBEAT_ACK:
                        writer.write(b'{"k":[2],"v":[0],"c":200}')
                        await writer.drain()
                        log('TX experimental heartbeat ACK')
                else:
                    safe={k:v for k,v in obj.items() if k not in ('t','sn','token','access_token')}
                    log('RX '+json.dumps(safe,ensure_ascii=False))
                    if 'c' in obj:
                        for k in keys:
                            if isinstance(k,int):
                                last_reply[k]=safe
                        if all(type(k) is int for k in keys):
                            pending=reply_waiters.get(tuple(keys))
                            if pending:
                                future,src,sn,target=pending
                                if (not future.done() and (target is None or target is writer)
                                    and (src is None or obj.get('src')==src)
                                    and (sn is None or obj.get('sn')==sn)):
                                    future.set_result(safe)
    except asyncio.CancelledError:
        close_reason='server task cancelled'
        raise
    except Exception as e:
        close_reason=f'{type(e).__name__}: {e}'
        log(f'TCP error: {close_reason}')
    finally:
        elapsed=time.monotonic()-connected_at
        clients.discard(writer)
        writer.close()
        log(f'设备断开 ip={ip} duration={elapsed:.1f}s reason={close_reason} remaining_clients={len(clients)}')
async def send_packet(packet, target=None):
    data=json.dumps(packet,separators=(',',':')).encode()
    for w in ([target] if target is not None else list(clients)):
        try: w.write(data); await w.drain(); log('TX '+data.decode())
        except ConnectionError: clients.discard(w)
def same_origin(r):
    if r.headers.get('Origin') != f'{r.scheme}://{r.host}': raise web.HTTPForbidden()
async def exchange_packet(packet, strict=False):
    async with command_lock:
        if not clients or (strict and len(clients)!=1):
            raise web.HTTPServiceUnavailable(text='设备未连接或设备连接不唯一')
        packet=dict(packet)
        target=next(iter(clients)) if strict else None
        # HI_Conn_HandleRecv reuses the input JSON when replying; echo sn for correlation.
        if strict: packet['sn']=secrets.token_hex(8)
        keys=tuple(packet['k'])
        future=asyncio.get_running_loop().create_future()
        reply_waiters[keys]=(future,packet.get('src'),packet.get('sn'),target)
        try:
            await send_packet(packet,target)
            try: return await asyncio.wait_for(future,5)
            except asyncio.TimeoutError: return None
        finally: reply_waiters.pop(keys,None)
async def exchange(k,v):
    return {'sent':True,'reply':await exchange_packet({'k':[k],'v':[v]})}
async def exchange_alarm(packet):
    return await exchange_packet(packet,strict=True)
async def lab(r):
    same_origin(r)
    d=await r.json(); k=d.get('k'); v=d.get('v')
    if type(k) is not int or k not in ALARM_READ|ALARM_WRITE|{202,205,206,210,213,214}: raise web.HTTPBadRequest(text='Unsupported command')
    if k in ALARM_READ|ALARM_WRITE: raise web.HTTPBadRequest(text='请使用闹钟管理接口（需要 102 和 src）')
    if k in {206,210,202,214} and d.get('confirm') is not True: raise web.HTTPBadRequest(text='Explicit confirmation required')
    if k==214 and (type(v) is not int or not 0<=v<=100): raise web.HTTPBadRequest(text='音量必须是 0–100 的整数')
    if len(json.dumps(v).encode())>8192: raise web.HTTPBadRequest(text='Payload too large')
    if k in (205,206) and 'ringtones' in r.app:
        async with r.app['ringtones'].lock:
            if k==206: r.app['ringtones'].check_idle()
            return web.json_response(await exchange(k,v))
    return web.json_response(await exchange(k,v))
async def music_list(r):
    return web.json_response([{'id':int(p.stem),'size':p.stat().st_size,'url':f'http://{IP}:28688/music/{p.name}'} for p in sorted(MUSIC.glob('*.mp3')) if p.stem.isdigit()])
async def music_upload(r):
    same_origin(r)
    try: n=int(r.query.get('id','0'))
    except ValueError: raise web.HTTPBadRequest(text='Invalid ID')
    if not 151<=n<=199: raise web.HTTPBadRequest(text='ID must be 151-199')
    target=MUSIC/f'{n}.mp3'
    if target.exists(): raise web.HTTPConflict(text='ID already exists')
    data=await r.read()
    if not 128<=len(data)<=5*1024*1024: raise web.HTTPBadRequest(text='MP3 size must be 128 bytes to 5 MiB')
    if not (data.startswith(b'ID3') or (data[0]==255 and data[1]&224==224)): raise web.HTTPBadRequest(text='Not an MP3 header')
    try:
        with target.open('xb') as out: out.write(data)
    except FileExistsError: raise web.HTTPConflict(text='ID already exists')
    return web.json_response({'id':n,'url':f'http://{IP}:28688/music/{n}.mp3'})
async def music_file(r):
    n=r.match_info['id']
    if not n.isdigit() or not 151<=int(n)<=199: raise web.HTTPNotFound()
    path=MUSIC/f'{int(n)}.mp3'
    if not path.is_file(): raise web.HTTPNotFound()
    return web.FileResponse(path,headers={'Content-Type':'audio/mpeg'})
CONTROL_READS={163:(0,1),165:(1,4),213:(0,100)}
CONTROL_WRITES={164:(163,0,1),166:(165,1,4),214:(213,0,100)}

async def read_control(k):
    data=await exchange(k,0)
    r=data.get('reply')
    v=r.get('v') if isinstance(r,dict) else None
    lo,hi=CONTROL_READS[k]
    if (not isinstance(r,dict) or r.get('c')!=200 or r.get('k')!=[k]
        or not isinstance(v,list) or len(v)!=1 or type(v[0]) is not int or not lo<=v[0]<=hi):
        raise web.HTTPBadGateway(text='设备未返回有效的 '+str(k)+' 读取值')
    return data,v[0]

async def write_control(k,v):
    read_k,lo,hi=CONTROL_WRITES[k]
    if type(v) is not int or not lo<=v<=hi:
        raise web.HTTPBadRequest(text=f'指令 {k} 的有效值为 {lo}–{hi}（整数）')
    # 166 is an explicit choice of manual brightness. Automatic mode can override it.
    if k==166:
        _,auto=await read_control(163)
        if auto:
            await exchange(164,0)
            _,auto=await read_control(163)
            if auto!=0:
                raise web.HTTPConflict(text='自动亮度未关闭，未发送手动亮度')
    await exchange(k,v)
    data,actual=await read_control(read_k)
    if actual!=v:
        raise web.HTTPConflict(text=f'设备回读为 {actual}，与设置值 {v} 不同')
    return {**data,'value':actual,'verified':True}

async def command(r):
    same_origin(r)
    if not clients: raise web.HTTPServiceUnavailable(text='设备未连接')
    d=await r.json(); k=d.get('k'); v=d.get('v',0)
    if type(k) is not int: raise web.HTTPBadRequest(text='无效指令')
    if k in CONTROL_READS or k in CONTROL_WRITES:
        if len(clients)!=1: raise web.HTTPServiceUnavailable(text='需要唯一的小易连接')
        async with control_lock:
            if k in CONTROL_READS:
                data,value=await read_control(k)
                return web.json_response({**data,'value':value})
            return web.json_response(await write_control(k,v))
    if k==10: v=int(time.time())
    elif k==182: v=int(bool(v))
    elif k==170:
        if type(v) is not int or not 0<=v<=100:
            raise web.HTTPBadRequest(text='灯光亮度必须是 0–100 的整数')
    elif k in (9,169,181): v=0
    else: raise web.HTTPBadRequest()
    return web.json_response(await exchange(k,v))
async def status(r): return web.json_response({'online':len(clients),'logs':list(logs),'last_heartbeat':last_heartbeat,'last_reply':last_reply,'version':'0.6.2'})
async def index(r): return web.FileResponse('/srv/index.html')
async def main():
    os.makedirs('/data',exist_ok=True)
    MUSIC.mkdir(exist_ok=True)
    if not os.path.exists('/data/key.pem') or not os.path.exists('/data/cert.pem'):
        subprocess.run(['openssl','req','-x509','-newkey','rsa:2048','-nodes','-days','3650','-subj','/CN=io.myroome.com','-keyout','/data/key.pem','-out','/data/cert.pem'],check=True,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
    ctx=ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER); ctx.minimum_version=ssl.TLSVersion.TLSv1; ctx.set_ciphers('DEFAULT:@SECLEVEL=0'); ctx.load_cert_chain('/data/cert.pem','/data/key.pem')
    upstream=[str(ipaddress.IPv4Address(x)) for x in os.getenv('DNS_UPSTREAM','223.5.5.5 114.114.114.114').split()]
    if not upstream or IP in upstream: raise ValueError('Invalid DNS upstream')
    Path('/tmp/Corefile').write_text(f"""myroome.com:53 {{
    bind {IP}
    hosts {{
        {IP} io.myroome.com
        {IP} device-0.myroome.com
    }}
    log
    errors
}}
.:53 {{
    bind {IP}
    forward . {' '.join(upstream)}
    cache 300
    errors
}}
""")
    loop=asyncio.get_running_loop()
    def diagnose(loop, context):
        exc=context.get('exception')
        if isinstance(exc,ssl.SSLError): log(f'TLS error: {exc}')
        else: loop.default_exception_handler(context)
    loop.set_exception_handler(diagnose)
    dns=await asyncio.create_subprocess_exec('/usr/local/bin/coredns','-conf','/tmp/Corefile')
    try:
        a=web.Application(); a.router.add_route('*','/authDevice',auth); ar=web.AppRunner(a,access_log=None); await ar.setup(); await web.TCPSite(ar,IP,443,ssl_context=ctx).start()
        b=web.Application(client_max_size=5*1024*1024); b.router.add_get('/',index); b.router.add_get('/status',status); b.router.add_post('/command',command); b.router.add_post('/lab',lab); b.router.add_get('/music',music_list); b.router.add_post('/music',music_upload); b.router.add_get('/music/{id}.mp3',music_file); b['ringtones']=Ringtones(IP,exchange,same_origin,allowed,clients); b['ringtones'].routes(b); Alarms(exchange_alarm,allowed,same_origin,clients).routes(b); br=web.AppRunner(b,access_log=None); await br.setup(); await web.TCPSite(br,IP,28688).start()
        s=await asyncio.start_server(tcp,IP,9898); log('服务启动')
        async with s:
            code=await dns.wait()
            raise RuntimeError(f'DNS stopped: {code}')
    finally:
        if dns.returncode is None:
            dns.terminate()
            await dns.wait()
if __name__=='__main__': asyncio.run(main())
