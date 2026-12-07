import asyncio, json, ssl, os, time, collections, logging, subprocess, ipaddress
from pathlib import Path
from aiohttp import web
logging.basicConfig(level=logging.INFO,format='%(asctime)s %(message)s')
IP=str(ipaddress.IPv4Address(os.getenv('ROOME_IP','192.168.50.236')))
DEVICE=str(ipaddress.IPv4Address(os.getenv('DEVICE_IP','192.168.50.24')))
TOKEN=os.getenv('ROOME_TOKEN','roome-local-token-2026')
logs=collections.deque(maxlen=200); clients=set(); decoder=json.JSONDecoder()
last_heartbeat=0; last_reply={}
HEARTBEAT_ACK=os.getenv('ROOME_HEARTBEAT_ACK','1')=='1'
AUTO_TIME=os.getenv('ROOME_AUTO_TIME','1')=='1'
def log(s):
    logs.append(f'{time.strftime("%H:%M:%S")} {s}'); logging.info(s)
def allowed(ip): return ip==DEVICE or ip=='127.0.0.1'
async def auth(r):
    if not allowed(r.remote): raise web.HTTPForbidden()
    log(f'认证请求 {r.method} {r.path} 参数名={list(r.query)}')
    return web.json_response({'access_token':TOKEN,'ssid':'ROOME_LOCAL_WIFI','server':IP})
async def tcp(reader,writer):
    global last_heartbeat
    ip=writer.get_extra_info('peername')[0]
    if not allowed(ip): writer.close(); return
    clients.add(writer); log(f'设备连接 {ip}'); buf=''
    import codecs
    utf=codecs.getincrementaldecoder('utf-8')(errors='replace')
    try:
        while data:=await reader.read(4096):
            buf+=utf.decode(data)
            if len(buf)>65536: break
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
                    if HEARTBEAT_ACK:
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
                            if isinstance(k,int): last_reply[k]=safe
    except asyncio.CancelledError: raise
    except Exception as e: log(f'TCP error: {type(e).__name__}: {e}')
    finally:
        clients.discard(writer); writer.close(); log('设备断开')
async def send(k,v):
    data=json.dumps({'k':[k],'v':[v]},separators=(',',':')).encode()
    for w in list(clients):
        try: w.write(data); await w.drain(); log('TX '+data.decode())
        except ConnectionError: clients.discard(w)
async def command(r):
    if r.headers.get('Origin') != f'{r.scheme}://{r.host}': raise web.HTTPForbidden()
    if not clients: raise web.HTTPServiceUnavailable(text='设备未连接')
    d=await r.json(); k=int(d['k']); v=d.get('v',0)
    if k==10: v=int(time.time())
    elif k==182: v=int(bool(v))
    elif k in (166,170): v=max(0,min(100,int(v)))
    elif k in (9,165,169,181): v=0
    else: raise web.HTTPBadRequest()
    await send(k,v); return web.json_response({'sent':True})
async def status(r): return web.json_response({'online':len(clients),'logs':list(logs),'last_heartbeat':last_heartbeat,'last_reply':last_reply,'version':'0.3'})
async def index(r): return web.FileResponse('/srv/index.html')
async def main():
    os.makedirs('/data',exist_ok=True)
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
        b=web.Application(); b.router.add_get('/',index); b.router.add_get('/status',status); b.router.add_post('/command',command); br=web.AppRunner(b,access_log=None); await br.setup(); await web.TCPSite(br,IP,28688).start()
        s=await asyncio.start_server(tcp,IP,9898); log('服务启动')
        async with s:
            code=await dns.wait()
            raise RuntimeError(f'DNS stopped: {code}')
    finally:
        if dns.returncode is None:
            dns.terminate()
            await dns.wait()
if __name__=='__main__': asyncio.run(main())
