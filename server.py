import asyncio, json, ssl, os, time, collections, logging, subprocess, ipaddress
from pathlib import Path
from aiohttp import web
logging.basicConfig(level=logging.INFO,format='%(asctime)s %(message)s')
IP=str(ipaddress.IPv4Address(os.getenv('ROOME_IP','192.168.50.236')))
DEVICE=str(ipaddress.IPv4Address(os.getenv('DEVICE_IP','192.168.50.24')))
TOKEN=os.getenv('ROOME_TOKEN','roome-local-token-2026')
logs=collections.deque(maxlen=200); clients=set(); decoder=json.JSONDecoder()
def log(s):
    logs.append(f'{time.strftime("%H:%M:%S")} {s}'); logging.info(s)
def allowed(ip): return ip==DEVICE or ip=='127.0.0.1'
async def auth(r):
    if not allowed(r.remote): raise web.HTTPForbidden()
    log(f'认证请求 {r.method} {r.path} 参数名={list(r.query)}')
    return web.json_response({'access_token':TOKEN,'ssid':'ROOME_LOCAL_WIFI','server':IP})
async def tcp(reader,writer):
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
                buf=buf[end:]; log('RX '+json.dumps(obj,ensure_ascii=False))
    except (ConnectionError, asyncio.CancelledError): pass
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
    elif k==182: v=bool(v)
    elif k in (166,170): v=max(0,min(100,int(v)))
    elif k in (9,165,169,181): v=0
    else: raise web.HTTPBadRequest()
    await send(k,v); return web.json_response({'sent':True})
async def status(r): return web.json_response({'online':len(clients),'logs':list(logs)})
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
    dns=await asyncio.create_subprocess_exec('/usr/local/bin/coredns','-conf','/tmp/Corefile')
    try:
        a=web.Application(); a.router.add_route('*','/authDevice',auth); ar=web.AppRunner(a); await ar.setup(); await web.TCPSite(ar,IP,443,ssl_context=ctx).start()
        b=web.Application(); b.router.add_get('/',index); b.router.add_get('/status',status); b.router.add_post('/command',command); br=web.AppRunner(b); await br.setup(); await web.TCPSite(br,IP,28688).start()
        s=await asyncio.start_server(tcp,IP,9898); log('服务启动')
        async with s:
            code=await dns.wait()
            raise RuntimeError(f'DNS stopped: {code}')
    finally:
        if dns.returncode is None:
            dns.terminate()
            await dns.wait()
if __name__=='__main__': asyncio.run(main())
