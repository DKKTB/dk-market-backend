"""Read-only public market API. Never serves the Local DK directory or user data."""
import os, json, time, re, threading, logging, gzip
from collections import OrderedDict, deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit, parse_qs
import data_sources as ds, data_library, pine_sources, pine_intraday, cex_data, crypto_catalog, dex_data, pine_local_libraries

ORIGINS=frozenset(x.strip() for x in os.getenv('DK_ALLOWED_ORIGINS','https://dk.dkc369.space,https://dk.dkc369.workers.dev,http://127.0.0.1:8765,http://localhost:8765').split(',') if x.strip())
ROUTES={
 '/api/bce/volume':(set(),set(),lambda p:pine_sources.bce_volume(),3600),
 '/api/series':({'symbol'},set(),lambda p:ds.series(p['symbol']),300),
 '/api/pine/daily':({'symbol'},set(),lambda p:pine_sources.daily(p['symbol']),300),
 '/api/pine/intraday':({'symbol','frame','start','end'},{'partial','format','sparse'},lambda p:pine_intraday.history(p['symbol'],p['frame'],int(p['start']),int(p['end']),allow_prefix=p.get('partial')=='1',compact=p.get('format')=='compact',allow_sparse=p.get('sparse')=='1'),300),
 '/api/cex/candles':({'symbol','frame'},{'end','recent'},lambda p:cex_data.candles(p['symbol'],p['frame'],p.get('end'),p.get('recent')=='1'),8),
 '/api/cex/catalog':(set(),set(),lambda p:crypto_catalog.refresh(),300),
 '/api/dex/resolve':({'pool'},{'chain'},lambda p:dex_data.resolve(p['pool'],p.get('chain','solana')),60),
 '/api/dex/quote':({'symbol'},set(),lambda p:dex_data.quote(p['symbol']),15),
 '/api/dex/candles':({'symbol','frame'},{'end'},lambda p:dex_data.candles(p['symbol'],p['frame'],p.get('end')),15),
 '/api/data-library':(set(),set(),lambda p:{'symbols':data_library.inventory()},15),
 '/api/pine/library':({'path'},set(),lambda p:pine_local_libraries.source(p['path']),60),
}
# Public library endpoint is only for explicitly packaged public files; no personal storage is deployed.
HEAVY={'/api/bce/volume','/api/series','/api/pine/daily','/api/pine/intraday','/api/cex/catalog'}
LOCK=threading.Lock(); CACHE=OrderedDict(); CACHE_BYTES=0; FLIGHTS={}; RECENT=deque(); HEAVY_SLOTS=threading.BoundedSemaphore(3)
MAX_CACHE=16*1024*1024; MAX_ITEM=2*1024*1024
# Separate bounded wire representation cache; original + compressed bytes count toward limit.
WIRE_LOCK=threading.Lock(); WIRE_CACHE=OrderedDict(); WIRE_BYTES=0; MAX_WIRE_CACHE=4*1024*1024
# Reserve capacity for unrelated market data. Only new uncached DEX requests enter these slots.
DEX_SLOTS={"/api/dex/candles":threading.BoundedSemaphore(2),"/api/dex/resolve":threading.BoundedSemaphore(2),"/api/dex/quote":threading.BoundedSemaphore(2)}

def validate(path,query):
    req,opt,_,_=ROUTES[path]; q=parse_qs(query,keep_blank_values=True,strict_parsing=True,max_num_fields=8)
    if not req<=q.keys() or not q.keys()<=req|opt or any(len(v)!=1 or not v[0] or len(v[0])>240 for v in q.values()):raise ValueError('Invalid parameters')
    p={k:v[0] for k,v in q.items()}
    if 'symbol' in p and not re.fullmatch(r'[A-Za-z0-9_.:$-]{1,160}',p['symbol']):raise ValueError('Invalid symbol')
    if 'frame' in p and not re.fullmatch(r'[1-9][0-9]?[mhdwM]',p['frame']):raise ValueError('Invalid timeframe')
    for k in ('start','end'):
        if k in p and (not re.fullmatch(r'[0-9]{1,13}',p[k]) or int(p[k])>int(time.time()*1000)+86400000):raise ValueError('Invalid timestamp')
        if k in p:p[k]=str(int(p[k]))
    if 'recent' in p and p['recent'] not in ('0','1'):raise ValueError('Invalid recent flag')
    if path=='/api/series' and p['symbol'] not in ds.REGISTRY:raise ValueError('Unknown series')
    if path=='/api/pine/daily' and p['symbol'] not in pine_sources.ROUTES:raise ValueError('Unknown daily symbol')
    if path=='/api/pine/intraday':
        if 'partial' in p and p['partial'] not in ('0','1'):raise ValueError('Invalid partial flag')
        if 'sparse' in p and (p['sparse']!='1' or p.get('partial')!='1'):raise ValueError('Sparse mode requires partial=1')
        if 'format' in p and p['format']!='compact':raise ValueError('Invalid intrabar format')
        step=pine_intraday.FRAMES.get(p['frame']);a,b=int(p['start']),int(p['end'])
        if not step or pine_intraday.metadata(p['symbol']).get('kind') not in ('spot','perp','bitstamp','public_cex','coinbase','okx') or not 0<=a<b<=int(time.time()*1000) or a%step or b%step or (b-a)//step>pine_intraday.MAX:raise ValueError('Invalid closed intraday range')
    if path=='/api/dex/resolve':dex_data.pool_input(p['pool'],p.get('chain','solana'))
    if path.startswith('/api/dex/') and 'symbol' in p and not dex_data.identity(p['symbol']):raise ValueError('Invalid DEX symbol')
    if 'path' in p and not pine_local_libraries.KEY.fullmatch(p['path']):raise ValueError('Invalid library path')
    return p

def encode(v):return json.dumps(v,allow_nan=False,separators=(',',':')).encode()
def execute(path,p):
    global CACHE_BYTES
    key=(path,tuple(sorted(p.items())));now=time.monotonic()
    with LOCK:
        item=CACHE.get(key)
        if item and now<item[0]:CACHE.move_to_end(key);return item[1:]
        if item:CACHE_BYTES-=len(item[2]);del CACHE[key]
        flight=FLIGHTS.get(key)
        if flight is not None: follower=True
        else: follower=False
        if not follower:
            while RECENT and now-RECENT[0]>60:RECENT.popleft()
            if len(RECENT)>=240:return 429,encode({'error':'Market API busy; retry shortly'})
            heavy=path in HEAVY
            RECENT.append(now);flight=[threading.Event(),None];FLIGHTS[key]=flight
    if follower:
        if flight[0].wait(20 if path.startswith('/api/dex/') else 150):return flight[1]
        return 503,encode({'error':'Identical request still in progress; retry shortly'})
    acquired=False; dex_slot=DEX_SLOTS.get(path);dex_acquired=False
    try:
        if dex_slot is not None:
            dex_acquired=dex_slot.acquire(False)
            if not dex_acquired:
                flight[1]=(503,encode({'error':'DEX workers busy; retry shortly'}));return flight[1]
        if heavy:
            acquired=HEAVY_SLOTS.acquire(timeout=20)
            if not acquired:
                flight[1]=(503,encode({'error':'History workers busy; retry shortly'}));return flight[1]
        try:body=encode(ROUTES[path][2](p));status=200
        except Exception as exc:
            # Avoid leaking paths, credentials, or provider request details.
            logging.warning('Market source failed: %s (%s)',path,type(exc).__name__)
            status=503;message='Market source unavailable: '+path.rsplit('/',1)[-1]
            if path=='/api/dex/resolve':
                message=str(exc) if isinstance(exc,ValueError) and str(exc)=='Pool not found or ambiguous; use the exact pool link' else 'Pool lookup temporarily unavailable; retry shortly'
            if path=='/api/dex/candles':
                message='No indexed candles for this pool' if isinstance(exc,ValueError) and str(exc)=='No indexed candles for this pool' else 'DEX candles temporarily unavailable; retry shortly'
            body=encode(pine_intraday.error_payload(exc) if path=='/api/pine/intraday' else {'error':message})
        if len(body)>64*1024*1024:status=503;body=encode({'error':'Response exceeds server capacity; no truncated data returned'})
        with LOCK:
            if len(body)<=MAX_ITEM:
                ttl=ROUTES[path][3] if status==200 else 5
                if path=='/api/pine/intraday' and p.get('sparse')=='1':ttl=min(ttl,120)
                if path in ('/api/pine/daily','/api/series'):ttl=min(ttl,86400-time.time()%86400)
                CACHE[key]=(time.monotonic()+ttl,status,body);CACHE_BYTES+=len(body)
                while len(CACHE)>128 or CACHE_BYTES>MAX_CACHE:
                    _,old=CACHE.popitem(last=False);CACHE_BYTES-=len(old[2])
        flight[1]=(status,body);return flight[1]
    finally:
        if flight[1] is None:flight[1]=(503,encode({'error':'Market request failed'}))
        with LOCK:FLIGHTS.pop(key,None);flight[0].set()
        if acquired:HEAVY_SLOTS.release()
        if dex_acquired:dex_slot.release()

def accepts_gzip(header):
    # Explicit gzip;q=0 overrides wildcard. Invalid quality is not acceptance.
    values={}
    for item in header.lower().split(','):
        token,*params=item.strip().split(';');q=1.0
        for param in params:
            key,sep,value=param.strip().partition('=')
            if key=='q' and sep:
                try:q=float(value)
                except ValueError:q=0
        values[token.strip()]=q if 0<q<=1 else 0
    return values.get('gzip',values.get('*',0))>0

def gzip_body(body):
    """Reuse the exact immutable response body; never reuse a different payload or TTL."""
    global WIRE_BYTES
    # id avoids repeated hashing of large JSON; retained bytes prevent id reuse.
    key=id(body)
    with WIRE_LOCK:
        hit=WIRE_CACHE.get(key)
        if hit is not None and hit[0] is body:
            WIRE_CACHE.move_to_end(key);return hit[1]
        packed=gzip.compress(body,compresslevel=3,mtime=0)
        result=packed if len(packed)<len(body)*0.9 else body
        weight=len(body)+(len(result) if result is not body else 0)
        if weight<=MAX_WIRE_CACHE:
            WIRE_CACHE[key]=(body,result,weight);WIRE_BYTES+=weight
            while WIRE_BYTES>MAX_WIRE_CACHE or len(WIRE_CACHE)>32:
                _,old=WIRE_CACHE.popitem(last=False);WIRE_BYTES-=old[2]
        return result

class Handler(BaseHTTPRequestHandler):
    def setup(self):super().setup();self.connection.settimeout(15)
    def log_request(self,code='-',size='-'):pass # no request query or credentials in logs
    def respond(self,status,body=b''):
        # Negotiate compression only for bounded, sizable JSON; never change
        # the cached canonical payload or compress errors/health/preflight.
        compressed=False
        if status==200 and 32768<=len(body)<=MAX_ITEM and accepts_gzip(self.headers.get('Accept-Encoding','')):
            packed=gzip_body(body)
            if packed is not body:body=packed;compressed=True
        self.send_response(status);self.send_header('Content-Type','application/json; charset=utf-8');self.send_header('Content-Length',str(len(body)));self.send_header('Cache-Control','no-store');self.send_header('X-Content-Type-Options','nosniff');self.send_header('Vary','Origin, Accept-Encoding')
        if compressed:self.send_header('Content-Encoding','gzip')
        origin=self.headers.get('Origin')
        if origin in ORIGINS:self.send_header('Access-Control-Allow-Origin',origin)
        if status in (429,503):self.send_header('Retry-After','5')
        if self.command=='OPTIONS':self.send_header('Access-Control-Allow-Methods','GET, OPTIONS');self.send_header('Access-Control-Max-Age','600')
        self.end_headers()
        if self.command!='HEAD':self.wfile.write(body)
    def do_OPTIONS(self):
        if self.headers.get('Origin') not in ORIGINS or urlsplit(self.path).path not in ROUTES or self.headers.get('Access-Control-Request-Method')!='GET' or self.headers.get('Access-Control-Request-Headers'):return self.respond(403,encode({'error':'Forbidden'}))
        self.respond(204)
    def do_POST(self):self.respond(405,encode({'error':'Read-only market API'}))
    do_PUT=do_PATCH=do_DELETE=do_POST
    def do_GET(self):
        if self.headers.get('Origin') and self.headers.get('Origin') not in ORIGINS:return self.respond(403,encode({'error':'Origin not allowed'}))
        if len(self.path)>2048:return self.respond(414,encode({'error':'Request too long'}))
        u=urlsplit(self.path)
        if u.scheme or u.netloc:return self.respond(400,encode({'error':'Invalid request'}))
        if u.path=='/healthz':return self.respond(200,encode({'ok':True,'service':'DK Market','version':'29.2-rc2','storage':'ephemeral unless persistent disk configured'}))
        if u.path not in ROUTES:return self.respond(404,encode({'error':'Unknown market endpoint'}))
        try:p=validate(u.path,u.query)
        except ValueError:return self.respond(400,encode({'error':'Invalid parameters'}))
        status,body=execute(u.path,p);self.respond(status,body)
    def do_HEAD(self):
        if self.path=='/healthz':self.do_GET()
        else:self.respond(405)
class Server(ThreadingHTTPServer):
    daemon_threads=True;request_queue_size=32
    def __init__(self,*a,**kw):self.slots=threading.BoundedSemaphore(8);super().__init__(*a,**kw)
    def process_request(self,request,address):
        if not self.slots.acquire(False):
            try:request.sendall(b'HTTP/1.1 503 Service Unavailable\r\nConnection: close\r\nContent-Length: 0\r\nRetry-After: 5\r\n\r\n')
            finally:self.shutdown_request(request)
            return
        try:super().process_request(request,address)
        except BaseException:self.slots.release();raise
    def process_request_thread(self,request,address):
        try:super().process_request_thread(request,address)
        finally:self.slots.release()
if __name__=='__main__':
    from pathlib import Path
    if not (Path(__file__).parent/'PUBLIC_MARKET_ONLY').is_file():raise SystemExit('Run BUILD_MARKET_BACKEND first; never expose your Local DK folder.')
    os.environ.setdefault('DK_SOURCE_CACHE_BYTES',str(32*1024*1024))
    os.environ.setdefault('DK_INTRADAY_MAX_DB_MB','256')
    logging.basicConfig(level=logging.INFO)
    with Server((os.getenv('DK_BIND','127.0.0.1'),int(os.getenv('PORT','8787'))),Handler) as server:
        print('DK public market API:',server.server_address,flush=True);server.serve_forever()
