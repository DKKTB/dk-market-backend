"""Closed intrabar research storage, separate from the chart's 6000-bar cache.
Exact venue only. SQLite incremental pages, no synthetic bars, no silent truncation.
"""
import json, math, sqlite3, threading, time, os, http.client, gzip, io
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from collections import OrderedDict
from pathlib import Path
from urllib.parse import urlencode, urlsplit
from urllib.request import Request,urlopen,getproxies,proxy_bypass
from urllib.error import HTTPError, URLError
ROOT=Path(__file__).resolve().parent/'data_cache'/'pine_intraday.sqlite3'
REGISTRY=json.loads((Path(__file__).parent/'dist/symbol-registry.json').read_text())
FRAMES={f'{n}m':n*60000 for n in (1,3,5,15,30)}|{f'{n}h':n*3600000 for n in (1,2,4,6,8,12)}
MAX=200000; LOCK=threading.Lock()
# A single bounded pool shared by all chart/indicator requests.
FETCH_WORKERS=4
POOL=ThreadPoolExecutor(max_workers=FETCH_WORKERS,thread_name_prefix="dk-intrabar")
INFLIGHT={}; FLIGHT_LOCK=threading.RLock()
# A successful venue query can return no candle for a closed interval. This
# short-lived hint avoids fetching the same observed gap repeatedly for array
# requests; it never declares a gap permanent or relaxes strict requests.
GAP_HINTS=OrderedDict(); GAP_LOCK=threading.Lock(); GAP_TTL=120; GAP_MAX=2048

def gap_key(symbol,frame,a,b,fetch):return (str(ROOT),symbol,frame,a,b,fetch)
def remember_gap(symbol,frame,a,b,fetch):
    with GAP_LOCK:
        key=gap_key(symbol,frame,a,b,fetch);GAP_HINTS[key]=time.monotonic()+GAP_TTL;GAP_HINTS.move_to_end(key)
        while len(GAP_HINTS)>GAP_MAX:GAP_HINTS.popitem(last=False)
def recent_gap(symbol,frame,a,b,fetch):
    with GAP_LOCK:
        key=gap_key(symbol,frame,a,b,fetch);until=GAP_HINTS.get(key,0)
        if until>time.monotonic():GAP_HINTS.move_to_end(key);return True
        GAP_HINTS.pop(key,None);return False

# Reuse a TLS connection per worker and exact exchange host. Preserve urllib
# for configured proxies (including Windows proxy settings), and never retry
# HTTP rate-limit responses. No new dependency or shared mutable socket.
_CONNECTIONS=threading.local()
_HOSTS={'data-api.binance.vision','fapi.binance.com','www.bitstamp.net'}
_HEADERS={'User-Agent':'DK PineDK history','Accept':'application/json','Accept-Encoding':'gzip'}
_MAX_BODY=2_000_000

def decode_body(raw,encoding):
    if len(raw)>_MAX_BODY:raise ValueError('Intrabar exchange response too large')
    if encoding.lower()=='gzip':
        with gzip.GzipFile(fileobj=io.BytesIO(raw)) as stream:raw=stream.read(_MAX_BODY+1)
    elif encoding.lower() not in ('','identity'):raise ValueError('Unsupported intrabar encoding')
    if len(raw)>_MAX_BODY:raise ValueError('Intrabar exchange response too large')
    return json.loads(raw)

def download(url):
    u=urlsplit(url);host=u.hostname
    proxies=getproxies()
    if u.scheme!='https' or host not in _HOSTS or u.port not in (None,443) or ((proxies.get('https') or proxies.get('all')) and not proxy_bypass(host)):
        with urlopen(Request(url,headers=_HEADERS),timeout=12) as r:return decode_body(r.read(_MAX_BODY+1),r.headers.get('Content-Encoding',''))
    conns=getattr(_CONNECTIONS,'pool',None)
    if conns is None:conns={};_CONNECTIONS.pool=conns
    target=u.path+('?' + u.query if u.query else '')
    # Retry a stale keep-alive socket once; never repeat a fresh timed-out
    # exchange request or a 429/418. Both GET attempts are idempotent.
    for attempt in range(2):
        reused=host in conns
        conn=conns.setdefault(host,http.client.HTTPSConnection(host,timeout=12)) if not reused else conns[host]
        try:
            conn.request('GET',target,headers=_HEADERS)
            response=conn.getresponse()
            if response.status!=200:
                raise HTTPError(url,response.status,response.reason,response.headers,None)
            raw=response.read(_MAX_BODY+1)
            if len(raw)>_MAX_BODY:raise ValueError('Intrabar exchange response too large')
            if response.will_close:
                conns.pop(host,None);conn.close()
            return decode_body(raw,response.getheader('Content-Encoding',''))
        except HTTPError:
            conns.pop(host,None);conn.close();raise
        except (http.client.HTTPException,OSError) as err:
            conns.pop(host,None);conn.close()
            if attempt==0 and reused and not isinstance(err,TimeoutError):continue
            raise URLError(err) from err
        except BaseException:
            conns.pop(host,None);conn.close();raise


def metadata(symbol):
    import crypto_catalog, cex_data, btc_venues
    return REGISTRY.get(symbol) or crypto_catalog.cached().get(symbol) or cex_data.CANDIDATES.get(symbol) or btc_venues.CANDIDATES.get(symbol) or {}

def page(symbol,frame,start,end):
    m=metadata(symbol); step=FRAMES[frame]
    if m['kind'] in ('spot','perp'):
        perp=m['kind']=='perp'; ticker=m.get('code') or (symbol[:-2] if perp else symbol)
        url=('https://fapi.binance.com/fapi/v1/klines?' if perp else 'https://data-api.binance.vision/api/v3/klines?')+urlencode(dict(symbol=ticker,interval=frame,startTime=start,endTime=end-1,limit=1000))
        return [(int(r[0]),*map(float,r[1:6])) for r in download(url)]
    if m['kind']=='bitstamp' and step//1000 in (60,300,900,1800,3600,7200,14400):
        url='https://www.bitstamp.net/api/v2/ohlc/'+m['code']+'/?'+urlencode(dict(step=step//1000,start=start//1000,end=(end-1)//1000,limit=1000,exclude_current_candle='true'))
        return [(int(r['timestamp'])*1000,*[float(r[k]) for k in ('open','high','low','close','volume')]) for r in download(url)['data']['ohlc']]
    if m.get('kind') in ('public_cex','coinbase','okx'):
        import cex_data
        # Reuse the same exact-venue REST adapter. Backward pagination stops if
        # the provider cannot serve an older page; missing coverage fails closed.
        cursor=end-1; found={}
        for _ in range(16):
            result=cex_data.candles(symbol,frame,cursor,recent=False)
            if result['base']!=frame:raise ValueError('Intrabar requires native frame, not partial aggregation')
            rows=[r for r in result['rows'] if r['t']<=cursor]
            if not rows:break
            for r in rows:
                if start<=r['t']<end:found[r['t']]=tuple(r[k] for k in ('t','o','h','l','c','v'))
            earliest=min(r['t'] for r in rows)
            if earliest<=start or earliest>cursor:break
            cursor=earliest-1
        return list(found.values())
    raise ValueError('Long intraday history is not supported for this venue/frame')

def connect():
    db=sqlite3.connect(ROOT,timeout=30)
    try:
        budget=int(os.getenv('DK_INTRADAY_MAX_DB_MB','0'))
        if budget>0:
            size=db.execute('PRAGMA page_size').fetchone()[0]
            db.execute('PRAGMA max_page_count='+str(max(1,budget*1024*1024//size)))
        return db
    except BaseException:
        db.close();raise

def read_rows(symbol,frame,start,end):
    ROOT.parent.mkdir(parents=True,exist_ok=True)
    with LOCK,closing(connect()) as db,db:
        db.execute('CREATE TABLE IF NOT EXISTS candles (symbol TEXT, frame TEXT, t INTEGER, o REAL,h REAL,l REAL,c REAL,v REAL,PRIMARY KEY(symbol,frame,t)) WITHOUT ROWID')
        return db.execute('SELECT t,o,h,l,c,v FROM candles WHERE symbol=? AND frame=? AND t>=? AND t<? ORDER BY t',(symbol,frame,start,end)).fetchall()

def gaps(rows,start,end,step):
    """Only fetch absent spans, in at most 1000-bar pages."""
    cursor=start
    for row in rows:
        t=row[0]
        if t<cursor or t%step:raise ValueError('Invalid cached intrabar alignment')
        while cursor<t:
            stop=min(t,cursor+1000*step);yield cursor,stop;cursor=stop
        cursor=t+step
    while cursor<end:
        stop=min(end,cursor+1000*step);yield cursor,stop;cursor=stop

class MissingCoverage(ValueError):
    pass

def error_payload(exc):
    """Safe, stable diagnostics for both localhost and the public market API."""
    if isinstance(exc,MissingCoverage):code,message='INTRABAR_COVERAGE','Incomplete intrabar history from exchange'
    elif isinstance(exc,HTTPError):code,message='INTRABAR_UPSTREAM_HTTP','Intrabar exchange HTTP '+str(exc.code)
    elif isinstance(exc,(TimeoutError,URLError)):code,message='INTRABAR_NETWORK','Intrabar exchange connection or timeout failure'
    elif isinstance(exc,sqlite3.Error):code,message='INTRABAR_STORAGE','Intrabar cache storage unavailable'
    elif isinstance(exc,ValueError):code,message='INTRABAR_DATA','Intrabar range or exchange data invalid / incomplete'
    else:code,message='INTRABAR_INTERNAL','Intrabar source unavailable (internal error)'
    return {'error':message,'code':code}

def fill_page(symbol,frame,a,b,fetch):
    step=FRAMES[frame]
    # Another request may have filled this range while the job was queued.
    existing=read_rows(symbol,frame,a,b)
    for start,end in gaps(existing,a,b,step):
        raw=fetch(symbol,frame,start,end);clean={}
        for r in raw:
            t,o,h,l,c,v=r
            if t<start or t>=end:continue
            if t%step or not all(math.isfinite(x) for x in r) or h<max(o,l,c) or l>min(o,h,c) or v<0:raise ValueError('Invalid intrabar from venue')
            if t in clean and clean[t]!=tuple(r):raise ValueError('Conflicting intrabar')
            clean[t]=tuple(r)
        # No database lock is held during network IO.
        if clean:
            with LOCK,closing(connect()) as db,db:
                concurrent=db.execute('SELECT t,o,h,l,c,v FROM candles WHERE symbol=? AND frame=? AND t>=? AND t<?',(symbol,frame,start,end)).fetchall()
                if any(r[0] in clean and clean[r[0]]!=r for r in concurrent):raise ValueError('Conflicting concurrent intrabar')
                db.executemany('INSERT OR IGNORE INTO candles VALUES(?,?,?,?,?,?,?,?)',[(symbol,frame,*r) for r in clean.values()])
        observed=read_rows(symbol,frame,start,end)
        if len(observed)!=(end-start)//step:
            for a0,b0 in gaps(observed,start,end,step):remember_gap(symbol,frame,a0,b0,fetch)
            raise MissingCoverage('Missing intrabar coverage at '+str(start)+'; no candles fabricated')

def submit_page(symbol,frame,a,b,fetch):
    key=(str(ROOT),symbol,frame,a,b,fetch)
    with FLIGHT_LOCK:
        old=INFLIGHT.get(key)
        if old is not None:return old
        future=POOL.submit(fill_page,symbol,frame,a,b,fetch)
        INFLIGHT[key]=future
        def done(f):
            with FLIGHT_LOCK:
                if INFLIGHT.get(key) is f:INFLIGHT.pop(key,None)
        future.add_done_callback(done)
        return future

def history(symbol,frame,start,end,fetch=page,now=None,allow_prefix=False,compact=False,allow_sparse=False):
    if allow_sparse and not allow_prefix:raise ValueError('Sparse intrabar history requires array coverage mode')
    step=FRAMES.get(frame);m=metadata(symbol)
    if not step or m.get('kind') not in ('spot','perp','bitstamp','public_cex','coinbase','okx'):raise ValueError('Unsupported long intraday symbol/timeframe')
    now=int(time.time()*1000) if now is None else now
    if start<0 or end<=start or start%step or end%step or end>now or (end-start)//step>MAX:raise ValueError('Intraday range must be aligned, closed, and <= 200000 bars')
    rows=read_rows(symbol,frame,start,end)
    missing=list(gaps(rows,start,end,step))
    if allow_sparse:missing=[(a,b) for a,b in missing if not recent_gap(symbol,frame,a,b,fetch)]
    if allow_prefix:missing.reverse()
    # Submit at most one small batch per HTTP request: don't monopolize the pool.
    for offset in range(0,len(missing),FETCH_WORKERS):
        batch=[submit_page(symbol,frame,a,b,fetch) for a,b in missing[offset:offset+FETCH_WORKERS]]
        failure=None
        for future in batch:
            try:future.result()
            except Exception as err:
                if failure is None:failure=err
        if failure is not None:
            if not allow_prefix or not isinstance(failure,MissingCoverage):raise failure
            for future in batch:
                err=future.exception()
                if err is not None and not isinstance(err,MissingCoverage):raise err
            # In sparse array mode a successfully queried but empty/short
            # page is not grounds to discard earlier observed candles. Other
            # errors (HTTP, timeout, validation, storage) remain fatal.
            if not allow_sparse:break
    if missing:rows=read_rows(symbol,frame,start,end)
    if allow_sparse:
        if not rows or rows[-1][0]+step!=end or any(r[0]<start or r[0]>=end or r[0]%step or (i and r[0]<=rows[i-1][0]) for i,r in enumerate(rows)):
            raise MissingCoverage('Missing or stale intrabar tail; no candles fabricated')
        first=rows[0][0];expected=(end-start)//step
        result={'symbol':symbol,'frame':frame,'rows':rows if compact else [dict(zip(('t','o','h','l','c','v'),r)) for r in rows],
                'coverage':{'mode':'observed-sparse-v1','requestedStart':start,'actualStart':first,'end':end,'missingPrefix':first>start,'missingCount':expected-len(rows),'internalMissingCount':(end-first)//step-len(rows)}}
        if compact:result['format']='ohlcv-v1'
        return result
    actual_start=start
    if allow_prefix:
        # Only a contiguous observed suffix ending at requested end; never fill gaps.
        cursor=end; first=len(rows)
        for i in range(len(rows)-1,-1,-1):
            if rows[i][0]!=cursor-step:break
            cursor=rows[i][0];first=i
        rows=rows[first:];actual_start=cursor
    if not rows or len(rows)!=(end-actual_start)//step or any(r[0]!=actual_start+i*step for i,r in enumerate(rows)):raise MissingCoverage('Incomplete intrabar coverage')
    result={'symbol':symbol,'frame':frame,'rows':rows if compact else [dict(zip(('t','o','h','l','c','v'),r)) for r in rows]}
    if compact:result['format']='ohlcv-v1'
    if allow_prefix:result['coverage']={'requestedStart':start,'actualStart':actual_start,'end':end,'missingPrefix':actual_start>start}
    return result
