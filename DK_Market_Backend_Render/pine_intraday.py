"""Closed intrabar research storage, separate from the chart's 6000-bar cache.
Exact venue only. SQLite incremental pages, no synthetic bars, no silent truncation.
"""
import json, math, sqlite3, threading, time, os
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
from urllib.parse import urlencode
from urllib.request import Request,urlopen
ROOT=Path(__file__).resolve().parent/'data_cache'/'pine_intraday.sqlite3'
REGISTRY=json.loads((Path(__file__).parent/'dist/symbol-registry.json').read_text())
FRAMES={f'{n}m':n*60000 for n in (1,3,5,15,30)}|{f'{n}h':n*3600000 for n in (1,2,4,6,8,12)}
MAX=200000; LOCK=threading.Lock()
# A single bounded pool shared by all chart/indicator requests.
FETCH_WORKERS=4
POOL=ThreadPoolExecutor(max_workers=FETCH_WORKERS,thread_name_prefix="dk-intrabar")
INFLIGHT={}; FLIGHT_LOCK=threading.RLock()

def download(url):
    with urlopen(Request(url,headers={'User-Agent':'DK PineDK history'}),timeout=12) as r:return json.loads(r.read(2000000))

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
        if len(read_rows(symbol,frame,start,end))!=(end-start)//step:raise MissingCoverage('Missing intrabar coverage at '+str(start)+'; no candles fabricated')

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

def history(symbol,frame,start,end,fetch=page,now=None,allow_prefix=False):
    step=FRAMES.get(frame);m=metadata(symbol)
    if not step or m.get('kind') not in ('spot','perp','bitstamp','public_cex','coinbase','okx'):raise ValueError('Unsupported long intraday symbol/timeframe')
    now=int(time.time()*1000) if now is None else now
    if start<0 or end<=start or start%step or end%step or end>now or (end-start)//step>MAX:raise ValueError('Intraday range must be aligned, closed, and <= 200000 bars')
    rows=read_rows(symbol,frame,start,end)
    missing=list(gaps(rows,start,end,step))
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
            break
    if missing:rows=read_rows(symbol,frame,start,end)
    actual_start=start
    if allow_prefix:
        # Only a contiguous observed suffix ending at requested end; never fill gaps.
        cursor=end; first=len(rows)
        for i in range(len(rows)-1,-1,-1):
            if rows[i][0]!=cursor-step:break
            cursor=rows[i][0];first=i
        rows=rows[first:];actual_start=cursor
    if not rows or len(rows)!=(end-actual_start)//step or any(r[0]!=actual_start+i*step for i,r in enumerate(rows)):raise ValueError('Incomplete intrabar coverage')
    result={'symbol':symbol,'frame':frame,'rows':[dict(zip(('t','o','h','l','c','v'),r)) for r in rows]}
    if allow_prefix:result['coverage']={'requestedStart':start,'actualStart':actual_start,'end':end,'missingPrefix':actual_start>start}
    return result
