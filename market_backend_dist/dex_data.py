"""Read-only multi-chain DEX adapters. No wallet, transaction or paid API."""
import json, re, time, urllib.parse, urllib.request, urllib.error, threading
from collections import OrderedDict
ADDR=r'[1-9A-HJ-NP-Za-km-z]{32,44}'
NETWORKS={'solana':'solana','ethereum':'eth','base':'base','bsc':'bsc','arbitrum':'arbitrum','polygon':'polygon_pos','optimism':'optimism','avalanche':'avax'}
EVM=r'0x[0-9a-fA-F]{40}'
ID=re.compile(r'DEX:([a-z]+):('+ADDR+'|'+EVM+r'):('+ADDR+'|'+EVM+r')\Z')
def identity(s):
    m=ID.fullmatch(s)
    if not m or m[1] not in NETWORKS:return None
    chain,pool,mint=m.groups();pat=ADDR if chain=='solana' else EVM
    if not re.fullmatch(pat,pool) or not re.fullmatch(pat,mint):return None
    return (chain,pool,mint) if chain=='solana' else (chain,pool.lower(),mint.lower())
# Separate provider queues: a slow candle response must not block search/quotes.
CACHE=OrderedDict(); LOCK=threading.Lock(); CACHE_BYTES=0
MAX_CACHE_BYTES=8*1024*1024; MAX_CACHE_ITEMS=160
HOSTS={'api.dexscreener.com':0.3,'api.geckoterminal.com':2.2}
GATES={host:threading.Lock() for host in HOSTS}; LAST={}; COOLDOWN={}; FAILURES={}

def cached(url,ttl):
    with LOCK:
        hit=CACHE.get(url)
        if hit and time.monotonic()-hit[0]<ttl:
            CACHE.move_to_end(url);return hit[1]

def get(url,ttl=30):
    global CACHE_BYTES
    parsed=urllib.parse.urlsplit(url);host=parsed.hostname
    if parsed.scheme!='https' or host not in HOSTS or parsed.username or parsed.password or parsed.port not in (None,443):raise ValueError('Invalid provider')
    hit=cached(url,ttl)
    if hit is not None:return hit
    gate=GATES[host]
    if not gate.acquire(timeout=8):raise RuntimeError('DEX provider busy; retry shortly')
    try:
        hit=cached(url,ttl)
        if hit is not None:return hit
        if time.monotonic()<COOLDOWN.get(host,0):raise RuntimeError('DEX provider cooling down')
        time.sleep(max(0,HOSTS[host]-(time.monotonic()-LAST.get(host,0))))
        LAST[host]=time.monotonic()
        req=urllib.request.Request(url,headers={'Accept':'application/json','User-Agent':'DK-Personal/27.0'})
        try:
            with urllib.request.urlopen(req,timeout=10) as r:raw=r.read(4_000_001)
            if len(raw)>4_000_000:raise ValueError('DEX response too large')
            j=json.loads(raw)
            if not isinstance(j,dict):raise ValueError('Invalid DEX payload')
        except (urllib.error.URLError,TimeoutError,ValueError) as exc:
            n=min(6,FAILURES.get(host,0)+1);FAILURES[host]=n
            delay=min(60,2**n)
            if isinstance(exc,urllib.error.HTTPError):
                if exc.code==429:
                    try:delay=max(15,min(300,int(exc.headers.get('Retry-After','30'))))
                    except (ValueError,TypeError):delay=30
                elif 400<=exc.code<500:
                    delay=0;FAILURES.pop(host,None) # bad pool is not provider outage
            if delay:COOLDOWN[host]=time.monotonic()+delay
            raise
        FAILURES.pop(host,None);COOLDOWN.pop(host,None)
        with LOCK:
            old=CACHE.pop(url,None)
            if old:CACHE_BYTES-=old[2]
            CACHE[url]=(time.monotonic(),j,len(raw));CACHE_BYTES+=len(raw)
            while len(CACHE)>MAX_CACHE_ITEMS or CACHE_BYTES>MAX_CACHE_BYTES:
                _,old=CACHE.popitem(last=False);CACHE_BYTES-=old[2]
        return j
    finally:gate.release()

def numeric(x):
    import math
    try:
        v=float(x);return v if math.isfinite(v) else None
    except (ValueError,TypeError,OverflowError):return None

def pair(p):
    if not isinstance(p,dict):return None
    chain=p.get('chainId')
    if chain not in NETWORKS:return None
    b=p.get('baseToken') or {};q=p.get('quoteToken') or {};pool=p.get('pairAddress','');mint=b.get('address','')
    if not isinstance(pool,str) or not isinstance(mint,str):return None
    if chain!='solana':pool=pool.lower();mint=mint.lower()
    s=f'DEX:{chain}:{pool}:{mint}'
    if not identity(s):return None
    price=numeric(p.get('priceUsd'))
    return dict(id=s,chain=chain,name=str(b.get('name') or b.get('symbol') or '')[:100],ticker=str(b.get('symbol') or 'Token')[:24],quote=str(q.get('symbol') or '')[:24],dex=str(p.get('dexId') or '')[:40],pool=pool,mint=mint,price=price,liquidity=numeric((p.get('liquidity') or {}).get('usd')),volume=numeric((p.get('volume') or {}).get('h24')),change=numeric((p.get('priceChange') or {}).get('h24')),marketCap=numeric(p.get('marketCap')),fdv=numeric(p.get('fdv')),buys=numeric(((p.get('txns') or {}).get('h24') or {}).get('buys')),sells=numeric(((p.get('txns') or {}).get('h24') or {}).get('sells')),created=p.get('pairCreatedAt'))

def search(q,chain=None,dex=None):
    q=q.strip()
    if not 2<=len(q)<=120:raise ValueError('Enter token name, mint or pool address')
    j=get('https://api.dexscreener.com/latest/dex/search?'+urllib.parse.urlencode({'q':q}),30)
    rows={v['id']:v for p in (j.get('pairs') or []) if (v:=pair(p))}
    def rank(v):
        same=lambda addr:addr==q if v['chain']=='solana' else addr.lower()==q.lower()
        return (2 if same(v['pool']) else 1 if same(v['mint']) else 0,v['liquidity'] or 0)
    return {'pairs':sorted((v for v in rows.values() if (not chain or v['chain']==chain) and (not dex or dex.lower() in v['dex'].lower())),key=rank,reverse=True)[:30]}

def quote(s):
    m=identity(s)
    if not m:raise ValueError('Invalid DEX symbol')
    chain,pool,mint=m
    j=get('https://api.dexscreener.com/latest/dex/pairs/'+chain+'/'+pool,30)
    for p in j.get('pairs') or []:
        if (v:=pair(p)) and identity(v['id'])==identity(s):return {**v,'id':s}
    raise ValueError('Pool or base token unavailable')

FRAMES={'1m':('minute',1),'5m':('minute',5),'15m':('minute',15),'1h':('hour',1),'4h':('hour',4),'12h':('hour',12),'1d':('day',1)}
def candles(s,f,end=None):
    m=identity(s)
    if not m or f not in FRAMES:raise ValueError('Invalid DEX symbol or timeframe')
    chain,pool,mint=m
    tf,agg=FRAMES[f];params={'aggregate':agg,'limit':1000,'currency':'usd','token':mint,'include_empty_intervals':'false'}
    if end is not None:
        end=int(end)
        if not 0<=end<=int(time.time()*1000)+86400000:raise ValueError('Invalid end timestamp')
        params['before_timestamp']=end//1000
    j=get('https://api.geckoterminal.com/api/v2/networks/'+NETWORKS[chain]+'/pools/'+pool+'/ohlcv/'+tf+'?'+urllib.parse.urlencode(params),1800 if end is not None and end<int(time.time()*1000)-86400000 else 60)
    raw=j.get('data',{}).get('attributes',{}).get('ohlcv_list')
    if not isinstance(raw,list):raise ValueError('GeckoTerminal OHLCV unavailable')
    rows={}
    for r in raw:
        if not isinstance(r,list) or len(r)<6:continue
        vals=list(map(numeric,r[:6]));
        if any(v is None for v in vals):continue
        t,o,h,l,c,v=vals
        if t<=0 or min(o,h,l,c)<=0 or v<0 or h<max(o,l,c) or l>min(o,h,c):continue
        stamp=int(t*1000)
        if stamp>int(time.time()*1000) or (end is not None and stamp>end):continue
        rows[stamp]=dict(t=stamp,o=o,h=h,l=l,c=c,v=v)
    if not rows and end is None:raise ValueError('No indexed candles for this pool')
    return {'rows':[rows[t] for t in sorted(rows)],'symbol':s,'frame':f,'provider':'GeckoTerminal','volumeUnit':'USD'}
