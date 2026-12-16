"""Read-only multi-chain DEX adapters. No wallet, transaction or paid API."""
import json, re, time, datetime, urllib.parse, urllib.request, urllib.error, threading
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
# Separate provider queues: a slow candle response must not block pool resolution/quotes.
CACHE=OrderedDict(); LOCK=threading.Lock(); CACHE_BYTES=0
MAX_CACHE_BYTES=8*1024*1024; MAX_CACHE_ITEMS=160
HOSTS={'api.dexscreener.com':0.3,'api.geckoterminal.com':6.1}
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
    if not gate.acquire(timeout=12):raise RuntimeError('DEX provider busy; retry shortly')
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
            if not isinstance(j,(dict,list)) or isinstance(j,list):raise ValueError('Invalid DEX payload')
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

def pool_input(raw,chain='solana'):
    raw=str(raw).strip()
    link=re.fullmatch(r'https?://(?:www\.)?dexscreener\.com/([a-z]+)/([A-Za-z0-9]+)(?:[/?#].*)?',raw,re.I)
    if link:chain,raw=link.groups();chain=chain.lower()
    if chain not in NETWORKS:raise ValueError('Unsupported chain')
    # The site may case-fold Solana URLs; never guess the canonical base58 address.
    pat=r'[A-Za-z0-9]{32,44}' if chain=='solana' and link else ADDR if chain=='solana' else EVM
    if not re.fullmatch(pat,raw):raise ValueError('Paste a DEX Screener pool link or exact pool address')
    return chain,raw if chain=='solana' else raw.lower(),bool(link)

def resolve(raw,chain='solana'):
    chain,pool,link=pool_input(raw,chain)
    j=get('https://api.dexscreener.com/latest/dex/pairs/'+chain+'/'+pool,60)
    found={}
    for p in j.get('pairs') or []:
        v=pair(p)
        if v and v['chain']==chain and (v['pool']==pool or (link and v['pool'].casefold()==pool.casefold())):found[v['id']]=v
    if len(found)!=1:raise ValueError('Pool not found or ambiguous; use the exact pool link')
    v=next(iter(found.values()))
    return {k:v[k] for k in ('id','chain','pool','mint','name','ticker','quote','dex')}

def quote(s):
    m=identity(s)
    if not m:raise ValueError('Invalid DEX symbol')
    chain,pool,mint=m
    j=get('https://api.dexscreener.com/latest/dex/pairs/'+chain+'/'+pool,30)
    for p in j.get('pairs') or []:
        if (v:=pair(p)) and identity(v['id'])==identity(s):return {**v,'id':s}
    raise ValueError('Pool or base token unavailable')

FRAMES={'1m':('minute',1),'5m':('minute',5),'15m':('minute',15),'1h':('hour',1),'4h':('hour',4),'12h':('hour',12),'1d':('day',1)}
DERIVED={'3m':'1m','30m':'15m','2h':'1h','6h':'1h','8h':'4h','3d':'1d','5d':'1d','1w':'1d','1M':'1d'}
def bucket(t,f):
    if f=='1M':
        dt=datetime.datetime.fromtimestamp(t/1000,datetime.timezone.utc)
        return int(dt.replace(day=1,hour=0,minute=0,second=0,microsecond=0).timestamp()*1000)
    if f=='1w':return ((t-345600000)//604800000)*604800000+345600000
    unit={'m':60000,'h':3600000,'d':86400000}[f[-1]]*int(f[:-1])
    return t//unit*unit

def aggregate(rows,f):
    out=[]
    for r in rows:
        t=bucket(r['t'],f)
        if out and out[-1]['t']==t:
            v=out[-1];v['h']=max(v['h'],r['h']);v['l']=min(v['l'],r['l']);v['c']=r['c'];v['v']+=r['v']
        else:out.append({**r,'t':t})
    # No invented bars for periods without trades. Drop a possibly truncated first group
    # if there are later groups; older pagination can fetch it with its proper boundary.
    if len(out)>1 and rows[0]['t']!=out[0]['t']:out.pop(0)
    return out

def candles(s,f,end=None):
    if f in DERIVED:
        j=candles(s,DERIVED[f],end)
        return {**j,'frame':f,'rows':aggregate(j['rows'],f)}
    m=identity(s)
    if not m or f not in FRAMES:raise ValueError('Invalid DEX symbol or timeframe')
    chain,pool,mint=m
    tf,agg=FRAMES[f];params={'aggregate':agg,'limit':1000,'currency':'usd','token':mint,'include_empty_intervals':'false'}
    if end is not None:
        end=int(end)
        if not 0<=end<=int(time.time()*1000)+86400000:raise ValueError('Invalid end timestamp')
        params['before_timestamp']=(end//1000)+1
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
