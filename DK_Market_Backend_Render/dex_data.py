"""Read-only multi-chain DEX adapters. No wallet, transaction or paid API."""
import json, re, time, urllib.parse, urllib.request, threading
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
    return chain,pool,mint
CACHE=OrderedDict(); LOCK=threading.Lock(); GATE=threading.Lock(); LAST={}

def get(url,ttl=30):
    with LOCK:
        hit=CACHE.get(url)
        if hit and time.monotonic()-hit[0]<ttl:return hit[1]
    with GATE:
        with LOCK:
            hit=CACHE.get(url)
            if hit and time.monotonic()-hit[0]<ttl:return hit[1]
        host=urllib.parse.urlsplit(url).hostname
        if host not in ('api.dexscreener.com','api.geckoterminal.com'):raise ValueError('Invalid provider')
        time.sleep(max(0,(2.2 if host=='api.geckoterminal.com' else .3)-(time.monotonic()-LAST.get(host,0))))
        LAST[host]=time.monotonic()
        req=urllib.request.Request(url,headers={'Accept':'application/json','User-Agent':'DK-Personal/1.0'})
        with urllib.request.urlopen(req,timeout=12) as r:
            raw=r.read(4_000_001)
        if len(raw)>4_000_000:raise ValueError('DEX response too large')
        j=json.loads(raw)
        with LOCK:
            CACHE[url]=(time.monotonic(),j);CACHE.move_to_end(url)
            while len(CACHE)>64:CACHE.popitem(last=False)
        return j

def numeric(x):
    import math
    try:
        v=float(x);return v if math.isfinite(v) else None
    except (ValueError,TypeError,OverflowError):return None

def pair(p):
    chain=p.get('chainId')
    if chain not in NETWORKS:return None
    b=p.get('baseToken') or {};q=p.get('quoteToken') or {};pool=p.get('pairAddress','');mint=b.get('address','')
    if chain!='solana':pool=pool.lower();mint=mint.lower()
    s=f'DEX:{chain}:{pool}:{mint}'
    if not identity(s):return None
    price=numeric(p.get('priceUsd'))
    return dict(id=s,chain=chain,name=str(b.get('name') or b.get('symbol') or '')[:100],ticker=str(b.get('symbol') or 'Token')[:24],quote=str(q.get('symbol') or '')[:24],dex=str(p.get('dexId') or '')[:40],pool=pool,mint=mint,price=price,liquidity=numeric((p.get('liquidity') or {}).get('usd')),volume=numeric((p.get('volume') or {}).get('h24')),change=numeric((p.get('priceChange') or {}).get('h24')),marketCap=numeric(p.get('marketCap')),fdv=numeric(p.get('fdv')),buys=numeric(((p.get('txns') or {}).get('h24') or {}).get('buys')),sells=numeric(((p.get('txns') or {}).get('h24') or {}).get('sells')),created=p.get('pairCreatedAt'))

def search(q,chain=None,dex=None):
    q=q.strip()
    if not 2<=len(q)<=120:raise ValueError('Enter token name, mint or pool address')
    j=get('https://api.dexscreener.com/latest/dex/search?'+urllib.parse.urlencode({'q':q}),30)
    rows=[v for p in (j.get('pairs') or []) if (v:=pair(p))]
    return {'pairs':sorted((v for v in rows if (not chain or v['chain']==chain) and (not dex or dex.lower() in v['dex'].lower())),key=lambda v:v['liquidity'] or 0,reverse=True)[:30]}

def quote(s):
    m=identity(s)
    if not m:raise ValueError('Invalid DEX symbol')
    chain,pool,mint=m
    j=get('https://api.dexscreener.com/latest/dex/pairs/'+chain+'/'+pool,30)
    for p in j.get('pairs') or []:
        if (v:=pair(p)) and v['id']==s:return v
    raise ValueError('Pool or base token unavailable')

FRAMES={'1m':('minute',1),'5m':('minute',5),'15m':('minute',15),'1h':('hour',1),'4h':('hour',4),'1d':('day',1)}
def candles(s,f,end=None):
    m=identity(s)
    if not m or f not in FRAMES:raise ValueError('Invalid DEX symbol or timeframe')
    chain,pool,mint=m
    tf,agg=FRAMES[f];params={'aggregate':agg,'limit':600,'currency':'usd','token':mint,'include_empty_intervals':'false'}
    if end is not None:params['before_timestamp']=int(end)//1000
    j=get('https://api.geckoterminal.com/api/v2/networks/'+NETWORKS[chain]+'/pools/'+pool+'/ohlcv/'+tf+'?'+urllib.parse.urlencode(params),60)
    raw=j.get('data',{}).get('attributes',{}).get('ohlcv_list')
    if not isinstance(raw,list):raise ValueError('GeckoTerminal OHLCV unavailable')
    rows=[]
    for r in raw:
        if not isinstance(r,list) or len(r)<6:continue
        vals=list(map(numeric,r[:6]));
        if any(v is None for v in vals):continue
        t,o,h,l,c,v=vals
        if t<=0 or min(o,h,l,c)<=0 or v<0 or h<max(o,l,c) or l>min(o,h,c):continue
        rows.append(dict(t=int(t*1000),o=o,h=h,l=l,c=c,v=v))
    if not rows and end is None:raise ValueError('No indexed candles for this pool')
    return {'rows':sorted(rows,key=lambda r:r['t']),'provider':'GeckoTerminal','volumeUnit':'USD'}
