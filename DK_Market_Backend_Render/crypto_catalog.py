"""Public instrument discovery: only active listings; no private keys or candle preloads."""
import json, time, threading, re, os, http.client, ssl
import btc_venues
from pathlib import Path
from urllib.parse import urlencode
from urllib.request import Request,urlopen
from urllib.error import HTTPError, URLError
from concurrent.futures import ThreadPoolExecutor
CACHE=Path(__file__).resolve().parent/'data_cache'/'crypto_catalog_v1.json'
LOCK=threading.RLock(); TTL=21600
VENUES=('Hyperliquid','Binance Spot','Binance Futures','Binance COIN-M','OKX','Bybit','Coinbase','Bitstamp')+btc_venues.VENUES
REVISION=6

def get(url):
    for attempt in range(2):
        try:
            with urlopen(Request(url,headers={'User-Agent':'DK public market catalog','Accept':'application/json'}),timeout=9) as r:
                data=r.read(64*1024*1024+1)
                if len(data)>64*1024*1024:raise ValueError('Catalog exceeds 64 MiB safety limit')
                return json.loads(data)
        except HTTPError as e:
            if attempt or e.code not in (500,502,503,504):raise
        except (URLError,TimeoutError,http.client.RemoteDisconnected,ssl.SSLError):
            if attempt:raise
        time.sleep(.35)

def meta(venue,code,base,quote,market='spot',segment=None):
    if not all(isinstance(x,str) and re.fullmatch(r'[A-Z0-9_-]{1,48}',x) for x in (code,base,quote)):return None
    prefix={'Binance Spot':'BINANCE','Binance Futures':'BINANCE','Binance COIN-M':'BINANCE','OKX':'OKX','Bybit':'BYBIT','Coinbase':'COINBASE','Bitstamp':'BITSTAMP'}[venue]
    pair=('BTC' if base=='XBT' else base)+quote
    if market=='spot':id=pair if venue=='Binance Spot' and quote=='USDT' else prefix+':'+pair
    elif market=='perpetual':id=(pair if venue=='Binance Futures' else prefix+':'+pair)+'.P'
    else:id=prefix+':'+code
    kind={'Binance Spot':'spot','Binance Futures':'perp','OKX':'okx','Coinbase':'coinbase','Bitstamp':'bitstamp'}.get(venue,'public_cex')
    if venue=='Binance Spot' and quote!='USDT':kind='public_cex'
    if venue=='Binance Futures' and (quote!='USDT' or market!='perpetual'):kind='public_cex';id=prefix+':'+code+('.P' if market=='perpetual' else '')
    if venue=='Bitstamp':code=code.lower()
    return id,dict(name=f'{base}/{quote} · {market}',category='Crypto',provider='Binance' if venue=='Binance Spot' else venue,frequency='live',kind=kind,code=code,baseAsset=base,quoteAsset=quote,currency=quote,perpetual=market=='perpetual',marketType=market,segment=segment or '',discovered=True)

def discover(venue,fetch=get,partial_errors=None):
    out={};errors=partial_errors if partial_errors is not None else []
    def add(*args):
        r=meta(venue,*args)
        if r:
            out[r[0]]=r[1]
            return r[1]
    if venue=='Hyperliquid':
        import hyperliquid_data as h
        return h.discover(partial_errors=errors)
    if venue.startswith('Binance'):
        path={'Binance Spot':'https://data-api.binance.vision/api/v3/exchangeInfo?showPermissionSets=false','Binance Futures':'https://fapi.binance.com/fapi/v1/exchangeInfo','Binance COIN-M':'https://dapi.binance.com/dapi/v1/exchangeInfo'}[venue]
        for r in fetch(path)['symbols']:
            if r.get('status',r.get('contractStatus'))!='TRADING':continue
            if venue=='Binance Spot' and r.get('isSpotTradingAllowed') is False:continue
            c=r.get('contractType','');m=add(r['symbol'],r['baseAsset'],r['quoteAsset'],'spot' if venue=='Binance Spot' else 'perpetual' if c=='PERPETUAL' else 'futures')
            if m:
                tags=' '.join([str(r.get('underlyingType','')), *map(str,r.get('underlyingSubType') or [])]).lower()
                m['assetClass']=next((label for keys,label in [(('stock','equity'),'Stock'),(('metal','commodity','energy'),'Commodity'),(('index',),'Index'),(('forex',),'Forex'),(('pre-ipo',),'Pre-IPO'),(('tradfi',),'TradFi')] if any(t in tags for t in keys)), 'Unclassified')
    elif venue=='OKX':
        for typ in ('SPOT','SWAP','FUTURES'):
            try:
                j=fetch('https://www.okx.com/api/v5/public/instruments?instType='+typ)
                if j.get('code')!='0':raise ValueError('OKX catalog rejected')
                for r in j['data']:
                    if r.get('state')!='live':continue
                    bits=r['instId'].split('-');base,quote=bits[:2];add(r['instId'],base,quote,'spot' if typ=='SPOT' else 'perpetual' if typ=='SWAP' else 'futures')
            except Exception as e:errors.append(typ+': '+str(e)[:100])
    elif venue=='Bybit':
        for segment in ('spot','linear','inverse'):
            try:
                cursor='';seen=set()
                for _ in range(30):
                    params={'category':segment}
                    if segment!='spot':params.update(limit=1000,status='Trading');params.update(cursor=cursor) if cursor else None
                    j=fetch('https://api.bybit.com/v5/market/instruments-info?'+urlencode(params))
                    if j.get('retCode')!=0:raise ValueError('Bybit catalog rejected: '+str(j.get('retMsg','')))
                    for r in j['result']['list']:
                        if r.get('status')!='Trading':continue
                        add(r['symbol'],r['baseCoin'],r['quoteCoin'],'spot' if segment=='spot' else 'perpetual' if 'Perpetual' in r.get('contractType','') else 'futures',segment)
                    cursor=j['result'].get('nextPageCursor')
                    if not cursor or segment=='spot':break
                    if cursor in seen:raise ValueError('Bybit pagination repeated')
                    seen.add(cursor)
                else:raise ValueError('Bybit pagination limit')
            except Exception as e:errors.append(segment+': '+str(e)[:100])
    elif venue=='Coinbase':
        for r in fetch('https://api.exchange.coinbase.com/products'):
            if r.get('status')=='online' and not r.get('trading_disabled'):add(r['id'],r['base_currency'],r['quote_currency'])
    elif venue=='Bitstamp':
        for r in fetch('https://www.bitstamp.net/api/v2/markets/'):
            if r.get('trading')!='Enabled' or r.get('market_type','SPOT').upper()!='SPOT':continue
            add(r['market_symbol'].upper(),r['base_currency'].upper(),r['counter_currency'].upper())
    elif venue in btc_venues.VENUES:
        import venue_catalog
        out,_=venue_catalog.discover(venue,fetch)
    else:raise ValueError('Unsupported venue')
    if not out:raise ValueError('No eligible active instruments')
    return out

def read():
    try:return json.loads(CACHE.read_text(encoding='utf-8'))
    except (OSError,ValueError):return {}

def cached():
    return {s:m for item in read().values() for s,m in item.get('symbols',{}).items()}

def refresh(force=False):
    # One refresh at a time; retain previously listed IDs for existing layouts on temporary failures.
    with LOCK:
        records=read();now=time.time();todo=[v for v in VENUES if force or records.get(v,{}).get('revision')!=REVISION or now-records.get(v,{}).get('attempt',0)>(TTL if records.get(v,{}).get('status')=='OK' else 120)]
        def one(v):
            try:
                if v in btc_venues.VENUES:
                    import venue_catalog
                    symbols,errors=venue_catalog.discover(v,get)
                    return v,dict(attempt=now,updated=now,revision=REVISION,symbols=symbols,status='PARTIAL' if errors else 'OK',error='; '.join(errors))
                if v in ('OKX','Bybit','Hyperliquid'):
                    errors=[];symbols=discover(v,partial_errors=errors)
                    return v,dict(attempt=now,updated=now,revision=REVISION,symbols=symbols,status='PARTIAL' if errors else 'OK',error='; '.join(errors))
                return v,dict(attempt=now,updated=now,revision=REVISION,symbols=discover(v),status='OK')
            except Exception as e:return v,{**records.get(v,{}),'attempt':now,'revision':REVISION,'status':'UNAVAILABLE','error':str(e)[:150]}
        with ThreadPoolExecutor(max_workers=10) as pool:
            for v,r in pool.map(one,todo):
                if r['status'] in ('OK','PARTIAL'):
                    # Keep delisted IDs resolvable, but hide from new searches.
                    for s,m in records.get(v,{}).get('symbols',{}).items():
                        if s not in r['symbols']:r['symbols'][s]={**m,'inactive':True} if r['status']=='OK' else m
                records[v]=r
        if todo:
            CACHE.parent.mkdir(parents=True,exist_ok=True);tmp=CACHE.with_suffix('.tmp');tmp.write_text(json.dumps(records,separators=(',',':')),encoding='utf-8');os.replace(tmp,CACHE)
        return {'symbols':{s:m for item in records.values() for s,m in item.get('symbols',{}).items()},'providers':{v:{k:x for k,x in r.items() if k!='symbols'} for v,r in records.items()}}
