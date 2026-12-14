"""Public Coinbase / OKX candles, no credentials. UTC, actual OHLCV only."""
import crypto_catalog, btc_venues
import json, time, urllib.parse as u, urllib.request as req
from datetime import datetime, timezone
from pathlib import Path
REGISTRY=json.loads((Path(__file__).parent/'dist/symbol-registry.json').read_text())
CANDIDATES=json.loads((Path(__file__).parent/'dist/public-candidates.json').read_text())
COINBASE={'1m':60,'5m':300,'15m':900,'1h':3600,'6h':21600,'1d':86400,'1w':86400,'1M':86400}
OKX={'1m':'1m','3m':'3m','5m':'5m','15m':'15m','30m':'30m','1h':'1H','2h':'2H','4h':'4H','6h':'6Hutc','12h':'12Hutc','1d':'1Dutc','3d':'3Dutc','1w':'1Wutc','1M':'1Mutc'}
def get(url):
    with req.urlopen(req.Request(url,headers={'User-Agent':'DK personal chart','Accept':'application/json'}),timeout=5 if any(host in url for host in ('www.okx.com/','api-futures.kucoin.com/','api.bitget.com/')) else 10) as r:
        raw=r.read(2_000_001)
        if len(raw)>2_000_000:raise ValueError('Candle response exceeds limit')
        return json.loads(raw)
def candles(symbol,frame,end=None,recent=False):
    m=REGISTRY.get(symbol) or crypto_catalog.cached().get(symbol) or CANDIDATES.get(symbol,{}) or btc_venues.CANDIDATES.get(symbol,{})
    kind=m.get('kind');code=m.get('code');until=int(end) if end is not None else int(time.time()*1000)
    if kind=='coinbase':
        sec=COINBASE.get(frame)
        if not sec:raise ValueError('Unsupported Coinbase timeframe')
        base='1d' if frame in ('1w','1M') else frame
        # More than one page for weekly/monthly initial window, bounded; avoid partial overlap.
        pages=4 if frame in ('1w','1M','1d') and end is None and not recent else 1;rows=[]
        for _ in range(pages):
            stop=until//(sec*1000)*sec;start=stop-299*sec
            iso=lambda t:datetime.fromtimestamp(t,timezone.utc).isoformat()
            try:
                j=get('https://api.exchange.coinbase.com/products/'+code+'/candles?'+u.urlencode(dict(granularity=sec,start=iso(start),end=iso(until//1000))))
                if not isinstance(j,list):raise ValueError('Invalid Coinbase response')
            except Exception:
                if rows:break
                raise
            part=[dict(t=int(x[0])*1000,o=float(x[3]),h=float(x[2]),l=float(x[1]),c=float(x[4]),v=float(x[5])) for x in j if start<=int(x[0])<=stop and int(x[0])*1000<=until]
            if not part:break
            rows+=part;until=min(x['t'] for x in part)-1
    elif kind=='bitstamp':
        steps={'1m':60,'5m':300,'15m':900,'30m':1800,'1h':3600,'2h':7200,'4h':14400,'1d':86400}
        sec=steps.get(frame)
        if not sec:raise ValueError('Unsupported native Bitstamp timeframe')
        base=frame;stop=until//1000;limit=60 if recent else 1000
        j=get('https://www.bitstamp.net/api/v2/ohlc/'+str(code).lower()+'/?'+u.urlencode(dict(step=sec,limit=limit,end=stop,start=max(0,stop-(limit-1)*sec))))
        rows=[btc_venues.candle(int(x['timestamp'])*1000,x['open'],x['high'],x['low'],x['close'],x['volume']) for x in j['data']['ohlc'] if int(x['timestamp'])*1000<=until]
    elif kind=='okx':
        bar=OKX.get(frame)
        if not bar:raise ValueError('Unsupported OKX timeframe')
        base=frame;rows=[];pages=3 if frame=='1d' and end is None and not recent else 1
        for page in range(pages):
            historical=end is not None or page>0
            params=dict(instId=code,bar=bar,limit=100 if historical else 300)
            if historical:params['after']=str(until+1)
            try:
                j=get('https://www.okx.com/api/v5/market/'+('history-candles' if historical else 'candles')+'?'+u.urlencode(params))
                if j.get('code')!='0':raise ValueError('OKX: '+str(j.get('msg','unavailable')))
                part=[dict(t=int(x[0]),o=float(x[1]),h=float(x[2]),l=float(x[3]),c=float(x[4]),v=float(x[5] if not (m.get('perpetual') or m.get('marketType')=='futures') else x[6])) for x in j['data'] if int(x[0])<=until]
            except Exception:
                if rows:break
                raise
            if not part:break
            rows.extend(part);until=min(x['t'] for x in part)-1
    elif kind in ('spot','perp','public_cex'):
        provider=m['provider'];base=frame;code=code or symbol.removesuffix('.P')
        if m.get('btcExpansion'):
            base,rows=btc_venues.candles(m,frame,until,get,recent)
        elif provider=='Hyperliquid':
            import hyperliquid_data
            rows=hyperliquid_data.candles(m,frame,until,recent)
        elif provider=='Bybit':
            interval={'1m':'1','3m':'3','5m':'5','15m':'15','30m':'30','1h':'60','2h':'120','4h':'240','6h':'360','12h':'720','1d':'D','1w':'W','1M':'M'}.get(frame)
            if not interval:raise ValueError('Unsupported Bybit timeframe')
            j=get('https://api.bybit.com/v5/market/kline?'+u.urlencode(dict(category=m['segment'],symbol=code,interval=interval,end=until,limit=1000)))
            if j.get('retCode')!=0 or j.get('result',{}).get('symbol')!=code:raise ValueError('Bybit candle response rejected')
            rows=[dict(t=int(x[0]),o=float(x[1]),h=float(x[2]),l=float(x[3]),c=float(x[4]),v=float(x[6] if m['segment']=='inverse' else x[5])) for x in j['result']['list']]
        elif provider in ('Binance','Binance Futures','Binance COIN-M'):
            endpoint={'Binance':'https://data-api.binance.vision/api/v3/klines','Binance Futures':'https://fapi.binance.com/fapi/v1/klines','Binance COIN-M':'https://dapi.binance.com/dapi/v1/klines'}[provider]
            j=get(endpoint+'?'+u.urlencode(dict(symbol=code,interval=frame,endTime=until,limit=1000)))
            if not isinstance(j,list):raise ValueError('Binance candle response rejected')
            rows=[dict(t=int(x[0]),o=float(x[1]),h=float(x[2]),l=float(x[3]),c=float(x[4]),v=float(x[7] if provider=='Binance COIN-M' else x[5])) for x in j]
        else:raise ValueError('Unknown public venue')
        rows=[x for x in rows if x['t']<=until]
    else:raise ValueError('Unknown exchange symbol')
    rows=sorted({x['t']:x for x in rows}.values(),key=lambda x:x['t'])
    # Refuse an ancient response as a successful current BTC chart load.
    # Historical pagination explicitly supplies end and is exempt.
    if m.get('btcExpansion') and m.get('baseAsset')=='BTC' and end is None and rows and int(time.time()*1000)-rows[-1]['t']>2*btc_venues.DAY and frame=='1d':
        raise ValueError('Stale daily trade candles: latest observation older than two days')
    return {'symbol':symbol,'base':base,'rows':rows}
