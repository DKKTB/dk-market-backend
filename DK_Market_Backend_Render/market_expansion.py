"""16.2 public market adapters. Daily observations only; no fake candles or venue fallback."""
import json, math, time
from urllib.parse import urlencode
D=86400000

def finite(x):
    v=float(x)
    if not math.isfinite(v): raise ValueError('Non-finite market observation')
    return v

def futures(code, metric, download, now=None):
    now=int(time.time()*1000) if now is None else now
    cutoff=now//D*D
    host='https://fapi.binance.com'
    if metric=='funding':
        # Sum actual settled funding payments per UTC day, percent (not annualized).
        # Omit first day, which may be incomplete due to page boundaries.
        end=cutoff-1; events={}
        for _ in range(5):
            j=json.loads(download(host+'/fapi/v1/fundingRate?'+urlencode(dict(symbol=code,endTime=end,limit=1000))))
            if not isinstance(j,list):raise ValueError('Funding history unavailable')
            if not j:break
            for r in j:
                t=int(r['fundingTime'])
                if r.get('symbol')!=code or t>end or t<0:raise ValueError('Funding symbol or timestamp mismatch')
                events[t]=finite(r['fundingRate'])*100
            newend=min(int(r['fundingTime']) for r in j)-1
            if newend>=end:raise ValueError('Funding pagination did not advance')
            end=newend
            if len(j)<1000:break
        sums={}
        for t,v in sorted(events.items()):sums[t//D*D]=sums.get(t//D*D,0)+v
        return sorted(sums.items())[1:]
    if metric not in ('oi','oi_usdt'):raise ValueError('Unknown futures metric')
    j=json.loads(download(host+'/futures/data/openInterestHist?'+urlencode(dict(symbol=code,period='1d',limit=30))))
    if not isinstance(j,list):raise ValueError('Open interest history unavailable')
    out={}
    for r in sorted(j,key=lambda x:int(x['timestamp'])):
        t=int(r['timestamp']);v=finite(r['sumOpenInterestValue' if metric=='oi_usdt' else 'sumOpenInterest'])
        if r.get('symbol')!=code or t<0 or t>now or v<0:raise ValueError('Invalid open interest observation')
        if t//D*D<cutoff:out[t//D*D]=v
    return sorted(out.items())

def ratio(code,download,now=None):
    """Close-to-close ratios. No intraday high/low fabricated from two venues."""
    cutoff=(int(time.time()*1000) if now is None else now)//D*D
    def binance(perp):
        endpoint='https://fapi.binance.com/fapi/v1/klines' if perp else 'https://data-api.binance.vision/api/v3/klines'
        rows=json.loads(download(endpoint+'?'+urlencode(dict(symbol='BTCUSDT',interval='1d',limit=1000,endTime=cutoff-1))))
        if not isinstance(rows,list):raise ValueError('Binance ratio leg unavailable')
        return {int(r[0]):finite(r[4]) for r in rows if int(r[0])%D==0 and int(r[0])+D<=cutoff}
    spot=binance(False)
    if code=='BTC_PERP_SPOT_RATIO':left,right=binance(True),spot
    elif code=='BTC_USDT_USD_RATIO':
        j=json.loads(download('https://www.bitstamp.net/api/v2/ohlc/btcusd/?step=86400&limit=1000&exclude_current_candle=true'))
        right={int(r['timestamp'])*1000:finite(r['close']) for r in j['data']['ohlc'] if int(r['timestamp'])*1000%D==0 and int(r['timestamp'])*1000+D<=cutoff};left=spot
    else:raise ValueError('Unknown synthetic ratio')
    return [(t,v/right[t]) for t,v in sorted(left.items()) if t in right and v>0 and right[t]>0]
