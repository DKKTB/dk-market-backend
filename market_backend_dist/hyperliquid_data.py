"""Public perpetual metadata and actual trade candles. No credentials."""
import json,re,time
from urllib.request import Request,urlopen
from btc_venues import candle
FRAMES=['1m','3m','5m','15m','30m','1h','2h','4h','8h','12h','1d','3d','1w','1M']
def post(payload):
    with urlopen(Request('https://api.hyperliquid.xyz/info',data=json.dumps(payload).encode(),headers={'Content-Type':'application/json','User-Agent':'DK public data'}),timeout=10) as r:
        raw=r.read(8_000_001)
        if len(raw)>8_000_000:raise ValueError('Response too large')
        return json.loads(raw)
def discover(fetch=post,partial_errors=None):
    errors=partial_errors if partial_errors is not None else []
    out={};dexes=fetch({'type':'perpDexs'})
    for dex in ['']+[d['name'] for d in dexes if isinstance(d,dict) and re.fullmatch(r'[A-Za-z0-9_-]{1,32}',d.get('name',''))]:
        try:meta=fetch({'type':'meta',**({'dex':dex} if dex else {})})
        except Exception as e:
            if not dex:raise
            errors.append(dex+': '+str(e)[:100]);continue
        for m in meta['universe']:
            code=m['name']
            if m.get('isDelisted') or not re.fullmatch(r'[A-Za-z0-9_.:-]{1,80}',code):continue
            key='HYPERLIQUID:'+code.upper()+'.P'
            out[key]=dict(name=code+' · Perpetual',category='Crypto',provider='Hyperliquid',kind='public_cex',frequency='live',code=code,marketType='perpetual',perpetual=True,discovered=True,frames=FRAMES,updateMode='REST',assetClass='Unclassified' if dex else 'Crypto',segment=dex)
    try:
        spot=fetch({'type':'spotMeta'});tokens={t['index']:t['name'] for t in spot['tokens']}
        for m in spot['universe']:
            index=int(m['index']);base,quote=(tokens[i] for i in m['tokens']);code=m['name'] if index==0 else '@'+str(index)
            pair=base.upper()+quote.upper();key='HYPERLIQUID:'+pair
            if key in out or not re.fullmatch(r'[A-Z0-9_.:-]{1,80}',pair):key='HYPERLIQUID:SPOT'+str(index)
            out[key]=dict(name=base+'/'+quote+' · Spot',category='Crypto',provider='Hyperliquid',kind='public_cex',frequency='live',code=code,baseAsset=base,quoteAsset=quote,currency=quote,marketType='spot',perpetual=False,discovered=True,frames=FRAMES,updateMode='REST',assetClass='Crypto',segment='spot')
    except Exception as e:errors.append('spot: '+str(e)[:100])
    if not out:raise ValueError('No Hyperliquid instruments')
    return out
def candles(m,frame,until,recent=False,fetch=post):
    if frame not in FRAMES:raise ValueError('Unsupported Hyperliquid timeframe')
    # API retains only the most recent 5000 candles per interval.
    ms=int(frame[:-1])*{'m':60000,'h':3600000,'d':86400000,'w':604800000,'M':2678400000}[frame[-1]]
    rows=fetch({'type':'candleSnapshot','req':{'coin':m['code'],'interval':frame,'startTime':max(0,until-ms*(60 if recent else 600)),'endTime':until}})
    if not isinstance(rows,list):raise ValueError('Invalid Hyperliquid candle response')
    return [candle(r['t'],r['o'],r['h'],r['l'],r['c'],r['v']) for r in rows if r.get('s')==m['code'] and r.get('i')==frame and int(r['t'])<=until]
