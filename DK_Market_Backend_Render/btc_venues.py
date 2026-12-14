"""BTC-only expansion. Public trade OHLCV; no keys, no index/mark substitutes.
Candidates enter discovery only after a recent daily candle probe. REST only.
Volume is kept in the provider's native unit (metadata explicitly records it).
"""
import math,time
from urllib.parse import urlencode,quote
DAY=86400000
VENUES=('Kraken','Bitfinex','Bitget','Gate.io','KuCoin','MEXC','Deribit','HTX')
FRAMES=('1m','5m','15m','30m','1h','4h','12h','1d','3d','1w','1M')
MINUTES={'1m':1,'5m':5,'15m':15,'30m':30,'1h':60,'4h':240,'12h':720,'1d':1440}
# id, venue, actual wire symbol, quote, market, segment, volume unit
SPECS=(
 ('KRAKEN:BTCUSD','Kraken','XBTUSD','USD','spot','spot','BTC'),
 ('KRAKEN:BTCUSDT','Kraken','XBTUSDT','USDT','spot','spot','BTC'),
 ('KRAKEN:BTCUSD.P','Kraken','PI_XBTUSD','USD','perpetual','inverse','provider native'),
 ('KRAKEN:BTCUSD.PF','Kraken','PF_XBTUSD','USD','perpetual','linear','provider native'),
 ('BITFINEX:BTCUSD','Bitfinex','tBTCUSD','USD','spot','spot','BTC'),
 ('BITFINEX:BTCUSDT','Bitfinex','tBTCUST','USDT','spot','spot','BTC'),
 ('BITFINEX:BTCUSDT.P','Bitfinex','tBTCF0:USTF0','USDT','perpetual','linear','provider native'),
 ('BITGET:BTCUSDT','Bitget','BTCUSDT','USDT','spot','SPOT','BTC'),
 ('BITGET:BTCUSDT.P','Bitget','BTCUSDT','USDT','perpetual','USDT-FUTURES','BTC'),
 ('BITGET:BTCUSD.P','Bitget','BTCUSD','USD','perpetual','COIN-FUTURES','BTC'),
 ('GATEIO:BTCUSDT','Gate.io','BTC_USDT','USDT','spot','spot','BTC'),
 ('GATEIO:BTCUSDT.P','Gate.io','BTC_USDT','USDT','perpetual','usdt','contracts'),
 ('GATEIO:BTCUSD.P','Gate.io','BTC_USD','USD','perpetual','btc','contracts'),
 ('KUCOIN:BTCUSDT','KuCoin','BTC-USDT','USDT','spot','spot','BTC'),
 ('KUCOIN:BTCUSDT.P','KuCoin','XBTUSDTM','USDT','perpetual','linear','contracts'),
 ('KUCOIN:BTCUSD.P','KuCoin','XBTUSDM','USD','perpetual','inverse','contracts'),
 ('MEXC:BTCUSDT','MEXC','BTCUSDT','USDT','spot','spot','BTC'),
 ('MEXC:BTCUSDT.P','MEXC','BTC_USDT','USDT','perpetual','linear','contracts'),
 ('DERIBIT:BTCUSD.P','Deribit','BTC-PERPETUAL','USD','perpetual','inverse','provider native'),
 ('HTX:BTCUSDT','HTX','btcusdt','USDT','spot','spot','BTC'),
 ('HTX:BTCUSDT.P','HTX','BTC-USDT','USDT','perpetual','linear','BTC'),
 ('HTX:BTCUSD.P','HTX','BTC-USD','USD','perpetual','inverse','BTC'),
)
CANDIDATES={s:dict(name=f'Bitcoin · BTC/{q} · {market}'+(' · linear' if s.endswith('.PF') else ''),category='Crypto',provider=p,frequency='live',kind='public_cex',code=c,baseAsset='BTC',quoteAsset=q,currency=q,marketType=market,perpetual=market=='perpetual',segment=seg,volumeUnit=vol,frames=list(FRAMES),discovered=True,updateMode='REST',btcExpansion=True) for s,p,c,q,market,seg,vol in SPECS}

def checked(j,condition,label):
    if not condition:raise ValueError(label+' API rejected: '+str(j.get('message',j.get('msg',j.get('error',j.get('err-msg','invalid response')))))[:140])
    return j

def candle(t,o,h,l,c,v):
    r=dict(t=int(t),o=float(o),h=float(h),l=float(l),c=float(c),v=float(v))
    if not all(math.isfinite(x) for x in r.values()) or r['t']<=0 or r['l']<=0 or r['h']<max(r['o'],r['l'],r['c']) or r['l']>min(r['o'],r['h'],r['c']) or r['v']<0:raise ValueError('Invalid trade OHLCV')
    return r

def candles(m,frame,until,fetch,recent=False):
    if frame not in m['frames']:raise ValueError('Unsupported '+m['provider']+' timeframe')
    p,c,seg=m['provider'],m['code'],m['segment']; spot=m['marketType']=='spot'
    # Calendar buckets are aggregated from UTC daily bars by DK. 12h uses 4h
    # (Kraken spot has no 4h issue; Deribit 4h uses 60m).
    base='1d' if frame in ('3d','1w','1M') else '4h' if frame=='12h' else frame
    if p=='Deribit' and base=='4h':base='1h'
    if p=='Kraken' and spot and base=='30m':base='15m'
    minutes=MINUTES[base];ms=minutes*60000;sec=minutes*60;n=60 if recent else 500
    start=max(0,until-n*ms+1);end=until//1000;begin=start//1000
    def get(url,**q):return fetch(url+('?' + urlencode(q) if q else ''))
    if p=='Kraken' and spot:
        j=get('https://api.kraken.com/0/public/OHLC',pair=c,interval=minutes)
        checked(j,not j.get('error') and isinstance(j.get('result'),dict),'Kraken');parts=[x for k,x in j['result'].items() if k!='last']
        if len(parts)!=1:raise ValueError('Unexpected Kraken pair response')
        rows=[candle(int(x[0])*1000,*x[1:5],x[6]) for x in parts[0]]
    elif p=='Kraken':
        j=get('https://futures.kraken.com/api/charts/v1/trade/'+c+'/'+base,**{'from':begin,'to':end})
        rows=[candle(x['time'],x['open'],x['high'],x['low'],x['close'],x['volume']) for x in j['candles']]
    elif p=='Bitfinex':
        tf='1D' if base=='1d' else base
        j=get('https://api-pub.bitfinex.com/v2/candles/trade:'+tf+':'+quote(c,safe=':')+'/hist',limit=n,end=until,sort=-1)
        if not isinstance(j,list) or (j and not isinstance(j[0],list)):raise ValueError('Bitfinex candles unavailable')
        rows=[candle(x[0],x[1],x[3],x[4],x[2],x[5]) for x in j]
    elif p=='Bitget':
        tf=base if base.endswith('m') else base.upper();cursor=until;rows=[]
        for page in range(5 if base=='1d' and not recent else 1):
            endpoint='candles' if page==0 and cursor>=int(time.time()*1000)-2*ms else 'history-candles'
            try:
                j=get('https://api.bitget.com/api/v3/market/'+endpoint,category=seg,symbol=c,interval=tf,endTime=cursor,limit=min(n,100),type='MARKET')
                checked(j,j.get('code')=='00000','Bitget');part=[candle(x[0],*x[1:6]) for x in j['data'] if int(x[0])<=cursor]
            except Exception:
                if rows:break
                raise
            if not part:break
            next_cursor=min(x['t'] for x in part)-1
            if next_cursor>=cursor:break
            rows.extend(part);cursor=next_cursor
    elif p=='Gate.io':
        if spot:
            j=get('https://api.gateio.ws/api/v4/spot/candlesticks',currency_pair=c,interval=base,**{'from':begin,'to':end})
            if not isinstance(j,list):raise ValueError('Gate spot unavailable')
            rows=[candle(int(x[0])*1000,x[5],x[3],x[4],x[2],x[6]) for x in j if len(x)>=7]
        else:
            j=get('https://api.gateio.ws/api/v4/futures/'+seg+'/candlesticks',contract=c,interval=base,**{'from':begin,'to':end})
            if not isinstance(j,list):raise ValueError('Gate futures unavailable')
            rows=[candle(int(x['t'])*1000,x['o'],x['h'],x['l'],x['c'],x['v']) for x in j]
    elif p=='KuCoin':
        if spot:
            tf={'1d':'1day','4h':'4hour','1h':'1hour'}.get(base,base[:-1]+'min')
            j=get('https://api.kucoin.com/api/v1/market/candles',symbol=c,type=tf,startAt=begin,endAt=end)
            checked(j,j.get('code')=='200000','KuCoin');rows=[candle(int(x[0])*1000,x[1],x[3],x[4],x[2],x[5]) for x in j['data']]
        else:
            # Request the newest bounded window first. Some responses cap at 200
            # rows and return the oldest part of an oversized interval.
            rows=[];cursor=until;remaining=n
            while remaining>0:
                size=min(remaining,199);lower=max(0,cursor-size*ms+1)
                try:
                    j=get('https://api-futures.kucoin.com/api/v1/kline/query',symbol=c,granularity=minutes,**{'from':lower,'to':cursor})
                    checked(j,j.get('code')=='200000','KuCoin Futures')
                    part=[candle(x[0],*x[1:6]) for x in j['data'] if lower<=int(x[0])<=cursor]
                except Exception:
                    if rows:break
                    raise
                if not part:break
                rows.extend(part);remaining-=size;cursor=lower-1
                if len(part)<size-1:break
    elif p=='MEXC':
        if spot:
            # MEXC spot supports 60m rather than 1h, and 4h via 60m.
            if base=='4h':base='1h';minutes=60;ms=3600000;start=max(0,until-n*ms+1)
            tf={'1d':'1d','1h':'60m'}.get(base,base)
            j=get('https://api.mexc.com/api/v3/klines',symbol=c,interval=tf,endTime=until,limit=n)
            if not isinstance(j,list):raise ValueError('MEXC spot unavailable')
            rows=[candle(x[0],*x[1:6]) for x in j]
        else:
            tf={'1d':'Day1','4h':'Hour4','1h':'Min60'}.get(base,'Min'+str(minutes))
            j=get('https://contract.mexc.com/api/v1/contract/kline/'+c,interval=tf,start=begin,end=end)
            checked(j,j.get('success') is True and j.get('code')==0,'MEXC Futures');a=j['data']
            rows=[candle(int(t)*1000,o,h,l,k,v) for t,o,h,l,k,v in zip(*(a[x] for x in ('time','open','high','low','close','vol')),strict=True)]
    elif p=='Deribit':
        j=get('https://www.deribit.com/api/v2/public/get_tradingview_chart_data',instrument_name=c,start_timestamp=start,end_timestamp=until,resolution='1D' if base=='1d' else str(minutes))
        a=j.get('result') or {};checked(j,a.get('status')=='ok','Deribit')
        rows=[candle(t,o,h,l,k,v) for t,o,h,l,k,v in zip(*(a[x] for x in ('ticks','open','high','low','close','volume')),strict=True)]
    elif p=='HTX':
        tf={'1d':'1day','4h':'4hour','1h':'60min'}.get(base,base[:-1]+'min')
        url='https://api.huobi.pro/market/history/kline' if spot else 'https://api.hbdm.com/'+('linear-swap-ex' if seg=='linear' else 'swap-ex')+'/market/history/kline'
        args={'period':tf,'size':n,'symbol' if spot else 'contract_code':c}
        # Spot endpoint returns newest N bars only; do not pretend to paginate.
        if not spot:args.update({'from':begin,'to':end});args.pop('size',None)
        j=get(url,**args);checked(j,j.get('status')=='ok','HTX')
        rows=[candle(int(x['id'])*1000,x['open'],x['high'],x['low'],x['close'],x['amount']) for x in j['data']]
    else:raise ValueError('Unknown BTC venue')
    return base,sorted({x['t']:x for x in rows if x['t']<=until}.values(),key=lambda x:x['t'])

def probe(venue,fetch,now=None):
    now=int(time.time()*1000) if now is None else now;out={};results={}
    for s,m in CANDIDATES.items():
        if m['provider']!=venue:continue
        try:
            _,rows=candles(m,'1d',now,fetch,recent=True)
            if not rows or now-rows[-1]['t']>2*DAY:raise ValueError('No fresh daily trade candles')
            out[s]=m;results[s]={'status':'OK','count':len(rows),'last':rows[-1]['t']}
        except Exception as e:results[s]={'status':'UNAVAILABLE','error':str(e)[:160]}
    return out,results
