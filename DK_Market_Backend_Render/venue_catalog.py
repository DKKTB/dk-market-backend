"""Keyless listing discovery for the existing REST OHLCV adapters."""
import re
import btc_venues as b
PREFIX={'Kraken':'KRAKEN','Bitfinex':'BITFINEX','Bitget':'BITGET','Gate.io':'GATEIO','KuCoin':'KUCOIN','MEXC':'MEXC','Deribit':'DERIBIT','HTX':'HTX'}
def discover(venue,fetch):
    out={};errors=[]
    def add(code,base,quote,segment='spot',market='spot',suffix=None,asset=''):
        if not all(isinstance(x,str) and re.fullmatch(r'[A-Za-z0-9_.:-]{1,80}',x) for x in (code,base,quote)):return
        base=base.upper().replace('XBT','BTC') if base.upper()=='XBT' else base.upper();quote=quote.upper(); pair=base+quote
        key=PREFIX[venue]+':'+pair+('' if market=='spot' else suffix or '.P')
        # Keep the original IDs and exact wire identities for legacy layouts.
        for old,m in b.CANDIDATES.items():
            if m['provider']==venue and m['code'].upper()==code.upper() and m['segment']==segment:key=old;break
        if key in out and out[key]['code']!=code:key=PREFIX[venue]+':'+code.upper()+('' if market=='spot' else '.P')
        out[key]=dict(name=f'{base}/{quote} · {market}',category='Crypto',provider=venue,frequency='live',kind='public_cex',code=code,baseAsset=base,quoteAsset=quote,currency=quote,perpetual=market=='perpetual',marketType=market,segment=segment,volumeUnit=base if market=='spot' else 'provider native',frames=list(b.FRAMES),discovered=True,updateMode='REST',btcExpansion=True,assetClass=asset or 'Unclassified')
    def run(label,fn):
        try:fn()
        except Exception as e:errors.append(label+': '+str(e)[:100])
    def data(url,key='data',check=None):
        j=fetch(url)
        if check and not check(j):raise ValueError('API rejected')
        return j[key] if key else j
    if venue=='Kraken':
        def spot():
            for r in data('https://api.kraken.com/0/public/AssetPairs','result',lambda j:not j.get('error')).values():
                if r.get('status')!='online' or '/' not in r.get('wsname',''):continue
                base,quote=r['wsname'].split('/');add(r['altname'],base,quote)
        def futures():
            for r in data('https://futures.kraken.com/derivatives/api/v3/instruments','instruments'):
                code=r['symbol'];parts=code.split('_')
                if not r.get('tradeable') or r.get('isExpired') or len(parts)!=2 or parts[0] not in ('PI','PF'):continue
                pair=parts[1];quote=next((q for q in ('USDT','USDC','USD','EUR') if pair.endswith(q)),None)
                if quote:add(code,pair[:-len(quote)],quote,'inverse' if parts[0]=='PI' else 'linear','perpetual','.PF' if parts[0]=='PF' else '.P')
        run('spot',spot);run('futures',futures)
    elif venue=='Bitfinex':
        def spot():
            for code in data('https://api-pub.bitfinex.com/v2/conf/pub:list:pair:exchange',None)[0]:
                if ':' in code:base,quote=code.split(':',1)
                else:base,quote=code[:-3],code[-3:]
                add('t'+code,base,{'UST':'USDT','UDC':'USDC'}.get(quote,quote))
        def futures():
            for code in data('https://api-pub.bitfinex.com/v2/conf/pub:list:pair:futures',None)[0]:
                if ':' not in code:continue
                base,quote=code.split(':',1);add('t'+code,base.removesuffix('F0'),{'UST':'USDT','UDC':'USDC'}.get(quote.removesuffix('F0'),quote.removesuffix('F0')),'linear','perpetual')
        run('spot',spot);run('futures',futures)
    elif venue=='Bitget':
        def segment(seg):
            for r in data('https://api.bitget.com/api/v3/market/instruments?category='+seg,check=lambda j:j.get('code')=='00000'):
                if r.get('status',r.get('symbolStatus')) not in ('online','normal','listed'):continue
                if seg!='SPOT' and str(r.get('deliveryPeriod','')).lower() not in ('','0','none','perpetual','swap'):continue
                add(r['symbol'],r['baseCoin'],r['quoteCoin'],seg,'spot' if seg=='SPOT' else 'perpetual',asset=r.get('instrumentType') or r.get('symbolType',''))
        for seg in ('SPOT','USDT-FUTURES','COIN-FUTURES','USDC-FUTURES'):run(seg,lambda seg=seg:segment(seg))
    elif venue=='Gate.io':
        def spot():
            for r in data('https://api.gateio.ws/api/v4/spot/currency_pairs',None):
                if r.get('trade_status')=='tradable':add(r['id'],r['base'],r['quote'])
        def fut(seg):
            for r in data('https://api.gateio.ws/api/v4/futures/'+seg+'/contracts',None):
                if r.get('in_delisting') or r.get('status') in ('delisted','delisting'):continue
                base,quote=r['name'].split('_',1);add(r['name'],base,quote,seg,'perpetual')
        run('spot',spot)
        for seg in ('usdt','btc'):run(seg,lambda seg=seg:fut(seg))
    elif venue=='KuCoin':
        def spot():
            for r in data('https://api.kucoin.com/api/v2/symbols',check=lambda j:j.get('code')=='200000'):
                if r.get('enableTrading'):add(r['symbol'],r['baseCurrency'],r['quoteCurrency'])
        def fut():
            for r in data('https://api-futures.kucoin.com/api/v1/contracts/active',check=lambda j:j.get('code')=='200000'):
                if r.get('expireDate') or r.get('status') not in ('Open','open'):continue
                add(r['symbol'],r['baseCurrency'],r['quoteCurrency'],'inverse' if r.get('isInverse') else 'linear','perpetual')
        run('spot',spot);run('futures',fut)
    elif venue=='MEXC':
        def spot():
            for r in data('https://api.mexc.com/api/v3/exchangeInfo','symbols'):
                if str(r.get('status')) not in ('1','ENABLED','TRADING') or r.get('isSpotTradingAllowed') is False:continue
                add(r['symbol'],r['baseAsset'],r['quoteAsset'])
        def fut():
            for r in data('https://contract.mexc.com/api/v1/contract/detail',check=lambda j:j.get('success') is True):
                if r.get('state')!=0:continue
                add(r['symbol'],r['baseCoin'],r['quoteCoin'],'linear','perpetual')
        run('spot',spot);run('futures',fut)
    elif venue=='Deribit':
        for currency in ('BTC','ETH','USDC'):
            def fut(currency=currency):
                for r in data('https://www.deribit.com/api/v2/public/get_instruments?currency='+currency+'&kind=future&expired=false','result'):
                    if r.get('is_active') and r.get('settlement_period')=='perpetual':add(r['instrument_name'],r['base_currency'],r['quote_currency'],'inverse' if r.get('instrument_type')=='reversed' else 'linear','perpetual')
            run(currency,fut)
    elif venue=='HTX':
        def spot():
            for r in data('https://api.huobi.pro/v1/common/symbols',check=lambda j:j.get('status')=='ok'):
                if r.get('state')=='online':add(r['symbol'],r['base-currency'],r['quote-currency'])
        def fut(seg):
            path='linear-swap-api' if seg=='linear' else 'swap-api'
            for r in data('https://api.hbdm.com/'+path+'/v1/swap_contract_info',check=lambda j:j.get('status')=='ok'):
                if r.get('contract_status')!=1:continue
                base,quote=r['contract_code'].split('-',1);add(r['contract_code'],base,quote,seg,'perpetual')
        run('spot',spot)
        for seg in ('linear','inverse'):run(seg,lambda seg=seg:fut(seg))
    if not out:raise ValueError('; '.join(errors) or 'No active instruments')
    return out,errors
