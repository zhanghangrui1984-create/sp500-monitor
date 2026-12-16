"""Package only dated public market observations from this run's verified responses."""
from hashlib import sha256
from zipfile import ZipFile, ZIP_DEFLATED, BadZipFile
import io, json
import pandas as pd
from .sources import INDEX_FRED, parse_fred_closes

ETFS = ('XLF', 'SPY', 'XLY', 'XLI', 'XLB', 'XLP', 'XLV', 'XLU')
MACRO = ('NFCI', 'CFNAIDIFF', 'CPIAUCSL', 'DCPF3M', 'DTB3')

def verified_bytes(data_dir,meta):
    raw=(data_dir.parents[1]/meta['raw_file']).read_bytes()
    if sha256(raw).hexdigest()!=meta['sha256']:
        raise ValueError('Shared input hash mismatch')
    return raw

def native_yahoo(source,code,asof,meta):
    chart=source['chart']['result'][0]
    if chart['meta']['symbol']!=code:
        raise ValueError('Shared symbol mismatch')
    idx=pd.to_datetime(chart['timestamp'],unit='s',utc=True).tz_convert('America/New_York').tz_localize(None).normalize()
    values=pd.Series(chart['indicators']['quote'][0]['close'],index=idx,dtype=float).loc[:asof]
    if pd.isna(values.get(asof)) and meta.get('close_completion'):
        values.loc[asof]=chart['meta']['regularMarketPrice']
    return values

def prior_native(data_dir,code,values):
    # The SP cache is rounded to cents. Retain the previously shared precision
    # only on dates where it agrees with the verified cache at that precision.
    try:
        with ZipFile(data_dir/'shared_daily.zip') as z:
            info=json.loads(z.read('manifest.json'))['series'][code]
            body=z.read(code+'.csv')
        if info['status']=='available' and sha256(body).hexdigest()==info['sha256']:
            prior=pd.read_csv(io.BytesIO(body),index_col='date',parse_dates=['date'],float_precision='round_trip')['value']
            prior=prior.reindex(values.index)
            return values.where(prior.round(2)!=values,prior)
    except (OSError,KeyError,ValueError,BadZipFile):
        pass
    return values

def shared_index(data_dir,code,values,meta,raw,asof):
    if meta.get('source_status')!='fred_fallback':
        return native_yahoo(json.loads(raw),code,asof,meta)
    if meta['series_id']!=INDEX_FRED[code]:
        raise ValueError('Shared FRED symbol mismatch')
    dates=pd.DatetimeIndex(meta['fred_dates'])
    closes=parse_fred_closes(raw,dates)
    base=meta['primary_evidence']
    result=pd.Series(index=values.index,dtype=float)
    if base:
        body=verified_bytes(data_dir,base)
        if base['kind']=='yahoo':
            result=native_yahoo(json.loads(body),code,asof,base).reindex(values.index)
        else:
            cached=pd.read_csv(io.BytesIO(body),index_col='date',parse_dates=['date']).value
            result=prior_native(data_dir,code,cached.reindex(values.index))
    result.loc[dates]=closes
    if result.isna().any() or not result.round(2).eq(values).all():
        raise ValueError('Shared index differs from model input '+code)
    return result

def publish(data_dir, sources, errors, asof):
    manifest = {'market_date': str(asof.date()), 'series': {}}
    temp = data_dir/'shared_daily.pending'
    with ZipFile(temp, 'w', ZIP_DEFLATED) as out:
        for code in (*ETFS, '^NDX', '^GSPC', *MACRO):
            key = code if code in MACRO else 'price_'+code
            if key in errors or key not in sources:
                manifest['series'][code] = {'status': 'unavailable'}
                continue
            values, meta = sources[key]
            raw = verified_bytes(data_dir,meta)
            if code in MACRO:
                # Before model-specific release alignment, same market-date FRED vintage.
                rows = json.loads(raw)['observations']
                values = pd.Series({r['date']: float(r['value']) for r in rows if r['value'] != '.'})
            elif code.startswith('^'):
                # Preserve native precision for consumers. SP uses its own rounding.
                values=shared_index(data_dir,code,values,meta,raw,asof)
            body = values.rename('value').to_csv(index_label='date').encode()
            out.writestr(code+'.csv', body)
            manifest['series'][code] = {'status':'available','sha256':sha256(body).hexdigest(),
                                        'source_sha256':meta['sha256'],'retrieved_at':meta['retrieved_at']}
            if meta.get('source_status')=='fred_fallback':
                manifest['series'][code].update(fred_series=meta['series_id'],fred_dates=meta['fred_dates'],
                    base_sha256=(meta.get('primary_evidence') or {}).get('sha256'))
        out.writestr('manifest.json', json.dumps(manifest))
    temp.replace(data_dir/'shared_daily.zip')

