import io
import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from urllib.parse import parse_qs, urlsplit
from zipfile import ZipFile

import pandas as pd

from monitor_v17 import shared_daily, sources


def fred_body(rows):
    return json.dumps({'realtime_start':'2026-12-16','count':len(rows),
                       'observations':[{'date':d,'value':v} for d,v in rows]}).encode()


class IndexBackupTests(unittest.TestCase):
    def setUp(self):
        tmp=tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.base=Path(tmp.name)
        self.data=self.base/'data/v17'
        self.data.mkdir(parents=True)
        self.enterContext(patch.multiple(sources,BASE=self.base,DATA=self.data,RAW=self.data/'raw'))
        self.enterContext(patch.dict(os.environ,FRED_API_KEY='unit-test-only'))
        self.sessions=pd.DatetimeIndex(['2026-12-11','2026-12-14','2026-12-15'])

    def reply(self,rows):
        def run(url,key,validate):
            args=parse_qs(urlsplit(url).query)
            self.requests.append(args)
            body=fred_body(rows)
            validate(body)
            return body,sources.save_evidence(body,key)
        self.requests=[]
        return patch.object(sources,'request',side_effect=run)

    def test_healthy_yahoo_never_contacts_fred_and_restores_default(self):
        prices=pd.Series([7066.17,6984.58,6893.46],index=self.sessions)
        (self.data/'price_GSPC.csv').write_text('date,value\n2026-12-14,6900.00\n')
        with patch.object(sources,'yahoo',return_value=(prices,{'source_url':'yahoo'})), \
                patch.object(sources,'fred_closes') as fred:
            result,meta=sources.index_close('^GSPC',self.sessions)
        fred.assert_not_called()
        pd.testing.assert_series_equal(result,prices)
        self.assertNotIn('fred_dates',meta)

    def test_outage_only_appends_missing_close_and_records_evidence(self):
        for code,series,close in [('GSPC','SP500','6893.46'),('VIX','VIXCLS','25.40'),('NDX','NASDAQ100','25728.480')]:
            with self.subTest(code=code):
                cache=self.data/('price_'+code+'.csv')
                cache.write_text('date,value\n2026-12-11,21.15\n2026-12-14,24.61\n')
                with patch.object(sources,'yahoo',side_effect=RuntimeError('yahoo: HTTP 429')), \
                        self.reply([('2026-12-14','24.60'),('2026-12-15',close)]):
                    values,meta=sources.index_close('^'+code,self.sessions)
                self.assertEqual(values.tolist(),[21.15,24.61,float(close)])
                args=self.requests[0]
                self.assertEqual(args['series_id'],[series])
                self.assertEqual(args['observation_start'],['2026-12-15'])
                self.assertEqual(args['observation_end'],['2026-12-15'])
                self.assertNotIn('realtime_end',args)
                self.assertEqual(meta['vintage_asof'],'2026-12-16')
                self.assertEqual(meta['fred_dates'],['2026-12-15'])
                self.assertEqual(meta['primary_error'],'HTTP 429')
                self.assertNotIn('unit-test-only',json.dumps(meta))
                self.assertEqual((self.base/meta['primary_evidence']['raw_file']).read_bytes(),cache.read_bytes())

    def test_interior_gap_preserves_yahoo_native_precision_in_shared_data(self):
        quotes=[26312.849609375,None,25728.48046875]
        raw=json.dumps({'chart':{'result':[{'meta':{'symbol':'^NDX'},
            'timestamp':[int(d.timestamp())+15*3600 for d in self.sessions],
            'indicators':{'quote':[{'close':quotes}]}}]}}).encode()
        prices,proof=sources.parse_yahoo(raw,'^NDX','2026-12-15')
        proof.update(sources.save_evidence(raw,'yahoo_NDX'))
        with patch.object(sources,'yahoo',return_value=(prices,proof)),self.reply([('2026-12-14','25951.63')]):
            values,meta=sources.index_close('^NDX',self.sessions)
        self.assertEqual(meta['close_provider'],'Yahoo')
        self.assertEqual(meta['fred_dates'],['2026-12-14'])
        self.assertEqual(values.tolist(),[26312.85,25951.63,25728.48])
        shared_daily.publish(self.data,{'price_^NDX':(values,meta)},{},self.sessions[-1])
        with ZipFile(self.data/'shared_daily.zip') as z:
            body=z.read('^NDX.csv')
            data=pd.read_csv(io.BytesIO(body),float_precision='round_trip')
            self.assertEqual(data.value.tolist(),[quotes[0],25951.63,quotes[-1]])
            self.assertEqual(json.loads(z.read('manifest.json'))['series']['^NDX']['fred_dates'],['2026-12-14'])
        (self.base/meta['raw_file']).write_bytes(b'wrong response')
        with self.assertRaisesRegex(ValueError,'hash mismatch'):
            shared_daily.publish(self.data,{'price_^NDX':(values,meta)},{},self.sessions[-1])

    def test_cold_start_requires_all_sessions_and_ignores_non_session_rows(self):
        with patch.object(sources,'yahoo',side_effect=RuntimeError('network')),self.reply([
            ('2026-12-11','7066.17'),('2026-12-12','.'),('2026-12-14','6984.58'),('2026-12-15','6893.46')]):
            values,meta=sources.index_close('^GSPC',self.sessions)
        self.assertEqual(values.tolist(),[7066.17,6984.58,6893.46])
        self.assertIsNone(meta['primary_evidence'])
        shared_daily.publish(self.data,{'price_^GSPC':(values,meta)},{},self.sessions[-1])
        with ZipFile(self.data/'shared_daily.zip') as z:
            self.assertEqual(pd.read_csv(io.BytesIO(z.read('^GSPC.csv'))).value.tolist(),values.tolist())

    def test_no_substitution_of_old_future_invalid_or_duplicate_close(self):
        for rows in [[('2026-12-14','6984.58')],[('2026-12-16','6900')],
                     [('2026-12-15','1'),('2026-12-15','2')]]+[
                         [('2026-12-15',v)] for v in ('.','nan','inf','0','-1')]:
            with self.subTest(rows=rows), self.assertRaises(ValueError):
                sources.parse_fred_closes(fred_body(rows),self.sessions[-1:])

    def test_same_day_cache_cannot_hide_late_fred_publication(self):
        (self.data/'price_VIX.csv').write_text('date,value\n2026-12-11,23.25\n2026-12-14,24.61\n2026-12-15,25.40\n')
        with patch.object(sources,'yahoo',side_effect=RuntimeError('HTTP 503')), \
                self.reply([('2026-12-14','24.61')]),self.assertRaisesRegex(RuntimeError,'FRED VIXCLS'):
            sources.index_close('^VIX',self.sessions)

    def test_damaged_cache_falls_back_to_full_actual_history(self):
        (self.data/'price_NDX.csv').write_text('broken')
        with patch.object(sources,'yahoo',side_effect=RuntimeError('HTTP 503')),self.reply([
                ('2026-12-11','26312.85'),('2026-12-14','25951.63'),('2026-12-15','25728.48')]):
            values,meta=sources.index_close('^NDX',self.sessions)
        self.assertEqual(values.tolist(),[26312.85,25951.63,25728.48])
        self.assertEqual(len(meta['fred_dates']),3)

    def test_both_fail_no_cache_promoted_or_etf_substituted(self):
        cache=self.data/'price_GSPC.csv'
        original='date,value\n2026-12-11,7066.17\n2026-12-14,6984.58\n'
        cache.write_text(original)
        with patch.object(sources,'yahoo',side_effect=RuntimeError('upstream unavailable')), \
                patch.object(sources,'fred',side_effect=RuntimeError('not requested')), \
                patch.object(sources,'fred_closes',side_effect=RuntimeError('api_key=private')) as backup:
            data,errors=sources.collect('2026-12-15',self.sessions)
        self.assertCountEqual([c.args[0] for c in backup.call_args_list],['^GSPC','^NDX','^VIX'])
        self.assertIn('price_SPY',errors)
        self.assertIn('FRED SP500',errors['price_^GSPC'])
        self.assertNotIn('private',json.dumps(errors))
        self.assertEqual(cache.read_text(),original)
        self.assertEqual(data['price_^GSPC'][1]['source_status'],'fetch_failed_using_cache')
        shared_daily.publish(self.data,data,errors,self.sessions[-1])
        with ZipFile(self.data/'shared_daily.zip') as z:
            self.assertNotIn('^GSPC.csv',z.namelist())
            self.assertEqual(json.loads(z.read('manifest.json'))['series']['^GSPC']['status'],'unavailable')
