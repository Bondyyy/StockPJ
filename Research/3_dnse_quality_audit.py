"""DNSE targeted audit. Place beside 2_dnse_history_depth.py in Research/.
Optional: --full-duplicates replays all nonempty historical windows from prior report.
Never overwrites original historical CSV. All outputs are diagnostic only.
"""
import argparse
import importlib.util
import json
from pathlib import Path
from datetime import date, timedelta
import numpy as np
import pandas as pd

HERE = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location('dnse_depth', HERE / '2_dnse_history_depth.py')
if spec is None or not (HERE / '2_dnse_history_depth.py').exists():
    raise SystemExit('Place this file beside 2_dnse_history_depth.py in Research/')
dnse = importlib.util.module_from_spec(spec)
spec.loader.exec_module(dnse)
DATA = dnse.ROOT / 'Data'
OUT = DATA / 'dnse_quality_audit'
OLD_REPORT = DATA / 'dnse_ohlcv_depth_3stocks_report.json'
COLS = dnse.COLS
KEY = ['symbol', 'date']
VALUES = ['timestamp', 'open', 'high', 'low', 'close', 'volume']
FIELDS = dict(zip(VALUES, ['t','o','h','l','c','v']))
SYMBOLS = ['HPG','ACB','FPT']
# Historical close in thousand VND as displayed by Stockbiz; verify independently.
EVENTS = [
    ('HPG','2026-05-22','2026-05-25',26.35,24.10,0.10,0.0),
    ('ACB','2026-06-12','2026-06-15',26.50,22.75,0.13,0.70),
    ('FPT','2026-09-18','2026-09-21',71.70,66.40,0.10,0.0),
]
A = date(2019,7,21)
B = date(2019,10,18)


def iso(d):
    return date.fromisoformat(d) if isinstance(d,str) else d


def records(df):
    return json.loads(df.to_json(orient='records', date_format='iso'))


def parse(payload, symbol, start, end, tag, page):
    if not isinstance(payload,dict):
        raise RuntimeError('Unexpected schema')
    status = str(payload.get('s','')).lower()
    if status == 'no_data' and not payload.get('t'):
        return pd.DataFrame(columns=COLS+['test','page','issue'])
    if status not in ('','ok'):
        raise RuntimeError('Unexpected OHLC status')
    if not all(isinstance(payload.get(k),list) for k in FIELDS.values()):
        raise RuntimeError('Missing OHLC arrays')
    if len({len(payload[k]) for k in FIELDS.values()}) != 1:
        raise RuntimeError('Different array lengths')
    df = pd.DataFrame({c:payload[k] for c,k in FIELDS.items()})
    for c in VALUES:
        df[c] = pd.to_numeric(df[c],errors='coerce')
    df.insert(0,'date',pd.to_datetime(df.timestamp,unit='s',utc=True,errors='coerce').dt.tz_convert(dnse.VN_TZ).dt.strftime('%Y-%m-%d'))
    df.insert(0,'symbol',symbol)
    df['test'],df['page'],df['issue']=tag,page,''
    finite = np.isfinite(df[VALUES].astype(float)).all(axis=1)
    checks = {
        'NULL_OR_NONFINITE': ~finite,
        'NONPOSITIVE_PRICE': (df[['open','high','low','close']]<=0).any(axis=1),
        'NEGATIVE_VOLUME': df.volume<0,
        'HIGH_TOO_LOW': df.high<df[['open','low','close']].max(axis=1),
        'LOW_TOO_HIGH': df.low>df[['open','high','close']].min(axis=1),
        'INVALID_TIMESTAMP': df.date.isna() | (df.timestamp%1!=0),
        'OUTSIDE_WINDOW': (df.timestamp<start)|(df.timestamp>end),
    }
    for reason,mask in checks.items():
        df.loc[mask.fillna(False),'issue'] += reason+';'
    return df


def fetch(symbol, a, b, tag, raw, frames):
    start,end=dnse.ts(a),dnse.ts(b+timedelta(days=1))-1
    cursor=start
    total=0
    for page in range(1,101):
        payload=dnse.get_json('/price/ohlc',{'symbol':symbol,'type':'STOCK','resolution':'1D','from':cursor,'to':end})
        raw.append({'test':tag,'symbol':symbol,'from':str(a),'to':str(b),'page':page,'response':payload})
        df=parse(payload,symbol,cursor,end,tag,page)
        if not df.empty:
            frames.append(df)
            total+=len(df)
        nxt=int(payload.get('nextTime') or 0)
        if not nxt or nxt>end:
            return total
        if nxt<=cursor or (not df.empty and nxt<=df.timestamp.max()):
            raise RuntimeError('nextTime ambiguous; check raw response')
        cursor=nxt
    raise RuntimeError('Page limit')


def summarize_events(valid):
    rows=[]
    for symbol,pre,post,raw_pre,raw_post,ratio,cash in EVENTS:
        item={'symbol':symbol,'before':pre,'ex_date':post,'stock_ratio':ratio,'cash_thousand_vnd':cash,'reference_raw_before':raw_pre,'reference_raw_after':raw_post}
        sub=valid[(valid.symbol==symbol)&(valid.test==f'event_{symbol}')]
        for label,day,ref in [('before',pre,raw_pre),('after',post,raw_post)]:
            vals=sorted(set(float(v) for v in sub.loc[sub.date==day,'close']))
            item[f'dnse_{label}_closes']=vals
            item[f'dnse_{label}_to_raw_ratios']=[round(v/ref,6) for v in vals]
        item['theoretical_ex_reference_thousand_vnd']=round((raw_pre-cash)/(1+ratio),4)
        before=item['dnse_before_closes']; after=item['dnse_after_closes']
        if len(before)==len(after)==1:
            item['observed_return_pct']=round((after[0]/before[0]-1)*100,4)
            item['raw_reference_return_pct']=round((raw_post/raw_pre-1)*100,4)
            item['event_neutral_reference_return_pct']=round((raw_post/item['theoretical_ex_reference_thousand_vnd']-1)*100,4)
        rows.append(item)
    return rows


def main():
    ap=argparse.ArgumentParser()
    ap.add_argument('--full-duplicates',action='store_true',help='Replay historical OK and ERROR windows; requires old JSON report')
    args=ap.parse_args()
    if not dnse.API_KEY or not dnse.API_SECRET:
        raise SystemExit('Missing DNSE_API_KEY or DNSE_API_SECRET in .env')
    old=json.loads(OLD_REPORT.read_text(encoding='utf-8-sig')) if OLD_REPORT.exists() else {}
    if args.full_duplicates and not old:
        raise SystemExit('Missing prior history report: '+str(OLD_REPORT))
    tests=[]
    for s in SYMBOLS:
        tests.append((s,A,B,f'original_2019_{s}'))
        a=A
        while a<=B:
            b=min(a+timedelta(days=29),B)
            tests.append((s,a,b,f'split_2019_{s}_{a}'))
            a=b+timedelta(days=1)
    for s,pre,post,*_ in EVENTS:
        tests.append((s,iso(pre)-timedelta(days=3),iso(post)+timedelta(days=3),f'event_{s}'))
    for s in SYMBOLS:
        tests.append((s,date(2012,2,28),date(2012,5,27),f'earliest_{s}'))
    if args.full_duplicates:
        for w in old['windows']:
            if w['status'] in ('OK','ERROR'):
                a,b=iso(w['from']),iso(w['to'])
                if (a,b) in [(A,B),(date(2012,2,28),date(2012,5,27))]:
                    continue
                tests.append((w['symbol'],a,b,f'replay_{w["symbol"]}_{a}'))
    raw,frames,results=[],[],[]
    stopped=False
    try:
        for i,(s,a,b,tag) in enumerate(tests,1):
            result={'test':tag,'symbol':s,'from':str(a),'to':str(b)}
            try:
                n=fetch(s,a,b,tag,raw,frames)
                result.update(status='OK' if n else 'NO_DATA',rows=n)
            except (RuntimeError,ValueError,TypeError,KeyError,OverflowError) as e:
                result.update(status='ERROR',error=str(e))
            results.append(result)
            print(f'[{i}/{len(tests)}] {tag}: {result["status"]} | {result.get("rows",result.get("error",""))}',flush=True)
    except (dnse.StopCollection,KeyboardInterrupt) as e:
        stopped=True
        print('STOP:',e or 'Ctrl+C')
    finally:
        dnse.SESSION.close()
    OUT.mkdir(parents=True,exist_ok=True)
    allrows=pd.concat(frames,ignore_index=True) if frames else pd.DataFrame(columns=COLS+['test','page','issue'])
    invalid=allrows[allrows.issue!=''].copy()
    valid=allrows[allrows.issue==''].copy()
    # Only non-identical values count as a conflict; repeated tests alone are not a conflict.
    versions=valid.drop_duplicates(COLS)
    conflict_keys=versions.loc[versions.duplicated(KEY,keep=False),KEY].drop_duplicates()
    conflicts=allrows.merge(conflict_keys,on=KEY,how='inner')
    # Compare old retained CSV with new valid observations without replacing old values.
    baseline=pd.DataFrame(columns=COLS)
    old_csv=DATA / 'dnse_ohlcv_depth_3stocks_partial.csv'
    if not old_csv.exists():
        old_csv=DATA / 'dnse_ohlcv_depth_3stocks.csv'
    if old_csv.exists():
        baseline=pd.read_csv(old_csv,dtype={'date':str})[COLS]
    comparison=versions[COLS].merge(baseline,on=KEY,suffixes=('_new','_old'))
    changed=pd.Series(False,index=comparison.index)
    for c in VALUES:
        changed |= ~np.isclose(pd.to_numeric(comparison[c+'_new'],errors='coerce').astype(float),pd.to_numeric(comparison[c+'_old'],errors='coerce').astype(float),rtol=0,atol=1e-9,equal_nan=True)
    changed_rows=comparison.loc[changed]
    # 2019 candidates: exclude any key with bad data, incompatible versions, or changed baseline.
    blocked=pd.concat([invalid[KEY],conflict_keys,changed_rows[KEY]],ignore_index=True).dropna().drop_duplicates()
    candidate=versions[versions.test.str.contains('_2019_',na=False)&versions.date.between(str(A),str(B))][COLS]
    candidate=candidate.merge(blocked.assign(blocked=True),on=KEY,how='left')
    candidate=candidate[candidate.blocked.isna()][COLS].sort_values(KEY)
    recovered=candidate.merge(baseline[KEY].drop_duplicates().assign(exists=True),on=KEY,how='left')
    recovered=recovered[recovered.exists.isna()][COLS]
    # A missing baseline cannot establish that candidates are truly recovered rows.
    events=summarize_events(valid)
    for name,df in [('observations',allrows),('invalid_rows',invalid),('conflicts',conflicts),('changed_vs_old',changed_rows),('2019_candidates',candidate),('2019_new_keys',recovered)]:
        df.to_csv(OUT/f'{name}.csv',index=False,encoding='utf-8-sig')
    (OUT/'raw_responses.json').write_text(json.dumps(raw,ensure_ascii=False,indent=2),encoding='utf-8')
    report={'mode':'full' if args.full_duplicates else 'targeted','planned_tests':len(tests),'completed_tests':len(results),'http_requests':dnse.REQUEST_COUNT,'interrupted':stopped,'failed_tests':sum(r['status']=='ERROR' for r in results),'baseline_present':not baseline.empty,'invalid_observations':len(invalid),'invalid_distinct_rows':len(invalid.drop_duplicates(COLS+['issue'])),'conflicting_valid_keys':len(conflict_keys),'changed_vs_old_keys':len(changed_rows[KEY].drop_duplicates()),'2019_candidates_by_symbol':candidate.groupby('symbol').size().to_dict(),'2019_new_keys_by_symbol':recovered.groupby('symbol').size().to_dict() if not baseline.empty else None,'invalid_details':records(invalid.drop_duplicates(COLS+['issue'])),'conflicting_details':records(conflicts.drop_duplicates(COLS+['issue'])),'changed_vs_old_details':records(changed_rows.head(30)),'events':events,'tests':results}
    (OUT/'report.json').write_text(json.dumps(report,ensure_ascii=False,indent=2),encoding='utf-8')
    print('\n=== AUDIT ===')
    print(json.dumps({k:v for k,v in report.items() if k not in ('tests','invalid_details','conflicting_details','changed_vs_old_details')},ensure_ascii=False,indent=2))
    print('Output:',OUT)
    print('Diagnostic only; original CSV unchanged.')

if __name__=='__main__':
    main()
