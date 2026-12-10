import os
import time
import hmac
import hashlib
import base64
import uuid
import json
from pathlib import Path
from datetime import datetime, timedelta, timezone, date
from email.utils import format_datetime
from urllib.parse import quote

import requests
import pandas as pd
from dotenv import load_dotenv

# Dat file tai StockProject/Research/2_dnse_history_depth.py
ROOT = Path(__file__).resolve().parent.parent
load_dotenv(ROOT / '.env')
API_KEY = os.getenv('DNSE_API_KEY', '').strip()
API_SECRET = os.getenv('DNSE_API_SECRET', '').strip()
BASE_URL = 'https://openapi.dnse.com.vn'
SYMBOLS = ['HPG', 'ACB', 'FPT']
START_DATE = date(2000, 1, 1)
VN_TZ = timezone(timedelta(hours=7))
END_DATE = datetime.now(VN_TZ).date() - timedelta(days=1)
WINDOW_DAYS = 90
DELAY = 0.25
MAX_PAGES = 100
OUT = ROOT / 'Data' / 'dnse_ohlcv_depth_3stocks.csv'
COLS = ['symbol', 'date', 'timestamp', 'open', 'high', 'low', 'close', 'volume']
SESSION = requests.Session()
REQUEST_COUNT = 0


class StopCollection(Exception):
    pass


def ts(day):
    return int(datetime.combine(day, datetime.min.time(), tzinfo=VN_TZ).timestamp())


def get_json(path, params):
    global REQUEST_COUNT
    for attempt in range(3):
        aux_date = format_datetime(datetime.now(timezone.utc))
        nonce = uuid.uuid4().hex
        signing = f'(request-target): get {path}\nx-aux-date: {aux_date}\nnonce: {nonce}'
        digest = hmac.new(API_SECRET.encode(), signing.encode(), hashlib.sha256).digest()
        signature = quote(base64.b64encode(digest).decode(), safe='')
        headers = {
            'X-API-Key': API_KEY,
            'X-Aux-Date': aux_date,
            'X-Signature': f'Signature keyId="{API_KEY}",algorithm="hmac-sha256",headers="(request-target) x-aux-date",signature="{signature}",nonce="{nonce}"',
            'version': '2026-07-23',
        }
        time.sleep(DELAY)
        REQUEST_COUNT += 1
        try:
            r = SESSION.get(BASE_URL + path, headers=headers, params=params,
                            timeout=(10, 30), allow_redirects=False)
        except requests.RequestException as exc:
            if attempt == 2:
                raise RuntimeError(type(exc).__name__) from None
            time.sleep(2 ** attempt)
            continue
        if r.status_code in (401, 403, 429):
            raise StopCollection(f'HTTP {r.status_code}: kiem tra quyen hoac han muc.')
        if r.status_code >= 500 and attempt < 2:
            time.sleep(2 ** attempt)
            continue
        if r.status_code != 200:
            raise RuntimeError(f'HTTP {r.status_code}')
        try:
            return r.json()
        except ValueError:
            raise RuntimeError('Invalid JSON') from None


def get_ohlcv(symbol, start, end, frames):
    # from/to la Unix seconds; end inclusive, cac cua so khong chong lan.
    cursor = start
    rows = 0
    pages = 0
    for _ in range(MAX_PAGES):
        data = get_json('/price/ohlc', {
            'symbol': symbol, 'type': 'STOCK', 'resolution': '1D',
            'from': cursor, 'to': end,
        })
        pages += 1
        if not isinstance(data, dict):
            raise RuntimeError('Unexpected OHLC schema')
        status = str(data.get('s', '')).lower()
        if status not in ('', 'ok', 'no_data'):
            raise RuntimeError('Unexpected OHLC status')
        fields = {'timestamp': 't', 'open': 'o', 'high': 'h', 'low': 'l', 'close': 'c', 'volume': 'v'}
        if status == 'no_data' and not data.get('t'):
            df = pd.DataFrame(columns=COLS)
        else:
            if not all(isinstance(data.get(k), list) for k in fields.values()):
                raise RuntimeError('Missing OHLC arrays')
            df = pd.DataFrame({col: data[k] for col, k in fields.items()})
            if not df.empty:
                for col in fields:
                    df[col] = pd.to_numeric(df[col], errors='raise')
                if df.isna().any().any():
                    raise RuntimeError('Null OHLC values')
                if ((df['timestamp'] < cursor) | (df['timestamp'] > end)).any():
                    raise RuntimeError('OHLC timestamp outside requested range')
                if ((df['high'] < df[['open', 'low', 'close']].max(axis=1)) |
                    (df['low'] > df[['open', 'high', 'close']].min(axis=1)) |
                    (df[['open', 'high', 'low', 'close']] <= 0).any(axis=1) |
                    (df['volume'] < 0)).any():
                    raise RuntimeError('Invalid OHLCV values')
                df.insert(0, 'date', pd.to_datetime(df['timestamp'], unit='s', utc=True).dt.tz_convert(VN_TZ).dt.date)
                df.insert(0, 'symbol', symbol)
                frames.append(df[COLS])  # Giu cac trang da lay ke ca khi trang sau loi.
                rows += len(df)
        next_time = int(data.get('nextTime') or 0)
        if next_time == 0 or next_time > end:
            return rows, pages
        if next_time <= cursor or (not df.empty and next_time <= int(df['timestamp'].max())):
            raise RuntimeError('nextTime does not advance; verify pagination')
        cursor = next_time
    raise RuntimeError('Exceeded MAX_PAGES; verify pagination')


def windows():
    # Tu hien tai ve qua khu, de co du lieu gan nhat truoc neu dung som.
    end = END_DATE
    while end >= START_DATE:
        start = max(START_DATE, end - timedelta(days=WINDOW_DAYS - 1))
        yield start, end
        end = start - timedelta(days=1)


def main():
    if not API_KEY or not API_SECRET:
        raise SystemExit(f'Thieu DNSE_API_KEY / DNSE_API_SECRET trong {ROOT / ".env"}')
    if WINDOW_DAYS < 1 or END_DATE < START_DATE:
        raise SystemExit('Khoang thoi gian khong hop le.')
    ranges = list(windows())
    total = len(SYMBOLS) * len(ranges)
    frames, results = [], []
    interrupted = False
    print(f'Khao sat {SYMBOLS} | {START_DATE} -> {END_DATE} | {total} cua so', flush=True)
    try:
        # Lay du lieu gan nhat cua ca 3 ma, roi lui dan ve qua khu.
        for start, end in ranges:
            for symbol in SYMBOLS:
                item = {'symbol': symbol, 'from': str(start), 'to': str(end)}
                before = len(frames)
                prefix = f'[{len(results)+1}/{total}] {symbol} {start} -> {end}'
                try:
                    rows, pages = get_ohlcv(symbol, ts(start), ts(end + timedelta(days=1)) - 1, frames)
                    item.update(status='OK' if rows else 'NO_DATA', rows=rows, pages=pages)
                except (RuntimeError, ValueError, TypeError, KeyError, OverflowError) as exc:
                    item.update(status='ERROR', rows=sum(len(f) for f in frames[before:]), error=str(exc) if isinstance(exc, RuntimeError) else type(exc).__name__)
                results.append(item)
                print(f'{prefix}: {item["status"]} | {item["rows"]} rows' + (f' | {item["error"]}' if 'error' in item else ''), flush=True)
    except (StopCollection, KeyboardInterrupt) as exc:
        interrupted = True
        print(f'Da dung: {exc or "Ctrl+C"}', flush=True)
    finally:
        SESSION.close()
        OUT.parent.mkdir(parents=True, exist_ok=True)
        errors = sum(r['status'] == 'ERROR' for r in results)
        incomplete = interrupted or errors > 0 or len(results) < total
        combined = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame(columns=COLS)
        key = ['symbol', 'date']
        # Phan biet dong trung giong nhau va dong trung khoa nhung khac gia.
        conflicts = int(combined.drop_duplicates().duplicated(key).sum())
        if conflicts:
            incomplete = True
        duplicates = int(combined.duplicated(key).sum())
        combined = combined.drop_duplicates(key).sort_values(['symbol', 'timestamp'])
        output = OUT.with_name(OUT.stem + '_partial.csv') if incomplete else OUT
        if not combined.empty:
            combined.to_csv(output, index=False, encoding='utf-8-sig')
        summary = []
        print('\n=== DO SAU LICH SU THUC TE ===')
        for symbol in SYMBOLS:
            d = combined[combined['symbol'] == symbol]
            first = str(d['date'].min()) if not d.empty else None
            last = str(d['date'].max()) if not d.empty else None
            years = round((date.fromisoformat(last) - date.fromisoformat(first)).days / 365.2425, 2) if first else 0
            entry = {'symbol': symbol, 'first_date': first, 'last_date': last, 'rows': len(d), 'span_years': years,
                     'error_windows': sum(r['symbol'] == symbol and r['status'] == 'ERROR' for r in results),
                     'empty_windows': sum(r['symbol'] == symbol and r['status'] == 'NO_DATA' for r in results)}
            summary.append(entry)
            print(f'{symbol}: {first} -> {last} | {len(d):,} rows | {years} nam | loi: {entry["error_windows"]}')
        report = {'requested_start': str(START_DATE), 'requested_end': str(END_DATE), 'window_days': WINDOW_DAYS,
                  'planned_windows': total, 'completed_windows': len(results), 'http_requests': REQUEST_COUNT,
                  'error_windows': errors, 'interrupted': interrupted, 'partial': incomplete,
                  'duplicate_keys_removed': duplicates, 'conflicting_duplicate_keys': conflicts,
                  'csv': str(output) if not combined.empty else None, 'symbols': summary, 'windows': results}
        report_path = OUT.with_name(OUT.stem + '_report.json')
        report_path.write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding='utf-8')
        print(f'\nCSV: {output if not combined.empty else "Khong co du lieu"}')
        print(f'Report: {report_path}\nRows: {len(combined):,} | Requests: {REQUEST_COUNT} | Windows: {len(results)}/{total} | Errors: {errors} | Conflicts: {conflicts}')
        print('Trang thai:', 'PARTIAL - can kiem tra report' if incomplete else 'SCAN COMPLETE - chua xac minh day du phien giao dich')


if __name__ == '__main__':
    main()
