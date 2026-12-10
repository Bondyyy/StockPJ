import os
import time
import hmac
import hashlib
import base64
import uuid
from pathlib import Path
from datetime import datetime, timezone
from email.utils import format_datetime
from urllib.parse import quote

import requests
import pandas as pd
from dotenv import load_dotenv

# File này đặt tại StockProject/Research/1_market_data.py
ROOT = Path(__file__).resolve().parent.parent
load_dotenv(ROOT / '.env')
API_KEY = os.getenv('DNSE_API_KEY', '').strip()
API_SECRET = os.getenv('DNSE_API_SECRET', '').strip()

BASE_URL = 'https://openapi.dnse.com.vn'
DAYS = 30
MAX_SYMBOLS = None  # None: tất cả; 5: thử 5 mã trước
DELAY = 0.25       # Nghỉ giữa các request, tính bằng giây
PAGE_SIZE = 100
MARKETS = {'STO': 'HOSE', 'STX': 'HNX', 'UPX': 'UPCOM'}
OUT = ROOT / 'Data' / 'dnse_ohlcv_all.csv'
COLS = ['symbol', 'exchange', 'date', 'timestamp', 'open', 'high', 'low', 'close', 'volume']
SESSION = requests.Session()

class StopCollection(Exception):
    pass


def get_json(path, params):
    # Tạo chữ ký mới cho từng request, kể cả khi retry.
    for attempt in range(3):
        date = format_datetime(datetime.now(timezone.utc))
        nonce = uuid.uuid4().hex
        signing = f'(request-target): get {path}\nx-aux-date: {date}\nnonce: {nonce}'
        digest = hmac.new(API_SECRET.encode(), signing.encode(), hashlib.sha256).digest()
        signature = quote(base64.b64encode(digest).decode(), safe='')
        headers = {
            'X-API-Key': API_KEY,
            'X-Aux-Date': date,
            'X-Signature': f'Signature keyId="{API_KEY}",algorithm="hmac-sha256",headers="(request-target) x-aux-date",signature="{signature}",nonce="{nonce}"',
            'version': '2026-07-23',
        }
        time.sleep(DELAY)
        try:
            r = SESSION.get(BASE_URL + path, headers=headers, params=params,
                            timeout=(10, 30), allow_redirects=False)
        except requests.RequestException as exc:
            if attempt == 2:
                raise RuntimeError(type(exc).__name__) from None
            time.sleep(2 ** attempt)
            continue
        if r.status_code in (401, 403, 429):
            raise StopCollection(f'HTTP {r.status_code}: dừng để kiểm tra quyền hoặc hạn mức API.')
        if r.status_code >= 500 and attempt < 2:
            time.sleep(2 ** attempt)
            continue
        if r.status_code != 200:
            raise RuntimeError(f'HTTP {r.status_code}')
        try:
            return r.json()
        except ValueError:
            raise RuntimeError('Invalid JSON') from None


def get_symbols():
    result = {}
    for market, exchange in MARKETS.items():
        page, seen, fetched = 1, set(), 0
        while True:
            payload = get_json('/market/instruments', {
                'marketId': market, 'securityGroupId': 'ST',
                'limit': PAGE_SIZE, 'page': page,
            })
            if not isinstance(payload, dict) or not isinstance(payload.get('data'), list):
                raise RuntimeError(f'{exchange}: unexpected instruments schema')
            rows = payload['data']
            total = int(payload['total'])
            if not rows:
                if fetched < total:
                    raise RuntimeError(f'{exchange}: pagination ended early')
                break
            if int(payload['page']) != page:
                raise RuntimeError(f'{exchange}: unexpected page number')
            keys = tuple(str(row.get('symbol', '')) for row in rows)
            if keys in seen:
                raise RuntimeError(f'{exchange}: repeated page')
            seen.add(keys)
            for row in rows:
                if row.get('marketId') != market or row.get('securityGroupId') != 'ST':
                    raise RuntimeError(f'{exchange}: unexpected market/security group')
                symbol = str(row.get('symbol', '')).strip().upper()
                if not symbol:
                    raise RuntimeError(f'{exchange}: missing symbol')
                result[(exchange, symbol)] = None
            fetched += len(rows)
            if fetched >= total:
                break
            page += 1
        print(f'{exchange}: {sum(ex == exchange for ex, _ in result)} mã', flush=True)
    return sorted(result)


def get_ohlcv(exchange, symbol, start, end):
    data = get_json('/price/ohlc', {
        'symbol': symbol, 'type': 'STOCK', 'resolution': '1D',
        'from': start, 'to': end,
    })
    if not isinstance(data, dict):
        raise RuntimeError('Unexpected OHLC schema')
    if str(data.get('s', '')).lower() == 'no_data':
        return pd.DataFrame(columns=COLS)
    fields = dict(zip(['timestamp', 'open', 'high', 'low', 'close', 'volume'], ['t', 'o', 'h', 'l', 'c', 'v']))
    if not all(isinstance(data.get(key), list) for key in fields.values()):
        raise RuntimeError('Missing OHLC arrays')
    df = pd.DataFrame({col: data[key] for col, key in fields.items()})
    if df.empty:
        return pd.DataFrame(columns=COLS)
    df.insert(0, 'date', pd.to_datetime(df['timestamp'], unit='s', utc=True).dt.tz_convert('Asia/Ho_Chi_Minh').dt.date)
    df.insert(0, 'exchange', exchange)
    df.insert(0, 'symbol', symbol)
    return df[COLS]


def main():
    if not API_KEY or not API_SECRET:
        raise SystemExit(f'Thiếu DNSE_API_KEY hoặc DNSE_API_SECRET trong {ROOT / ".env"}')
    end = int(time.time())
    start = end - DAYS * 86400
    print('Lấy danh sách cổ phiếu...')
    try:
        symbols = get_symbols()
    except (RuntimeError, StopCollection, KeyError, ValueError, TypeError) as exc:
        raise SystemExit(f'Không lấy được danh sách: {exc}') from None
    if not symbols:
        raise SystemExit('Danh sách cổ phiếu rỗng.')
    print(f'Tổng danh sách: {len(symbols)} mã')
    if MAX_SYMBOLS is not None:
        symbols = symbols[:MAX_SYMBOLS]
    frames, failures, empty = [], [], []
    completed = 0
    try:
        for i, (exchange, symbol) in enumerate(symbols, 1):
            prefix = f'[{i}/{len(symbols)}] {exchange} {symbol}'
            try:
                df = get_ohlcv(exchange, symbol, start, end)
                if df.empty:
                    empty.append((exchange, symbol))
                    print(f'{prefix}: NO DATA', flush=True)
                else:
                    frames.append(df)
                    print(f'{prefix}: {len(df)} rows', flush=True)
            except (RuntimeError, ValueError, TypeError, KeyError) as exc:
                failures.append((exchange, symbol, type(exc).__name__ if not isinstance(exc, RuntimeError) else str(exc)))
                print(f'{prefix}: FAILED ({failures[-1][2]})', flush=True)
            completed = i
    except (StopCollection, KeyboardInterrupt) as exc:
        print(f'Đã dừng: {exc or "Ctrl+C"}')
    finally:
        SESSION.close()
    if frames:
        combined = pd.concat(frames, ignore_index=True)
        duplicates = combined.duplicated(['exchange', 'symbol', 'timestamp']).sum()
        combined = combined.drop_duplicates(['exchange', 'symbol', 'timestamp']).sort_values(['exchange', 'symbol', 'timestamp'])
        incomplete = bool(failures or empty or completed < len(symbols) or MAX_SYMBOLS is not None)
        output = OUT.with_name('dnse_ohlcv_partial.csv') if incomplete else OUT
        output.parent.mkdir(parents=True, exist_ok=True)
        combined.to_csv(output, index=False, encoding='utf-8-sig')
        print(f'\nCSV: {output}\nRows: {len(combined):,}\nMã có dữ liệu: {combined[["exchange", "symbol"]].drop_duplicates().shape[0]}\nDòng trùng đã bỏ: {duplicates}')
    else:
        print('Không có dữ liệu để xuất CSV.')
    print(f'Đã xử lý: {completed}/{len(symbols)} | Có dữ liệu: {len(frames)} | Không có dữ liệu: {len(empty)} | Lỗi: {len(failures)}')
    if failures:
        print('Mã lỗi:', failures)
    if empty:
        print('Mã không có dữ liệu:', empty)


if __name__ == '__main__':
    main()
