"""
fetch_kline.py
抓取币安市值前100（剔除稳定币）近一年的1分钟K线，写入 crypto_1m.kline_1m
支持断点续传：程序中断后重跑会从上次进度继续
"""

import time
import ccxt
import pymysql
from datetime import datetime, timedelta, timezone

CST = timezone(timedelta(hours=8))  # UTC+8

def ts_to_cst(ms: int) -> str:
    """毫秒时间戳 → UTC+8 DATETIME 字符串"""
    return datetime.fromtimestamp(ms / 1000, tz=CST).strftime("%Y-%m-%d %H:%M:%S")

def cst_str_to_ms(dt_val) -> int:
    """UTC+8 DATETIME (str 或 datetime 对象) → 毫秒时间戳"""
    if isinstance(dt_val, str):
        dt_val = datetime.strptime(dt_val[:19], "%Y-%m-%d %H:%M:%S")
    return int(dt_val.replace(tzinfo=CST).timestamp() * 1000)

# ── 配置 ────────────────────────────────────────────────
DB_CONFIG = dict(
    host="rm-uf641rt1f700wcl280o.mysql.rds.aliyuncs.com",
    port=3306,
    user="db2026",
    password="lVTKFqCbRXow5Cf",
    database="crypto_1m",
    charset="utf8mb4",
)

STABLECOINS = {
    "USDT", "USDC", "BUSD", "DAI", "TUSD", "USDP", "USDD",
    "FDUSD", "PYUSD", "GUSD", "FRAX", "LUSD", "SUSD", "CUSD",
    "EURS", "EURT", "XAUT", "PAXG",
    # 补充漏掉的
    "USD1", "RLUSD", "BFUSD", "XUSD", "EUR",
}

LIMIT = 1000  # 每次拉取根数（币安最大1000）
HISTORY_DAYS = 365  # 抓取天数


# ── 工具函数 ──────────────────────────────────────────────
def get_db():
    return pymysql.connect(**DB_CONFIG, autocommit=False)


def now_ms() -> int:
    return int(datetime.now(timezone.utc).timestamp() * 1000)


def ms_to_str(ms: int) -> str:
    return datetime.fromtimestamp(ms / 1000, tz=CST).strftime("%Y-%m-%d %H:%M")


def get_top100_symbols(exchange: ccxt.binance) -> list[dict]:
    print("📡 拉取币安所有 ticker...")
    tickers = exchange.fetch_tickers()
    usdt_pairs = [
        t for t in tickers.values()
        if t["symbol"].endswith("/USDT")
        and t.get("quoteVolume") is not None
    ]
    filtered = [
        t for t in usdt_pairs
        if t["symbol"].split("/")[0] not in STABLECOINS
    ]
    top100 = sorted(filtered, key=lambda x: x["quoteVolume"] or 0, reverse=True)[:100]
    return [{"symbol": t["symbol"], "base": t["symbol"].split("/")[0]} for t in top100]


def upsert_symbols(conn, symbols: list[dict]):
    cur = conn.cursor()
    for rank, s in enumerate(symbols, start=1):
        cur.execute("""
            INSERT INTO tracked_symbols (symbol, base, market_cap_rank)
            VALUES (%s, %s, %s)
            ON DUPLICATE KEY UPDATE market_cap_rank=%s, updated_at=CURRENT_TIMESTAMP
        """, (s["symbol"], s["base"], rank, rank))
    conn.commit()
    cur.close()


def get_oldest_open_time(conn, symbol: str) -> int | None:
    """返回该币种在DB中最早的 open_time，转回毫秒时间戳"""
    cur = conn.cursor()
    cur.execute("SELECT MIN(open_time) FROM kline_1m WHERE symbol=%s", (symbol,))
    row = cur.fetchone()
    cur.close()
    if row and row[0]:
        return cst_str_to_ms(str(row[0]))
    return None


def get_latest_open_time(conn, symbol: str) -> int | None:
    """返回该币种在DB中最新的 open_time，转回毫秒时间戳"""
    cur = conn.cursor()
    cur.execute("SELECT MAX(open_time) FROM kline_1m WHERE symbol=%s", (symbol,))
    row = cur.fetchone()
    cur.close()
    if row and row[0]:
        return cst_str_to_ms(str(row[0]))
    return None


def save_ohlcv(conn, symbol: str, ohlcvs: list) -> int:
    if not ohlcvs:
        return 0
    rows = [
        (
            symbol,
            ts_to_cst(o[0]),        # open_time  → UTC+8 DATETIME
            o[1],                   # open
            o[2],                   # high
            o[3],                   # low
            o[4],                   # close
            o[5],                   # volume
            o[4] * o[5],            # quote_vol
            0,
            ts_to_cst(o[0] + 59999),# close_time → UTC+8 DATETIME
        )
        for o in ohlcvs
    ]
    cur = conn.cursor()
    cur.executemany("""
        INSERT INTO kline_1m
            (symbol, open_time, open, high, low, close, volume, quote_vol, trades, close_time)
        VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
        ON DUPLICATE KEY UPDATE
            open=VALUES(open), high=VALUES(high), low=VALUES(low),
            close=VALUES(close), volume=VALUES(volume), quote_vol=VALUES(quote_vol)
    """, rows)
    conn.commit()
    cur.close()
    return len(rows)


def fetch_history(exchange: ccxt.binance, conn, symbol: str, start_ms: int):
    """
    从 start_ms 拉到现在，支持断点续传。
    断点逻辑：
      - 若 DB 无数据：从 start_ms 开始抓到 now
      - 若 DB 最早时间 > start_ms：先从 start_ms 补到 oldest，再从 latest 追到 now
      - 若 DB 最早时间 <= start_ms：直接从 latest 追到 now
    """
    total = 0
    current_now = now_ms()

    oldest = get_oldest_open_time(conn, symbol)
    latest = get_latest_open_time(conn, symbol)

    # ── 需要往前补历史 ──────────────────────────────────
    if oldest is None or oldest > start_ms:
        since = start_ms
        end_ts = oldest if oldest else current_now
        while since < end_ts:
            ohlcvs = exchange.fetch_ohlcv(symbol, timeframe="1m", since=since, limit=LIMIT)
            if not ohlcvs:
                break
            n = save_ohlcv(conn, symbol, ohlcvs)
            total += n
            last_ts = ohlcvs[-1][0]
            # 无论返回多少条，只要 last_ts 没变就退出防死循环
            if last_ts <= since:
                break
            since = last_ts + 60_000

    # ── 向后追最新数据 ──────────────────────────────────
    latest = get_latest_open_time(conn, symbol)  # 重新读，阶段1可能写入了数据
    if latest:
        since = latest + 60_000
        while since < current_now:
            ohlcvs = exchange.fetch_ohlcv(symbol, timeframe="1m", since=since, limit=LIMIT)
            if not ohlcvs:
                break
            n = save_ohlcv(conn, symbol, ohlcvs)
            total += n
            last_ts = ohlcvs[-1][0]
            if last_ts <= since:
                break
            since = last_ts + 60_000

    return total


# ── 主流程 ────────────────────────────────────────────────
def main():
    exchange = ccxt.binance({"enableRateLimit": True})

    symbols = get_top100_symbols(exchange)
    print(f"   共 {len(symbols)} 个交易对（已剔除稳定币）\n")

    conn = get_db()
    upsert_symbols(conn, symbols)

    # 一年前的时间戳
    start_ms = int((datetime.now(timezone.utc) - timedelta(days=HISTORY_DAYS)).timestamp() * 1000)
    print(f"📅 抓取范围: {ms_to_str(start_ms)} → 现在（{HISTORY_DAYS}天）")
    print(f"   预计每币 ~{HISTORY_DAYS*24*60} 根，共 ~{len(symbols)*HISTORY_DAYS*24*60//10000}万条\n")
    print("─" * 60)

    grand_total = 0
    t0 = time.time()

    for i, s in enumerate(symbols, 1):
        sym = s["symbol"]
        sym_start = time.time()
        try:
            n = fetch_history(exchange, conn, sym, start_ms)
            grand_total += n
            elapsed = time.time() - sym_start
            speed = n / elapsed if elapsed > 0 else 0
            eta_s = (len(symbols) - i) * elapsed
            eta_str = str(timedelta(seconds=int(eta_s)))
            print(f"[{i:3d}/{len(symbols)}] {sym:<15} +{n:>7,} 条  {elapsed:5.1f}s  剩余≈{eta_str}", flush=True)
        except Exception as e:
            print(f"[{i:3d}/{len(symbols)}] {sym:<15} ❌ {e}", flush=True)
        time.sleep(0.05)

    conn.close()
    total_elapsed = timedelta(seconds=int(time.time() - t0))
    print("─" * 60)
    print(f"🎉 完成！总计写入 {grand_total:,} 条  耗时 {total_elapsed}")


if __name__ == "__main__":
    main()
