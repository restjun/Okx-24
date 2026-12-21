from fastapi import FastAPI, HTTPException, Depends, Header
from fastapi.responses import HTMLResponse
from fastapi.security import HTTPBasic, HTTPBasicCredentials
from pydantic import BaseModel, StrictInt
from websockets.sync.client import connect

import requests
import threading
import time
import logging
import schedule
import uvicorn
import pandas as pd
import warnings
import html
import sqlite3
import os
import secrets
import math
import json

from contextlib import contextmanager
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo
from typing import Optional


# =========================================================
# 기본 설정
# =========================================================

warnings.filterwarnings("ignore", category=FutureWarning)

app = FastAPI()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s:%(name)s:%(message)s"
)

log = logging.getLogger("trading")

KST = ZoneInfo("Asia/Seoul")
UTC = ZoneInfo("UTC")


# =========================================================
# 사용자 설정
# =========================================================

TOP_N = 30

SHOW_TOP_LIST = "N"

UPDATE_MINUTES = 1

DAILY_CHANGE_MIN = 0.0

USE_BTC_VOLUME_FILTER = "N"

USE_UPBIT = "Y"
USE_OKX = "Y"

REQUEST_INTERVAL = 0.08
RATE_LIMIT_WAIT = 3
MAX_RETRIES = 20


# =========================================================
# 자동 시장가 매수 설정
# =========================================================

AUTO_BUY_DEFAULT = 0

AUTO_BUY_STOP_LOSS = 5

# 실시간 체결 데이터 최대 허용 지연시간
MAX_DELAY = 5.0

# 동시 발생 신호 정렬 대기시간
AUTO_BUY_BATCH_SECONDS = 0.02

# WebSocket 재연결 대기시간
WS_RECONNECT_SECONDS = 1

# WebSocket 체결 수신 중단 판단시간
WS_TIMEOUT_SECONDS = 30

UPBIT_WS_URL = "wss://api.upbit.com/websocket/v1"

# 자동매수 조건
#
# 1. 거래대금 TOP_N 종목 실시간 감시
# 2. 직전 확정봉 EMA 미정배열 필수
# 3. 현재 진행봉 실시간 신규 골든크로스
# 4. 기존 SIGNAL 조건 동시 충족
# 5. 최초 감시 시 기존 정배열 매수 금지
# 6. 재연결 시 기존 정배열 매수 금지
# 7. 직전 확정봉 정배열이면 재돌파 차단
# 8. 동일 종목 기존 시장가 매수 기록 차단
# 9. 동일 캔들 중복 자동매수 차단
# 10. 유의종목 자동매수 차단
# 11. 시장경보 종목 허용
# 12. 주문 직전 가격 재확인
# 13. 주문 직전 유의종목 재확인
# 14. 종가 마감 대기 없음
# 15. 대시보드 업데이트와 독립 실행


# =========================================================
# 매수 웹훅 설정
# =========================================================

USE_BUY_WEBHOOK = "Y"

BUY_WEBHOOK_URL = (
    "https://port-0-buy-sell-3szcb0g2blpc5ykye.sel5.cloudtype.app"
    "/tradingview_webhook"
)

BUY_VOLUME = 0

BUY_WEBHOOK_TIMEOUT = 15

STOP_LOSS_OPTIONS = tuple(range(1, 11))

RESERVATION_CHECK_SECONDS = 2
RESERVATION_CLOSE_DELAY = 2

ORDER_DB_FILE = os.getenv(
    "ORDER_DB_FILE",
    "reservations.db"
)

ORDER_DASHBOARD_USERNAME = os.getenv(
    "ORDER_DASHBOARD_USERNAME",
    "pjj2093"
)

ORDER_DASHBOARD_PASSWORD = os.getenv(
    "ORDER_DASHBOARD_PASSWORD",
    ""
)

security = HTTPBasic(auto_error=False)


# =========================================================
# 시간봉별 사용 설정
# =========================================================

USE_TIMEFRAME_15M = "N"
USE_TIMEFRAME_1H = "N"
USE_TIMEFRAME_4H = "Y"
USE_TIMEFRAME_1D = "N"

TIMEFRAME_LABEL = {
    "15m": "15분",
    "1h": "1시간",
    "4h": "4시간",
    "1d": "일봉"
}

TIMEFRAME_MINUTES = {
    "15m": 15,
    "1h": 60,
    "4h": 240,
    "1d": 1440
}


# =========================================================
# RSI 설정
# =========================================================

RSI_PERIOD = 14

RSI_RANGE_MIN = 30
RSI_RANGE_MAX = 70

RSI_CHECK_CANDLES = 14


# =========================================================
# EMA 설정
# =========================================================

EMA_FAST_PERIOD = 1
EMA_MIDDLE_PERIOD = 10
EMA_SLOW_PERIOD = 20
EMA_LONG_PERIOD = 50

USE_EMA_5 = "Y"
USE_EMA_10 = "N"
USE_EMA_20 = "N"
USE_EMA_50 = "Y"

USE_EMA_BULLISH_ALIGNMENT = "Y"
USE_EMA_BEARISH_ALIGNMENT = "Y"


# =========================================================
# EMA 정배열 / 역배열 카운팅
# =========================================================

ALIGNMENT_SIGNAL_MIN_CANDLES = 1
ALIGNMENT_SIGNAL_MAX_CANDLES = 50


# =========================================================
# EMA 크로스 설정
# SIGNAL / 실시간 자동매수 공통
# =========================================================

EMA_CROSS_FAST_PERIODS = [1]
EMA_CROSS_SLOW_PERIODS = [50]

DISPLAY_CANDLE_COUNT = 6

CONSECUTIVE_CANDLE_MIN = 3
CONSECUTIVE_BULLISH_MIN = 2


# =========================================================
# 캔들 조회 개수
# =========================================================

CANDLE_HISTORY_COUNT = 400
VOLUME_CANDLE_COUNT = 73


# =========================================================
# SIGNAL 조건 설정
# =========================================================

USE_SIGNAL_DAILY_CHANGE = "Y"
USE_SIGNAL_RSI_RANGE = "N"
USE_SIGNAL_EMA_ALIGNMENT = "Y"
USE_SIGNAL_EMA_BEARISH_BULLISH = "Y"
USE_SIGNAL_VOLUME_COMPARE = "N"

USE_SIGNAL_EMA_ALIGNMENT_COUNT_CHECKLIST = "Y"

SHOW_SIGNAL_CHECKLIST = "N"


# =========================================================
# 대시보드 전역 데이터
# =========================================================

latest_upbit_data = []
latest_upbit_daily_data = []
latest_signal_data = []
latest_upbit_markets = []

latest_upbit_update_time = "-"
latest_upbit_daily_update_time = "-"

latest_upbit_btc_volume_24h = None

latest_btc_okx_price = None
latest_btc_daily_change = None
latest_btc_timeframe_data = {}

latest_btc_volume_data = {
    "volume_today": None,
    "volume_prev_day": None,
    "volume_24h": None
}


# =========================================================
# 실시간 자동매수 전역 데이터
# =========================================================

live_lock = threading.RLock()

rank_ready = threading.Event()
wake_order = threading.Event()

rank_rows = []
rank_time = 0.0

# 실시간 감시 종목
watch = {}

# 종목별 직전 확정봉 및 EMA 돌파 기준값
bases = {}

# 종목별 실시간 체결 데이터
ticks = {}

# 신규 돌파 신호 대기열
pending_crosses = {}

enabled = False
connected = False

epoch = 0

last_rx = 0.0


# =========================================================
# Lock 및 캐시
# =========================================================

request_lock = threading.Lock()
update_lock = threading.Lock()
candle_cache_lock = threading.Lock()

last_request_time = 0.0

candle_cache = {}


def clear_candle_cache():
    with candle_cache_lock:
        candle_cache.clear()


def get_cached_dataframe(market, timeframe, loader):

    key = (market, timeframe)

    with candle_cache_lock:
        cached = candle_cache.get(key)

    if cached is not None:
        return cached.copy(deep=True)

    df = loader()

    if df is None:
        df = pd.DataFrame()

    if not df.empty:

        with candle_cache_lock:
            candle_cache[key] = df.copy(deep=True)

    return df.copy(deep=True)


# =========================================================
# 공통 함수
# =========================================================

def kst():
    return datetime.now(KST).strftime(
        "%Y-%m-%d %H:%M:%S"
    )


def number(value):

    try:

        if pd.isna(value):
            return None

        value = float(value)

        return value if math.isfinite(value) else None

    except (TypeError, ValueError):
        return None


def empty_volume():

    return {
        "volume_today": None,
        "volume_prev_day": None,
        "volume_24h": None
    }


def get_active_timeframes():

    settings = [
        ("1d", USE_TIMEFRAME_1D),
        ("4h", USE_TIMEFRAME_4H),
        ("1h", USE_TIMEFRAME_1H),
        ("15m", USE_TIMEFRAME_15M)
    ]

    return [
        tf for tf, use in settings
        if use == "Y"
    ]


def get_timeframe_label(timeframe):

    return TIMEFRAME_LABEL.get(
        timeframe,
        timeframe
    )


def get_ema_settings():

    return [
        ("ema5", EMA_FAST_PERIOD, USE_EMA_5),
        ("ema10", EMA_MIDDLE_PERIOD, USE_EMA_10),
        ("ema20", EMA_SLOW_PERIOD, USE_EMA_20),
        ("ema50", EMA_LONG_PERIOD, USE_EMA_50)
    ]


def get_ema_pairs():

    return [
        (fast, slow)
        for fast in EMA_CROSS_FAST_PERIODS
        for slow in EMA_CROSS_SLOW_PERIODS
    ]


def get_auto_buy_ema_text():

    return " 또는 ".join(
        f"EMA{fast}/{slow}"
        for fast, slow in get_ema_pairs()
    ) or "EMA 미설정"


def get_ema_condition_text():

    periods = [
        f"EMA{period}"
        for _, period, use in get_ema_settings()
        if use == "Y"
    ]

    conditions = []

    if USE_EMA_BULLISH_ALIGNMENT == "Y":
        conditions.append(
            " > ".join(periods) + " 정배열"
        )

    if USE_EMA_BEARISH_ALIGNMENT == "Y":
        conditions.append(
            " < ".join(periods) + " 역배열"
        )

    return " 또는 ".join(conditions)


# =========================================================
# 캔들 시작 시간
# =========================================================

def get_candle_start(now, timeframe):

    now = now.astimezone(KST)

    minutes = TIMEFRAME_MINUTES.get(timeframe)

    if minutes is None:
        raise ValueError("지원하지 않는 시간봉")

    hour = 9 if timeframe in ("4h", "1d") else 0

    anchor = now.replace(
        hour=hour,
        minute=0,
        second=0,
        microsecond=0
    )

    if now < anchor:
        anchor -= timedelta(days=1)

    count = int(
        (now - anchor).total_seconds()
        // (minutes * 60)
    )

    return anchor + timedelta(
        minutes=count * minutes
    )


def candle_time_key(value):

    if isinstance(value, str):
        value = datetime.fromisoformat(value)

    if value.tzinfo is None:
        raise ValueError("시간대 정보 오류")

    return value.astimezone(KST).isoformat(
        timespec="seconds"
    )


def validate_candle_time(timeframe, candle_start):

    if timeframe not in TIMEFRAME_MINUTES:
        raise HTTPException(
            400,
            "지원하지 않는 시간봉입니다."
        )

    try:

        start = datetime.fromisoformat(candle_start)

        if start.tzinfo is None:
            raise ValueError

        start = start.astimezone(KST)

    except Exception:

        raise HTTPException(
            400,
            "잘못된 캔들 시간입니다."
        )

    if get_candle_start(start, timeframe) != start:

        raise HTTPException(
            400,
            "캔들 시작시간 오류"
        )

    if start > datetime.now(KST):

        raise HTTPException(
            400,
            "미래 캔들은 선택할 수 없습니다."
        )

    return start


def validate_stop_loss(stop_loss):

    if (
        type(stop_loss) is not int
        or stop_loss not in STOP_LOSS_OPTIONS
    ):

        raise HTTPException(
            400,
            "손절률 1~10%를 선택하세요."
        )

    return stop_loss


# =========================================================
# API 요청
# =========================================================

def wait_request():

    global last_request_time

    with request_lock:

        gap = time.monotonic() - last_request_time

        if gap < REQUEST_INTERVAL:
            time.sleep(
                REQUEST_INTERVAL - gap
            )

        last_request_time = time.monotonic()


def retry(func, *args, **kwargs):

    for n in range(MAX_RETRIES):

        try:

            wait_request()

            response = func(*args, **kwargs)

            if response.status_code == 200:
                return response

            if response.status_code == 429:

                time.sleep(
                    min(
                        RATE_LIMIT_WAIT * (n + 1),
                        60
                    )
                )

            elif response.status_code >= 500:

                time.sleep(
                    min(2 * (n + 1), 30)
                )

            else:

                log.warning(
                    "API HTTP 오류 %s",
                    response.status_code
                )

                return None

        except Exception as e:

            log.warning(
                "API 오류 %s/%s | %s",
                n + 1,
                MAX_RETRIES,
                e
            )

            if n < MAX_RETRIES - 1:

                time.sleep(
                    min(2 * (n + 1), 20)
                )

    return None


def api_json(url, params=None):

    response = retry(
        requests.get,
        url,
        params=params,
        timeout=15
    )

    if response is None:
        return None

    try:
        return response.json()

    except Exception:
        return None


def sort_dataframe(df, count=None):

    if df is None or df.empty:
        return pd.DataFrame()

    df = (
        df.sort_values("datetime")
        .drop_duplicates("datetime")
    )

    if count is not None:
        df = df.tail(count)

    return df.reset_index(drop=True)


# =========================================================
# 대시보드 인증
# =========================================================

def check_order_auth(credentials):

    if not ORDER_DASHBOARD_PASSWORD:

        raise HTTPException(
            503,
            "ORDER_DASHBOARD_PASSWORD 환경변수를 설정하세요."
        )

    if credentials is None:

        raise HTTPException(
            status_code=401,
            detail="로그인이 필요합니다.",
            headers={
                "WWW-Authenticate": "Basic"
            }
        )

    username_ok = secrets.compare_digest(
        credentials.username.encode("utf-8"),
        ORDER_DASHBOARD_USERNAME.encode("utf-8")
    )

    password_ok = secrets.compare_digest(
        credentials.password.encode("utf-8"),
        ORDER_DASHBOARD_PASSWORD.encode("utf-8")
    )

    if not username_ok or not password_ok:

        raise HTTPException(
            status_code=401,
            detail="로그인 정보가 올바르지 않습니다.",
            headers={
                "WWW-Authenticate": "Basic"
            }
        )


def require_order_auth(
    credentials: HTTPBasicCredentials = Depends(security)
):

    check_order_auth(credentials)

    return True


# =========================================================
# SQLite DB
# =========================================================

@contextmanager
def order_db():

    conn = sqlite3.connect(
        ORDER_DB_FILE,
        timeout=10
    )

    conn.row_factory = sqlite3.Row

    try:

        with conn:
            yield conn

    finally:
        conn.close()


def init_order_db():

    global enabled

    directory = os.path.dirname(
        os.path.abspath(ORDER_DB_FILE)
    )

    os.makedirs(directory, exist_ok=True)

    with order_db() as conn:

        conn.execute("PRAGMA journal_mode=WAL")

        conn.execute("""
            CREATE TABLE IF NOT EXISTS buy_reservations (
                market TEXT NOT NULL,
                timeframe TEXT NOT NULL,
                candle_start TEXT NOT NULL,
                candle_end TEXT NOT NULL,
                open_price REAL NOT NULL,
                registered_at TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                status TEXT NOT NULL,
                final_change REAL,
                error_message TEXT,
                hidden INTEGER NOT NULL DEFAULT 0,
                hidden_at TEXT,
                stop_loss REAL,
                source TEXT NOT NULL DEFAULT 'manual',
                PRIMARY KEY (
                    market,
                    timeframe,
                    candle_start
                )
            )
        """)

        conn.execute("""
            CREATE TABLE IF NOT EXISTS market_buy_requests (
                request_id TEXT PRIMARY KEY,
                market TEXT NOT NULL,
                timeframe TEXT NOT NULL,
                candle_start TEXT NOT NULL,
                stop_loss REAL NOT NULL,
                status TEXT NOT NULL,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                error_message TEXT,
                hidden INTEGER NOT NULL DEFAULT 0,
                hidden_at TEXT,
                stop_loss_ready INTEGER NOT NULL DEFAULT 1,
                stop_loss_mode TEXT NOT NULL DEFAULT 'candle'
            )
        """)

        conn.execute("""
            CREATE TABLE IF NOT EXISTS auto_buy_settings (
                id INTEGER PRIMARY KEY CHECK(id = 1),
                enabled INTEGER NOT NULL
                CHECK(enabled IN (0, 1))
            )
        """)

        conn.execute("""
            INSERT OR IGNORE INTO auto_buy_settings (
                id,
                enabled
            )
            VALUES (1, ?)
        """, (AUTO_BUY_DEFAULT,))

        conn.execute("""
            CREATE TABLE IF NOT EXISTS auto_buy_signals (
                market TEXT NOT NULL,
                timeframe TEXT NOT NULL,
                signal_start TEXT NOT NULL,
                PRIMARY KEY (
                    market,
                    timeframe,
                    signal_start
                )
            )
        """)

        migrations = {

            "buy_reservations": {

                "hidden":
                    "INTEGER NOT NULL DEFAULT 0",

                "hidden_at":
                    "TEXT",

                "stop_loss":
                    "REAL",

                "source":
                    "TEXT NOT NULL DEFAULT 'manual'"
            },

            "market_buy_requests": {

                "hidden":
                    "INTEGER NOT NULL DEFAULT 0",

                "hidden_at":
                    "TEXT",

                "stop_loss_ready":
                    "INTEGER NOT NULL DEFAULT 1",

                "stop_loss_mode":
                    "TEXT NOT NULL DEFAULT 'candle'"
            }
        }

        for table, columns in migrations.items():

            existing = {

                row["name"]

                for row in conn.execute(
                    f"PRAGMA table_info({table})"
                )
            }

            for name, definition in columns.items():

                if name not in existing:

                    conn.execute(
                        f"ALTER TABLE {table} "
                        f"ADD COLUMN {name} {definition}"
                    )

        conn.execute("""
            CREATE INDEX IF NOT EXISTS
            idx_buy_reservation_status
            ON buy_reservations (
                status,
                candle_end
            )
        """)

        conn.execute("""
            CREATE INDEX IF NOT EXISTS
            idx_market_buy_duplicate
            ON market_buy_requests (
                market,
                hidden,
                status
            )
        """)

        conn.execute("""
            CREATE INDEX IF NOT EXISTS
            idx_auto_market_buy
            ON market_buy_requests (
                market,
                timeframe,
                candle_start,
                stop_loss_mode
            )
        """)

        conn.execute("""
            CREATE INDEX IF NOT EXISTS
            idx_auto_reservation_source
            ON buy_reservations (
                source,
                status
            )
        """)

        conn.execute("""
            UPDATE market_buy_requests

            SET status = 'sent',
                error_message = NULL

            WHERE status IN ('unknown', 'failed')
              AND stop_loss_ready = 1
              AND (
                  error_message LIKE '웹훅 HTTP 오류:%'
                  OR error_message = '웹훅 전송 결과 확인 필요'
              )
        """)

        conn.execute("""
            UPDATE buy_reservations

            SET status = 'sent',
                error_message = NULL

            WHERE status IN ('unknown', 'failed')
              AND (
                  final_change IS NOT NULL
                  OR stop_loss IS NOT NULL
              )
              AND (
                  error_message LIKE '웹훅 HTTP 오류:%'
                  OR error_message = '웹훅 전송 결과 확인 필요'
              )
        """)

        conn.execute("""
            UPDATE market_buy_requests

            SET status = 'failed',
                updated_at = ?,
                error_message = ?

            WHERE status = 'preparing'
        """, (
            kst(),
            "서버 재시작: 매수 준비 중 종료"
        ))

        for table in (
            "buy_reservations",
            "market_buy_requests"
        ):

            conn.execute(f"""
                UPDATE {table}

                SET status = 'interrupted',
                    updated_at = ?,
                    error_message = NULL

                WHERE status = 'sending'
                   OR (
                        status = 'unknown'
                        AND error_message LIKE '서버 재시작:%'
                   )
            """, (kst(),))

        conn.execute("""
            UPDATE buy_reservations

            SET status = 'cancelled',
                updated_at = ?,
                error_message = NULL

            WHERE source = 'auto'
              AND status = 'pending'
        """, (kst(),))

        setting = conn.execute("""
            SELECT enabled
            FROM auto_buy_settings
            WHERE id = 1
        """).fetchone()

        enabled = bool(
            setting and setting["enabled"]
        )

    log.info(
        "DB 초기화 완료 | 자동매수=%s",
        "ON" if enabled else "OFF"
    )


# =========================================================
# 기존 매수 기록 확인
# =========================================================

def has_existing_market_buy(conn, market):

    record = conn.execute("""
        SELECT 1

        FROM market_buy_requests

        WHERE market = ?
          AND hidden = 0
          AND status IN (
              'preparing',
              'sending',
              'sent',
              'unknown',
              'interrupted'
          )

        LIMIT 1
    """, (market,)).fetchone()

    return record is not None


def duplicate(conn, market, timeframe, start_key):

    if has_existing_market_buy(conn, market):
        return True

    params = (
        market,
        timeframe,
        start_key
    )

    record = conn.execute("""
        SELECT 1

        FROM auto_buy_signals

        WHERE market = ?
          AND timeframe = ?
          AND signal_start = ?

        LIMIT 1
    """, params).fetchone()

    if record:
        return True

    record = conn.execute("""
        SELECT 1

        FROM market_buy_requests

        WHERE market = ?
          AND timeframe = ?
          AND candle_start = ?
          AND stop_loss_mode = 'auto'

        LIMIT 1
    """, params).fetchone()

    if record:
        return True

    record = conn.execute("""
        SELECT 1

        FROM buy_reservations

        WHERE market = ?
          AND timeframe = ?
          AND candle_start = ?
          AND source = 'auto'
          AND status IN (
              'sending',
              'sent',
              'unknown',
              'interrupted'
          )

        LIMIT 1
    """, params).fetchone()

    return record is not None


# =========================================================
# 업비트 시장 상태
# =========================================================

def get_upbit_market_status(market_info):

    event = market_info.get(
        "market_event"
    ) or {}

    if not isinstance(event, dict):
        return []

    statuses = []

    if event.get("warning") is True:
        statuses.append("유의")

    caution = event.get("caution")

    if isinstance(caution, dict):

        active = any(
            value is True
            for value in caution.values()
        )

    else:
        active = caution is True

    if active:
        statuses.append("시장경보")

    return statuses


# =========================================================
# 업비트 마켓 및 거래대금 조회
# =========================================================

def get_upbit_markets():

    global latest_upbit_markets

    data = api_json(
        "https://api.upbit.com/v1/market/all",
        {"isDetails": "true"}
    )

    if not isinstance(data, list):
        return []

    market_map = {

        item["market"]: item

        for item in data

        if item.get(
            "market",
            ""
        ).startswith("KRW-")
    }

    markets = list(market_map)

    result = []

    for i in range(0, len(markets), 100):

        data = api_json(
            "https://api.upbit.com/v1/ticker",
            {
                "markets": ",".join(
                    markets[i:i + 100]
                )
            }
        )

        if not isinstance(data, list):
            return []

        for item in data:

            try:

                market = item["market"]

                timestamp = (
                    item.get("trade_timestamp")
                    or item.get("timestamp")
                )

                if not timestamp:
                    continue

                trade_time = datetime.fromtimestamp(
                    timestamp / 1000,
                    KST
                )

                result.append({

                    "market": market,

                    "current_price": float(
                        item["trade_price"]
                    ),

                    "day_open": float(
                        item["opening_price"]
                    ),

                    "day": get_candle_start(
                        trade_time,
                        "1d"
                    ),

                    "volume_24h": float(
                        item["acc_trade_price_24h"]
                    ),

                    "market_status":
                        get_upbit_market_status(
                            market_map.get(market, {})
                        )
                })

            except Exception as e:

                log.warning(
                    "마켓 처리 오류 | %s",
                    e
                )

    if len(result) != len(markets):
        return []

    latest_upbit_markets = [
        row["market"] for row in result
    ]

    return result


# =========================================================
# 거래대금 순위 독립 갱신
# =========================================================

def ranks_ok():

    return (
        bool(watch)

        and time.monotonic() - rank_time
        < UPDATE_MINUTES * 60 + 30
    )


def refresh_rank():

    global rank_rows
    global rank_time
    global watch

    while True:

        begin = time.monotonic()

        try:

            rows = sorted(

                get_upbit_markets(),

                key=lambda row: row["volume_24h"],

                reverse=True
            )

            if not rows:
                raise ValueError(
                    "거래대금 순위 조회 실패"
                )

            if time.monotonic() - begin > 30:
                raise ValueError(
                    "거래대금 순위 조회 지연"
                )

            new_watch = {

                row["market"]: row

                for row in rows[:TOP_N]
            }

            with live_lock:

                removed = (
                    watch.keys()
                    - new_watch.keys()
                )

                for market in removed:

                    ticks.pop(market, None)

                    for timeframe in get_active_timeframes():

                        key = (
                            market,
                            timeframe
                        )

                        bases.pop(key, None)

                        pending_crosses.pop(
                            key,
                            None
                        )

                watch = new_watch

                rank_rows = rows

                rank_time = begin

                rank_ready.set()

            log.info(
                "거래대금 TOP%s 갱신 완료",
                TOP_N
            )

        except Exception as e:

            log.warning(
                "거래대금 갱신 실패 | %s",
                e
            )

            with live_lock:

                rank_time = -1e12

                reset_stream(False)

            time.sleep(5)

            continue

        elapsed = time.monotonic() - begin

        time.sleep(
            max(
                1,
                UPDATE_MINUTES * 60 - elapsed
            )
        )


# =========================================================
# 업비트 캔들 조회
# =========================================================

def get_upbit_candles(
    market,
    timeframe,
    count=CANDLE_HISTORY_COUNT,
    strict=False
):

    if timeframe == "1d":

        endpoint = (
            "https://api.upbit.com/v1/candles/days"
        )

    elif timeframe in TIMEFRAME_MINUTES:

        unit = TIMEFRAME_MINUTES[timeframe]

        endpoint = (
            f"https://api.upbit.com/v1/candles/minutes/{unit}"
        )

    else:

        return pd.DataFrame()

    count = min(
        max(int(count), 1),
        400
    )

    rows = []

    to = None

    while len(rows) < count:

        batch = min(
            count - len(rows),
            200
        )

        params = {
            "market": market,
            "count": batch
        }

        if to is not None:
            params["to"] = to

        data = api_json(
            endpoint,
            params
        )

        if not isinstance(data, list):

            if strict:
                raise ValueError(
                    "확정봉 조회 오류"
                )

            break

        if not data:
            break

        for item in data:

            try:

                rows.append({

                    "datetime": datetime.strptime(
                        item["candle_date_time_kst"],
                        "%Y-%m-%dT%H:%M:%S"
                    ).replace(tzinfo=KST),

                    "datetime_utc": datetime.strptime(
                        item["candle_date_time_utc"],
                        "%Y-%m-%dT%H:%M:%S"
                    ).replace(tzinfo=UTC),

                    "open": float(
                        item["opening_price"]
                    ),

                    "high": float(
                        item["high_price"]
                    ),

                    "low": float(
                        item["low_price"]
                    ),

                    "close": float(
                        item["trade_price"]
                    ),

                    "trade_value": number(
                        item.get(
                            "candle_acc_trade_price"
                        )
                    )
                })

            except Exception:

                if strict:
                    raise

        if len(data) < batch:
            break

        next_to = min(

            item["candle_date_time_utc"]

            for item in data

        ) + "Z"

        if next_to == to:
            break

        to = next_to

    return sort_dataframe(
        pd.DataFrame(rows),
        count
    )


def get_timeframe_dataframe(
    market,
    timeframe,
    price=None
):

    df = get_cached_dataframe(

        market,

        timeframe,

        lambda: get_upbit_candles(
            market,
            timeframe
        )
    )

    return update_current_candle(

        df,

        get_candle_start(
            datetime.now(KST),
            timeframe
        ),

        price
    )


def get_daily_dataframe(market):

    return get_cached_dataframe(

        market,

        "1d",

        lambda: get_upbit_candles(
            market,
            "1d"
        )
    )


# =========================================================
# 거래대금 계산
# =========================================================

def calculate_volume_periods(df, strict=False):

    result = empty_volume()

    if df is None or df.empty:
        return result

    df = sort_dataframe(df)

    df["datetime"] = pd.to_datetime(
        df["datetime"]
    )

    df["trade_value"] = pd.to_numeric(
        df["trade_value"],
        errors="coerce"
    )

    current_hour = datetime.now(KST).replace(
        minute=0,
        second=0,
        microsecond=0
    )

    periods = {

        "volume_today": (72, 48),

        "volume_prev_day": (48, 24),

        "volume_24h": (24, 0)
    }

    for key, (start_hours, end_hours) in periods.items():

        if not strict and key == "volume_24h":
            continue

        start = current_hour - timedelta(
            hours=start_hours
        )

        end = current_hour - timedelta(
            hours=end_hours
        )

        selected = df[

            (df["datetime"] >= start)

            & (df["datetime"] < end)
        ]

        if selected.empty:
            continue

        if strict and (

            len(selected) != 24

            or selected["trade_value"].isna().any()

        ):

            continue

        result[key] = float(

            selected["trade_value"]
            .fillna(0)
            .sum()
        )

    return result


def calculate_volume_from_1h_candles(market):

    df = get_cached_dataframe(

        market,

        "volume_1h_73",

        lambda: get_upbit_candles(
            market,
            "1h",
            VOLUME_CANDLE_COUNT
        )
    )

    return calculate_volume_periods(df)


# =========================================================
# 진행봉 현재가 반영
# =========================================================

def update_current_candle(
    df,
    current_start,
    price
):

    if (
        df is None
        or df.empty
        or price is None
    ):
        return df

    if df.iloc[-1]["datetime"] != current_start:
        return df

    idx = df.index[-1]

    price = float(price)

    df.loc[idx, "close"] = price

    df.loc[idx, "high"] = max(
        float(df.loc[idx, "high"]),
        price
    )

    df.loc[idx, "low"] = min(
        float(df.loc[idx, "low"]),
        price
    )

    return df


# =========================================================
# RSI 계산
# =========================================================

def calculate_rsi(close_series, period=14):

    close = pd.to_numeric(

        close_series,

        errors="coerce"
    )

    if len(close) <= period:

        return pd.Series(
            float("nan"),
            index=close.index
        )

    delta = close.diff()

    gain = delta.clip(lower=0)

    loss = -delta.clip(upper=0)

    avg_gain = gain.ewm(

        alpha=1 / period,

        min_periods=period,

        adjust=False

    ).mean()

    avg_loss = loss.ewm(

        alpha=1 / period,

        min_periods=period,

        adjust=False

    ).mean()

    rsi = 100 - 100 / (
        1 + avg_gain / avg_loss
    )

    rsi = rsi.mask(
        (avg_loss == 0) & (avg_gain > 0),
        100
    )

    rsi = rsi.mask(
        (avg_loss == 0) & (avg_gain == 0),
        50
    )

    rsi = rsi.mask(
        (avg_gain == 0) & (avg_loss > 0),
        0
    )

    return rsi


# =========================================================
# EMA 계산
# =========================================================

def calculate_ema(close_series, period):

    return pd.to_numeric(

        close_series,

        errors="coerce"

    ).ewm(

        span=period,

        min_periods=period,

        adjust=False

    ).mean()


# =========================================================
# 정배열 / 역배열 판정
# =========================================================

def get_alignment_direction(values):

    if len(values) < 2:
        return None

    values = [number(v) for v in values]

    if any(v is None for v in values):
        return None

    if all(

        a > b

        for a, b in zip(
            values,
            values[1:]
        )

    ):

        return "bullish"

    if all(

        a < b

        for a, b in zip(
            values,
            values[1:]
        )

    ):

        return "bearish"

    return None


def check_ema_alignment_values(values):

    if (
        USE_EMA_BULLISH_ALIGNMENT != "Y"
        and USE_EMA_BEARISH_ALIGNMENT != "Y"
    ):
        return True

    if len(values) < 2:
        return True

    direction = get_alignment_direction(
        values
    )

    return (

        direction == "bullish"
        and USE_EMA_BULLISH_ALIGNMENT == "Y"

    ) or (

        direction == "bearish"
        and USE_EMA_BEARISH_ALIGNMENT == "Y"
    )


# =========================================================
# 캔들 모양
# =========================================================

def get_candle_patterns(previous, current):

    try:

        o, h, low, c = [

            float(current[key])

            for key in (
                "open",
                "high",
                "low",
                "close"
            )
        ]

    except Exception:

        return []

    candle_range = h - low

    if candle_range <= 0:
        return []

    body = abs(c - o)

    ratio = body / candle_range

    patterns = []

    if ratio <= 0.10:

        patterns.append(
            "양수도지"
            if c >= o
            else "음수도지"
        )

    effective_body = max(
        body,
        candle_range * 0.01
    )

    upper = h - max(o, c)

    lower = min(o, c) - low

    if (
        lower >= effective_body * 2
        and upper <= effective_body
    ):

        patterns.append("망치형")

    elif (
        upper >= effective_body * 2
        and lower <= effective_body
    ):

        patterns.append("역망치형")

    if ratio >= 0.70:

        if c > o:
            patterns.append("장대양봉")

        elif c < o:
            patterns.append("장대음봉")

    return patterns


# =========================================================
# 캔들 분석
# =========================================================

def empty_analysis(timeframe):

    return {

        "timeframe": timeframe,

        "periods": [],

        "last_three_patterns": [],

        "rsi_values": [],

        "rsi_range_pass": False,

        "ema5": None,

        "ema10": None,

        "ema20": None,

        "ema50": None,

        "ema_alignment": False,

        "ema_alignment_direction": None,

        "ema_alignment_count": 0,

        "ema_bullish_alignment_count": 0,

        "ema_bearish_alignment_count": 0,

        "signal_pass": False,

        "current_pattern": [],

        "previous_pattern": [],

        "consecutive_bullish": 0,

        "consecutive_bearish": 0,

        "consecutive_bullish_candles": 0
    }


def analyze_candles(df, timeframe, price=None):

    result = empty_analysis(timeframe)

    if df is None or df.empty:
        return result

    df = sort_dataframe(df)

    current_start = get_candle_start(
        datetime.now(KST),
        timeframe
    )

    df = update_current_candle(
        df,
        current_start,
        price
    )

    close = df["close"]

    ema_periods = {

        period

        for _, period, _ in get_ema_settings()
    }

    for fast, slow in get_ema_pairs():

        ema_periods.update(
            (fast, slow)
        )

    ema_map = {

        period: calculate_ema(
            close,
            period
        )

        for period in ema_periods
    }

    rsi = calculate_rsi(
        close,
        RSI_PERIOD
    )

    enabled_periods = [

        period

        for _, period, use in get_ema_settings()

        if use == "Y"
    ]

    periods = []

    previous_direction = None

    count = 0

    minutes = TIMEFRAME_MINUTES[timeframe]

    records = df.to_dict("records")

    for i, row in enumerate(records):

        start = row["datetime"]

        o = float(row["open"])

        h = float(row["high"])

        low = float(row["low"])

        c = float(row["close"])

        candle = {

            "start": start,

            "end": start + timedelta(
                minutes=minutes
            ),

            "active": start == current_start,

            "label": start.strftime(
                "%m/%d %H:%M"
            ),

            "open": o,

            "high": h,

            "low": low,

            "close": c,

            "change": (
                (c - o) / o * 100
                if o else None
            ),

            "trade_value": number(
                row.get("trade_value")
            ),

            "rsi": number(
                rsi.iloc[i]
            )
        }

        candle["patterns"] = get_candle_patterns(

            periods[-1] if periods else None,

            candle
        )

        previous_rsi = (

            number(rsi.iloc[i - 1])

            if i > 0 else None
        )

        current_rsi = candle["rsi"]

        bullish_rsi = False

        bearish_rsi = False

        if (
            previous_rsi is not None
            and current_rsi is not None
        ):

            bullish_rsi = (

                previous_rsi < RSI_RANGE_MAX

                and current_rsi >= RSI_RANGE_MAX
            )

            bearish_rsi = (

                previous_rsi > RSI_RANGE_MIN

                and current_rsi <= RSI_RANGE_MIN
            )

        candle.update({

            "rsi_bullish_breakout": bullish_rsi,

            "rsi_bearish_breakout": bearish_rsi,

            "rsi_breakout": bullish_rsi or bearish_rsi
        })

        direction = get_alignment_direction([

            ema_map[p].iloc[i]

            for p in enabled_periods
        ])

        if direction is None:

            count = 0

        elif direction == previous_direction:

            count += 1

        else:

            count = 1

        candle.update({

            "ema_alignment_direction": direction,

            "ema_alignment_count": count,

            "ema_bullish_alignment_count": (
                count if direction == "bullish" else 0
            ),

            "ema_bearish_alignment_count": (
                count if direction == "bearish" else 0
            )
        })

        previous_direction = direction

        for fast, slow in get_ema_pairs():

            suffix = f"{fast}_{slow}"

            a = number(
                ema_map[fast].iloc[i]
            )

            b = number(
                ema_map[slow].iloc[i]
            )

            prev_a = (

                number(
                    ema_map[fast].iloc[i - 1]
                )

                if i else None
            )

            prev_b = (

                number(
                    ema_map[slow].iloc[i - 1]
                )

                if i else None
            )

            current_valid = (
                a is not None
                and b is not None
            )

            previous_valid = (
                prev_a is not None
                and prev_b is not None
            )

            above = (
                a > b
                if current_valid
                else None
            )

            below = (
                a < b
                if current_valid
                else None
            )

            golden = bool(

                current_valid

                and previous_valid

                and prev_a <= prev_b

                and a > b
            )

            death = bool(

                current_valid

                and previous_valid

                and prev_a >= prev_b

                and a < b
            )

            candle.update({

                f"ema_golden_cross_{suffix}":
                    golden,

                f"ema_death_cross_{suffix}":
                    death,

                f"ema_golden_cross_progress_{suffix}":
                    bool(above and not golden),

                f"ema_death_cross_progress_{suffix}":
                    bool(below and not death),

                f"ema_bullish_alignment_{suffix}":
                    above,

                f"auto_buy_ema_fast_{suffix}":
                    a,

                f"auto_buy_ema_slow_{suffix}":
                    b,

                f"auto_buy_ema_above_{suffix}":
                    above
            })

        periods.append(candle)

    if not periods:
        return result

    latest = periods[-1]

    previous = (

        periods[-2]

        if len(periods) >= 2

        else None
    )

    recent = periods[-DISPLAY_CANDLE_COUNT:]

    enabled_values = []

    for key, period, use in get_ema_settings():

        result[key] = number(
            ema_map[period].iloc[-1]
        )

        if use == "Y":
            enabled_values.append(
                result[key]
            )

    def consecutive_count(condition):

        total = 0

        for candle in reversed(periods):

            if not condition(candle):
                break

            total += 1

        return total

    result.update({

        "periods": recent,

        "last_three_patterns": recent,

        "rsi_values": [
            candle["rsi"]
            for candle in recent
        ],

        "rsi_range_pass": any(

            candle["rsi_breakout"]

            for candle in recent
        ),

        "ema_alignment":
            check_ema_alignment_values(
                enabled_values
            ),

        "current_pattern":
            latest["patterns"],

        "previous_pattern": (
            previous["patterns"]
            if previous else []
        ),

        "current_signal":
            latest["close"] > latest["open"],

        "previous_signal": bool(
            previous
            and previous["close"] > previous["open"]
        ),

        "consecutive_bullish":
            consecutive_count(
                lambda x: "장대양봉" in x["patterns"]
            ),

        "consecutive_bearish":
            consecutive_count(
                lambda x: "장대음봉" in x["patterns"]
            ),

        "consecutive_bullish_candles":
            consecutive_count(
                lambda x: x["close"] > x["open"]
            )
    })

    for key in (

        "ema_alignment_direction",

        "ema_alignment_count",

        "ema_bullish_alignment_count",

        "ema_bearish_alignment_count"
    ):

        result[key] = latest[key]

    return result


# =========================================================
# SIGNAL 조건
# =========================================================

def get_signal_conditions():

    return [

        (
            "daily_change",
            f"당일 변동률 > {DAILY_CHANGE_MIN:.2f}%",
            USE_SIGNAL_DAILY_CHANGE
        ),

        (
            "rsi_range",
            f"최근 {DISPLAY_CANDLE_COUNT}봉 RSI 돌파",
            USE_SIGNAL_RSI_RANGE
        ),

        (
            "ema_alignment",
            get_ema_condition_text(),
            USE_SIGNAL_EMA_ALIGNMENT
        ),

        (
            "ema_alignment_count",
            f"배열 {ALIGNMENT_SIGNAL_MIN_CANDLES}"
            f"~{ALIGNMENT_SIGNAL_MAX_CANDLES}봉",
            USE_SIGNAL_EMA_ALIGNMENT
        ),

        (
            "ema_bullish_candle",
            f"최근 {DISPLAY_CANDLE_COUNT}봉 "
            f"{get_auto_buy_ema_text()} 골든크로스",
            USE_SIGNAL_EMA_BEARISH_BULLISH
        ),

        (
            "volume_compare",
            "24H 거래대금 > -1일 거래대금",
            USE_SIGNAL_VOLUME_COMPARE
        )
    ]


def get_signal_condition_keys():

    return [

        key

        for key, _, use in get_signal_conditions()

        if use == "Y"
    ]


def get_signal_condition_checks(
    row,
    analysis=None
):

    if analysis is None:
        analysis = row

    daily = number(
        row.get("daily_change")
    )

    volume = number(
        row.get("volume_24h")
    )

    previous_volume = number(
        row.get("volume_prev_day")
    )

    candles = analysis.get(
        "last_three_patterns"
    ) or []

    direction = analysis.get(
        "ema_alignment_direction"
    )

    count = analysis.get(
        "ema_alignment_count",
        0
    ) or 0

    direction_enabled = (

        direction == "bullish"

        and USE_EMA_BULLISH_ALIGNMENT == "Y"

    ) or (

        direction == "bearish"

        and USE_EMA_BEARISH_ALIGNMENT == "Y"
    )

    values = [

        analysis.get(key)

        for key, _, use in get_ema_settings()

        if use == "Y"
    ]

    checks = {

        "daily_change": (

            daily > DAILY_CHANGE_MIN

            if daily is not None

            else None
        ),

        "rsi_range": (

            any(

                candle.get("rsi_breakout") is True

                for candle in candles
            )

            if candles else None
        ),

        "ema_alignment":
            check_ema_alignment_values(values),

        "ema_alignment_count": bool(

            direction_enabled

            and ALIGNMENT_SIGNAL_MIN_CANDLES

            <= count

            <= ALIGNMENT_SIGNAL_MAX_CANDLES
        ),

        "volume_compare": (

            volume > previous_volume

            if volume is not None

            and previous_volume is not None

            else None
        )
    }

    cross_results = []

    for fast, slow in get_ema_pairs():

        key = f"ema_cross_{fast}_{slow}"

        checks[key] = (

            any(

                candle.get(
                    f"ema_golden_cross_{fast}_{slow}"
                ) is True

                for candle in candles
            )

            if candles else None
        )

        cross_results.append(
            checks[key]
        )

    checks["ema_bullish_candle"] = (

        any(
            value is True
            for value in cross_results
        )

        if candles else None
    )

    return checks


def evaluate_row_signal(row):

    keys = get_signal_condition_keys()

    passed_timeframes = []

    timeframe_checks = {}

    for timeframe in get_active_timeframes():

        analysis = row.get(

            "timeframe_analyses",

            {}

        ).get(timeframe)

        if not analysis:

            timeframe_checks[timeframe] = {}

            continue

        checks = get_signal_condition_checks(
            row,
            analysis
        )

        timeframe_checks[timeframe] = checks

        if keys and all(

            checks.get(key) is True

            for key in keys
        ):

            passed_timeframes.append(
                timeframe
            )

    row["timeframe_checks"] = timeframe_checks

    row["signal_timeframes"] = passed_timeframes

    row["signal_pass"] = bool(
        passed_timeframes
    )

    return row


# =========================================================
# 실시간 자동매수
# 직전 확정봉 EMA 기준값 사전 계산
# =========================================================

def make_base(df, timeframe, start):

    closed = df[

        df["datetime"] < start

    ].tail(

        CANDLE_HISTORY_COUNT - 1

    ).reset_index(drop=True)

    if closed.empty:
        return None

    previous_end = (

        closed.iloc[-1]["datetime"]

        + timedelta(
            minutes=TIMEFRAME_MINUTES[timeframe]
        )
    )

    if previous_end != start:
        return None

    prices = closed["close"]

    values = {

        period: number(

            calculate_ema(
                prices,
                period
            ).iloc[-1]
        )

        for pair in get_ema_pairs()

        for period in pair
    }

    lines = {}

    for fast, slow in get_ema_pairs():

        fast_value = values[fast]

        slow_value = values[slow]

        if (
            fast_value is None
            or slow_value is None
            or fast >= slow
        ):

            continue

        # 직전 확정봉 정배열이면 차단

        if fast_value > slow_value:

            continue

        # EMA1 / EMA50의 경우
        # 직전 확정봉 EMA50이 실제 돌파 기준가

        if fast == 1:

            line = slow_value

        else:

            alpha_fast = 2 / (fast + 1)

            alpha_slow = 2 / (slow + 1)

            line = (

                (1 - alpha_slow) * slow_value

                - (1 - alpha_fast) * fast_value

            ) / (

                alpha_fast - alpha_slow
            )

        if math.isfinite(line):

            lines[(fast, slow)] = line

    return (
        start,
        closed,
        lines
    )


# =========================================================
# 확정봉 EMA 사전 준비 스레드
# =========================================================

def seed_worker():

    verified = {}

    while True:

        try:

            with live_lock:

                jobs = (

                    list(watch)

                    if ranks_ok()

                    else []
                )

            for market in jobs:

                for timeframe in get_active_timeframes():

                    key = (
                        market,
                        timeframe
                    )

                    start = get_candle_start(

                        datetime.now(KST),

                        timeframe
                    )

                    with live_lock:

                        if market not in watch:
                            continue

                        if (

                            key in bases

                            and verified.get(key) == start

                        ):

                            continue

                    try:

                        df = get_upbit_candles(

                            market,

                            timeframe,

                            strict=True
                        )

                        if df.empty:
                            continue

                        base = make_base(

                            df,

                            timeframe,

                            start
                        )

                        if base is None:
                            continue

                        with live_lock:

                            if market not in watch:
                                continue

                            if get_candle_start(

                                datetime.now(KST),

                                timeframe

                            ) != start:

                                continue

                            previous = bases.get(key)

                            if (

                                previous is None

                                or previous[0] != start

                                or previous[2] != base[2]

                            ):

                                bases[key] = base

                                pending_crosses.pop(
                                    key,
                                    None
                                )

                            verified[key] = start

                        log.info(

                            "실시간 EMA 준비 | %s | %s | 기준=%s",

                            market,

                            timeframe,

                            base[2]
                        )

                    except Exception as e:

                        log.warning(

                            "EMA 사전계산 오류 | %s | %s",

                            market,

                            e
                        )

        except Exception:

            log.exception(
                "EMA 준비 스레드 오류"
            )

        time.sleep(1)


# =========================================================
# WebSocket 상태 초기화
# =========================================================

def reset_stream(online):

    global epoch
    global connected
    global last_rx

    with live_lock:

        epoch += 1

        connected = online

        last_rx = 0.0

        ticks.clear()

        pending_crosses.clear()


# =========================================================
# 실시간 체결 수신 및 돌파 감지
# =========================================================

def on_trade(msg, token):

    global last_rx

    if msg.get("type") != "trade":
        return

    market = msg["code"]

    price = float(
        msg["trade_price"]
    )

    stamp = int(
        msg["trade_timestamp"]
    )

    snapshot = (
        msg.get("stream_type") == "SNAPSHOT"
    )

    if (
        not math.isfinite(price)
        or price <= 0
    ):

        return

    wall_time = time.time()

    moment = datetime.fromtimestamp(
        stamp / 1000,
        KST
    )

    day = get_candle_start(
        moment,
        "1d"
    )

    with live_lock:

        if (

            token != epoch

            or not enabled

            or not connected

            or not ranks_ok()

            or market not in watch

        ):

            return

        last_rx = time.monotonic()

        old = ticks.get(market)

        # 과거 체결 및 중복 스냅샷 제외

        if old and (

            snapshot

            or stamp < old[0]

        ):

            return

        # 지연된 실시간 데이터 제외

        if not snapshot and not (

            -1 <= wall_time - stamp / 1000 <= MAX_DELAY

        ):

            ticks.pop(market, None)

            for timeframe in get_active_timeframes():

                pending_crosses.pop(

                    (market, timeframe),

                    None
                )

            return

        row = watch[market]

        opening = (

            row["day_open"]

            if row["day"] == day

            else None
        )

        # 오전 9시 일봉 변경 처리

        if (

            old

            and old[2] < day

            and not snapshot

            and opening is None

        ):

            opening = price

        elif (

            old

            and old[2] == day

            and opening is None

        ):

            opening = old[3]

        ticks[market] = (

            stamp,

            price,

            day,

            opening
        )

        # 최초 수신은 상태만 저장

        if (

            not old

            or snapshot

            or opening is None

            or not math.isfinite(opening)

            or opening <= 0

        ):

            return

        for timeframe in get_active_timeframes():

            key = (
                market,
                timeframe
            )

            start = get_candle_start(

                moment,

                timeframe
            )

            base = bases.get(key)

            if base is None:
                continue

            previous_price = old[1]

            delta = timedelta(

                minutes=TIMEFRAME_MINUTES[timeframe]
            )

            # 캔들 변경 처리

            if base[0] != start:

                if base[0] + delta != start:
                    continue

                if old[0] < base[0].timestamp() * 1000:
                    continue

                frame = base[1].copy()

                frame.loc[

                    len(frame),

                    [
                        "datetime",
                        "open",
                        "high",
                        "low",
                        "close"
                    ]

                ] = [

                    base[0],

                    previous_price,

                    previous_price,

                    previous_price,

                    previous_price
                ]

                base = make_base(

                    frame,

                    timeframe,

                    start
                )

                if base is None:
                    continue

                bases[key] = base

                pending_crosses.pop(
                    key,
                    None
                )

            if old[0] < (

                start - delta

            ).timestamp() * 1000:

                continue

            lines = base[2]

            # 이전 체결이 직전 캔들인 경우
            # 직전 확정 종가로 돌파 여부 확인

            if old[0] < start.timestamp() * 1000:

                previous_price = float(

                    base[1]["close"].iloc[-1]
                )

            # 실시간 신규 상향 돌파 감지

            crossed = [

                pair

                for pair, line in lines.items()

                if previous_price <= line < price
            ]

            # 돌파 신호 대기 중 재하락하면 취소

            queued = pending_crosses.get(key)

            if queued and not any(

                price > lines.get(
                    pair,
                    math.inf
                )

                for pair in queued["pairs"]

            ):

                pending_crosses.pop(
                    key,
                    None
                )

                log.info(

                    "돌파 후 재하락 | 매수 취소 | %s",

                    market
                )

            if not crossed:
                continue

            if "유의" in row["market_status"]:
                continue

            daily_change = (

                (price - opening)

                / opening * 100
            )

            if (

                USE_SIGNAL_DAILY_CHANGE == "Y"

                and daily_change <= DAILY_CHANGE_MIN

            ):

                continue

            pending_crosses[key] = {

                "epoch": token,

                "base": base,

                "pairs": crossed,

                "price": price,

                "opening": opening,

                "stamp": stamp,

                "row": row
            }

            log.info(

                "실시간 골든크로스 감지 | %s | %s | "
                "직전가격=%s | 현재가격=%s | 기준=%s",

                market,

                timeframe,

                previous_price,

                price,

                lines
            )

            wake_order.set()


# =========================================================
# WebSocket 실시간 감시 스레드
# =========================================================

def stream_worker():

    while True:

        with live_lock:

            available = (

                enabled

                and ranks_ok()

                and USE_UPBIT == "Y"

                and USE_BUY_WEBHOOK == "Y"

                and bool(ORDER_DASHBOARD_PASSWORD)
            )

        if not available:

            time.sleep(0.25)

            continue

        try:

            with connect(

                UPBIT_WS_URL,

                open_timeout=7,

                close_timeout=2,

                ping_interval=20,

                ping_timeout=10,

                max_queue=128

            ) as ws:

                reset_stream(True)

                with live_lock:
                    token = epoch

                codes = []

                received = time.monotonic()

                log.info(
                    "업비트 WebSocket 연결 완료"
                )

                while True:

                    with live_lock:

                        if (

                            not enabled

                            or token != epoch

                            or not ranks_ok()

                        ):

                            break

                        target = sorted(watch)

                    # 거래대금 순위 변경 시 구독 변경

                    if codes != target:

                        payload = [

                            {
                                "ticket":
                                    secrets.token_hex(12)
                            },

                            {
                                "type": "trade",
                                "codes": target
                            }
                        ]

                        ws.send(

                            json.dumps(payload)
                        )

                        codes = target

                        log.info(

                            "실시간 종목 구독 | %s개",

                            len(codes)
                        )

                    try:

                        raw = ws.recv(
                            timeout=0.5
                        )

                    except TimeoutError:

                        if (

                            time.monotonic() - received

                            > WS_TIMEOUT_SECONDS

                        ):

                            raise TimeoutError(
                                "체결 데이터 수신 중단"
                            )

                        continue

                    msg = json.loads(raw)

                    if "error" in msg:

                        raise ValueError(
                            msg["error"]
                        )

                    received = time.monotonic()

                    on_trade(
                        msg,
                        token
                    )

        except Exception as e:

            log.warning(

                "WebSocket 연결 오류 | %s",

                e
            )

        finally:

            reset_stream(False)

        time.sleep(
            WS_RECONNECT_SECONDS
        )


# =========================================================
# 자동매수 유의종목 실시간 확인
# =========================================================

def get_upbit_warning_for_auto_buy(market):

    try:

        wait_request()

        response = requests.get(

            "https://api.upbit.com/v1/market/all",

            params={
                "isDetails": "true"
            },

            timeout=(2, 3)
        )

        response.raise_for_status()

        data = response.json()

        if not isinstance(data, list):
            return None

        for item in data:

            if item.get("market") != market:
                continue

            event = item.get(
                "market_event"
            )

            if not isinstance(event, dict):
                return None

            warning = event.get(
                "warning"
            )

            if type(warning) is bool:
                return warning

            return None

    except Exception as e:

        log.warning(

            "유의종목 확인 실패 | %s | %s",

            market,

            e
        )

    return None


# =========================================================
# 실시간 SIGNAL 조건 확인
# =========================================================

def live_signal(key, job):

    market, timeframe = key

    start, closed, lines = job["base"]

    price = job["price"]

    active = [

        period

        for _, period, use in get_ema_settings()

        if use == "Y"
    ]

    # EMA1 / EMA50 단독 정배열 사용 시
    # 신규 골든크로스는 정배열 1봉에 해당

    if (

        len(active) == 2

        and tuple(active) in job["pairs"]

        and USE_SIGNAL_RSI_RANGE != "Y"

        and USE_SIGNAL_VOLUME_COMPARE != "Y"

    ):

        if USE_SIGNAL_EMA_ALIGNMENT != "Y":
            return True

        return (

            USE_EMA_BULLISH_ALIGNMENT == "Y"

            and ALIGNMENT_SIGNAL_MIN_CANDLES

            <= 1

            <= ALIGNMENT_SIGNAL_MAX_CANDLES
        )

    # 추가 EMA 또는 RSI 등 사용 시 전체 판정

    frame = closed.copy()

    frame.loc[

        len(frame),

        [
            "datetime",
            "open",
            "high",
            "low",
            "close"
        ]

    ] = [

        start,

        price,

        price,

        price,

        price
    ]

    analysis = analyze_candles(

        frame,

        timeframe,

        price
    )

    row = dict(job["row"])

    row["daily_change"] = (

        (price - job["opening"])

        / job["opening"] * 100
    )

    row["volume_prev_day"] = next(

        (

            item.get("volume_prev_day")

            for item in latest_upbit_data

            if item["market"] == market
        ),

        None
    )

    checks = get_signal_condition_checks(

        row,

        analysis
    )

    return all(

        checks.get(condition) is True

        for condition in get_signal_condition_keys()
    )


# =========================================================
# 주문 직전 신호 유효성 검사
# =========================================================

def valid_cross(key, job):

    market, timeframe = key

    if not enabled:
        return False

    if not connected:
        return False

    if not ranks_ok():
        return False

    if epoch != job["epoch"]:
        return False

    if pending_crosses.get(key) is not job:
        return False

    if bases.get(key) is not job["base"]:
        return False

    if market not in ticks:
        return False

    if market not in watch:
        return False

    if "유의" in watch[market]["market_status"]:
        return False

    start = get_candle_start(

        datetime.now(KST),

        timeframe
    )

    if start != job["base"][0]:
        return False

    elapsed = (

        time.time()

        - job["stamp"] / 1000
    )

    if not -1 <= elapsed <= MAX_DELAY:
        return False

    current_price = ticks[market][1]

    lines = job["base"][2]

    if not any(

        current_price > lines[pair]

        for pair in job["pairs"]

    ):

        return False

    daily_change = (

        (current_price - job["opening"])

        / job["opening"] * 100
    )

    if (

        USE_SIGNAL_DAILY_CHANGE == "Y"

        and daily_change <= DAILY_CHANGE_MIN

    ):

        return False

    return True


# =========================================================
# 매수 웹훅 전송
# =========================================================

def send_buy_webhook(market, stop_loss):

    if USE_BUY_WEBHOOK != "Y":

        return (
            "failed",
            "웹훅 기능 비활성화"
        )

    stop_loss = number(stop_loss)

    if stop_loss is None:

        return (
            "failed",
            "손절률 오류"
        )

    if stop_loss <= 0:

        return (
            "failed",
            f"캔들 변동률 {stop_loss:.2f}% "
            "0% 이하 매수 미전송"
        )

    payload = {

        "Action": "Buy",

        "coin": market,

        "volume": BUY_VOLUME,

        "stop_loss": stop_loss
    }

    log.info(

        "BUY WEBHOOK | %s | 손절률=%s%%",

        market,

        stop_loss
    )

    try:

        with requests.post(

            BUY_WEBHOOK_URL,

            json=payload,

            timeout=(5, BUY_WEBHOOK_TIMEOUT),

            allow_redirects=False,

            stream=True

        ) as response:

            log.info(

                "BUY WEBHOOK HTTP | %s | %s",

                market,

                response.status_code
            )

            if not 200 <= response.status_code < 300:

                log.warning(

                    "웹훅 HTTP 응답 오류 | %s | %s",

                    market,

                    response.status_code
                )

    except requests.RequestException as e:

        log.warning(

            "웹훅 연결 또는 응답 오류 | %s | %s",

            market,

            e
        )

    # 기존 방식 유지
    # 실제 체결 확인이 아닌 웹훅 전송 시도 기준
    # 자동 재전송 없음

    return "sent", None


# =========================================================
# 실시간 자동 시장가 매수 실행
# =========================================================

def submit_cross(key, job):

    market, timeframe = key

    start_key = candle_time_key(
        job["base"][0]
    )

    request_id = (

        f"auto:{market}:{timeframe}:{start_key}"
    )

    with live_lock:

        if not valid_cross(key, job):
            return

    # 기존 매수 기록 검사

    with order_db() as conn:

        if duplicate(

            conn,

            market,

            timeframe,

            start_key

        ):

            log.info(

                "자동매수 중복 차단 | %s",

                market
            )

            return

    # SIGNAL 동시 충족 검사

    if not live_signal(key, job):

        log.info(

            "SIGNAL 조건 미충족 | %s",

            market
        )

        return

    # 유의종목 실시간 확인

    warning = get_upbit_warning_for_auto_buy(
        market
    )

    if warning is not False:

        log.warning(

            "자동매수 차단 | %s | %s",

            market,

            "유의종목"

            if warning is True

            else "유의 여부 확인 실패"
        )

        return

    # 주문 직전 DB 및 실시간 가격 최종 검사

    with order_db() as conn:

        conn.execute("BEGIN IMMEDIATE")

        if duplicate(

            conn,

            market,

            timeframe,

            start_key

        ):

            return

        setting = conn.execute("""
            SELECT enabled

            FROM auto_buy_settings

            WHERE id = 1
        """).fetchone()

        if not setting or not setting["enabled"]:
            return

        with live_lock:

            if not valid_cross(key, job):

                log.info(

                    "신호 만료 또는 재하락 | %s",

                    market
                )

                return

            request_time = kst()

            cursor = conn.execute("""
                INSERT OR IGNORE INTO market_buy_requests (

                    request_id,

                    market,

                    timeframe,

                    candle_start,

                    stop_loss,

                    status,

                    created_at,

                    updated_at,

                    error_message,

                    stop_loss_ready,

                    stop_loss_mode

                )

                VALUES (

                    ?, ?, ?, ?, ?,

                    'sending',

                    ?, ?,

                    NULL,

                    1,

                    'auto'
                )
            """, (

                request_id,

                market,

                timeframe,

                start_key,

                AUTO_BUY_STOP_LOSS,

                request_time,

                request_time
            ))

            if cursor.rowcount != 1:
                return

            conn.execute("""
                INSERT INTO auto_buy_signals (

                    market,

                    timeframe,

                    signal_start

                )

                VALUES (?, ?, ?)
            """, (

                market,

                timeframe,

                start_key
            ))

            conn.commit()

    elapsed_ms = (

        time.time() * 1000

        - job["stamp"]
    )

    log.info(

        "실시간 자동매수 실행 | %s | %s | "
        "돌파가격=%s | 기준=%s | "
        "전송 전 지연=%.0fms",

        market,

        timeframe,

        job["price"],

        job["base"][2],

        elapsed_ms
    )

    status, error_message = send_buy_webhook(

        market,

        AUTO_BUY_STOP_LOSS
    )

    with order_db() as conn:

        conn.execute("""
            UPDATE market_buy_requests

            SET status = ?,

                updated_at = ?,

                error_message = ?

            WHERE request_id = ?

              AND status = 'sending'
        """, (

            status,

            kst(),

            error_message,

            request_id
        ))

    log.info(

        "자동 시장가 매수 처리 완료 | %s | %s",

        market,

        status
    )


# =========================================================
# 자동매수 주문 전용 스레드
# =========================================================

def order_worker():

    log.info(
        "실시간 자동매수 주문 스레드 시작"
    )

    while True:

        try:

            wake_order.wait()

            wake_order.clear()

            time.sleep(
                AUTO_BUY_BATCH_SECONDS
            )

            with live_lock:

                batch = sorted(

                    pending_crosses.items(),

                    key=lambda item:
                        item[1]["row"]["volume_24h"],

                    reverse=True
                )

            for key, job in batch:

                try:

                    submit_cross(
                        key,
                        job
                    )

                except Exception:

                    log.exception(

                        "실시간 주문 처리 오류 | %s",

                        key
                    )

                finally:

                    with live_lock:

                        if pending_crosses.get(key) is job:

                            pending_crosses.pop(
                                key,
                                None
                            )

        except Exception:

            log.exception(
                "자동매수 주문 스레드 오류"
            )

            time.sleep(1)


# =========================================================
# 자동매수 ON / OFF
# =========================================================

class AutoBuyRequest(BaseModel):

    enabled: StrictInt


def set_auto_buy_enabled(value):

    global enabled

    with order_db() as conn:

        conn.execute("BEGIN IMMEDIATE")

        with live_lock:

            conn.execute("""
                UPDATE auto_buy_settings

                SET enabled = ?

                WHERE id = 1
            """, (int(value),))

            if not value:

                conn.execute("""
                    UPDATE buy_reservations

                    SET status = 'cancelled',

                        updated_at = ?

                    WHERE source = 'auto'

                      AND status = 'pending'
                """, (kst(),))

            conn.commit()

            if enabled != bool(value):

                enabled = bool(value)

                reset_stream(False)

    log.info(

        "자동 시장가 매수 | %s",

        "ON" if enabled else "OFF"
    )

    return {

        "success": True,

        "enabled": enabled,

        "message": (

            "실시간 자동매수 ON"

            if enabled else

            "실시간 자동매수 OFF"
        )
    }


@app.post("/auto_buy_toggle")
def auto_buy_toggle(

    data: AutoBuyRequest,

    authenticated: bool = Depends(
        require_order_auth
    ),

    x_order_action: str = Header(default="")

):

    if x_order_action != "1":

        raise HTTPException(
            403,
            "허용되지 않은 요청입니다."
        )

    if data.enabled not in (0, 1):

        raise HTTPException(
            400,
            "자동매수 설정 오류"
        )

    if data.enabled and (

        USE_UPBIT != "Y"

        or USE_BUY_WEBHOOK != "Y"

    ):

        raise HTTPException(
            403,
            "매수 기능 비활성화"
        )

    return set_auto_buy_enabled(
        bool(data.enabled)
    )


# =========================================================
# 수동매수 검증
# =========================================================

def validate_buy_market(market, timeframe):

    if timeframe not in get_active_timeframes():

        raise HTTPException(
            400,
            "사용하지 않는 시간봉입니다."
        )

    for row in latest_upbit_data:

        if row["market"] != market:
            continue

        analysis = row.get(

            "timeframe_analyses",

            {}

        ).get(timeframe, {})

        if analysis.get("last_three_patterns"):
            return row

    raise HTTPException(
        404,
        "현재 대시보드 종목을 찾을 수 없습니다."
    )


def find_dashboard_candle(
    market,
    timeframe,
    candle_start
):

    start_key = candle_time_key(
        candle_start
    )

    for row in latest_upbit_data:

        if row["market"] != market:
            continue

        analysis = row.get(

            "timeframe_analyses",

            {}

        ).get(timeframe, {})

        for candle in analysis.get(

            "last_three_patterns",

            []
        ):

            if candle_time_key(

                candle["start"]

            ) == start_key:

                return candle

    return None


# =========================================================
# 수동 시장가 매수
# =========================================================

def execute_market_buy(

    market,

    timeframe,

    candle_start,

    request_id,

    stop_loss

):

    stop_loss = validate_stop_loss(
        stop_loss
    )

    validate_candle_time(
        timeframe,
        candle_start
    )

    if not request_id or len(request_id) > 128:

        raise HTTPException(
            400,
            "주문 요청 식별자 오류"
        )

    start = get_candle_start(

        datetime.now(KST),

        timeframe
    )

    start_key = candle_time_key(start)

    request_time = kst()

    with order_db() as conn:

        cursor = conn.execute("""
            INSERT OR IGNORE INTO market_buy_requests (

                request_id,

                market,

                timeframe,

                candle_start,

                stop_loss,

                status,

                created_at,

                updated_at,

                error_message,

                stop_loss_ready,

                stop_loss_mode

            )

            VALUES (

                ?, ?, ?, ?, ?,

                'preparing',

                ?, ?,

                NULL,

                1,

                'manual'
            )
        """, (

            request_id,

            market,

            timeframe,

            start_key,

            stop_loss,

            request_time,

            request_time
        ))

        if cursor.rowcount != 1:

            raise HTTPException(
                409,
                "이미 처리된 매수 요청입니다."
            )

    try:

        validate_buy_market(
            market,
            timeframe
        )

    except HTTPException as e:

        with order_db() as conn:

            conn.execute("""
                UPDATE market_buy_requests

                SET status = 'failed',

                    updated_at = ?,

                    error_message = ?

                WHERE request_id = ?

                  AND status = 'preparing'
            """, (

                kst(),

                str(e.detail) + " / 매수 미전송",

                request_id
            ))

        raise

    with order_db() as conn:

        cursor = conn.execute("""
            UPDATE market_buy_requests

            SET status = 'sending',

                updated_at = ?

            WHERE request_id = ?

              AND status = 'preparing'
        """, (

            kst(),

            request_id
        ))

        if cursor.rowcount != 1:

            raise HTTPException(
                409,
                "매수 요청 상태 변경"
            )

    status, error_message = send_buy_webhook(

        market,

        stop_loss
    )

    completed_at = kst()

    with order_db() as conn:

        conn.execute("""
            UPDATE market_buy_requests

            SET status = ?,

                updated_at = ?,

                error_message = ?

            WHERE request_id = ?

              AND status = 'sending'
        """, (

            status,

            completed_at,

            error_message,

            request_id
        ))

    if status != "sent":

        raise HTTPException(
            400,
            error_message or "매수 미전송"
        )

    return {

        "success": True,

        "message": "시장가 매수완료 (웹훅 전송 시도 기준)",

        "market": market,

        "timeframe": timeframe,

        "candle_start": start_key,

        "stop_loss": stop_loss,

        "completed_at": completed_at
    }


# =========================================================
# 수동 예약매수 등록
# =========================================================

def register_buy_reservation(

    market,

    timeframe,

    candle_start,

    stop_loss

):

    stop_loss = validate_stop_loss(
        stop_loss
    )

    start = validate_candle_time(
        timeframe,
        candle_start
    )

    end = start + timedelta(

        minutes=TIMEFRAME_MINUTES[timeframe]
    )

    if datetime.now(KST) >= end:

        raise HTTPException(
            400,
            "이미 종료된 캔들입니다."
        )

    validate_buy_market(
        market,
        timeframe
    )

    candle = find_dashboard_candle(

        market,

        timeframe,

        start
    )

    if candle is None:

        raise HTTPException(
            404,
            "현재 진행 캔들을 찾을 수 없습니다."
        )

    open_price = number(
        candle.get("open")
    )

    if open_price is None or open_price <= 0:

        raise HTTPException(
            400,
            "캔들 시가 오류"
        )

    start_key = candle_time_key(start)

    end_key = candle_time_key(end)

    with order_db() as conn:

        if datetime.now(KST) >= end:

            raise HTTPException(
                400,
                "캔들이 종료되었습니다."
            )

        cursor = conn.execute("""
            INSERT INTO buy_reservations (

                market,

                timeframe,

                candle_start,

                candle_end,

                open_price,

                registered_at,

                updated_at,

                status,

                final_change,

                error_message,

                stop_loss,

                source

            )

            VALUES (

                ?, ?, ?, ?, ?, ?, ?,

                'pending',

                NULL,

                NULL,

                ?,

                'manual'
            )

            ON CONFLICT (

                market,

                timeframe,

                candle_start
            )

            DO UPDATE SET

                candle_end = excluded.candle_end,

                open_price = excluded.open_price,

                registered_at = excluded.registered_at,

                updated_at = excluded.updated_at,

                status = 'pending',

                final_change = NULL,

                error_message = NULL,

                stop_loss = excluded.stop_loss,

                source = 'manual',

                hidden = 0,

                hidden_at = NULL

            WHERE buy_reservations.status = 'cancelled'

        """, (

            market,

            timeframe,

            start_key,

            end_key,

            open_price,

            kst(),

            kst(),

            stop_loss
        ))

        if cursor.rowcount != 1:

            raise HTTPException(
                409,
                "이미 예약 또는 처리된 캔들입니다."
            )

    return {

        "success": True,

        "message": "예약매수가 등록되었습니다.",

        "market": market,

        "timeframe": timeframe,

        "candle_start": start_key,

        "candle_end": end_key,

        "stop_loss": stop_loss
    }


# =========================================================
# 예약매수 취소
# =========================================================

def cancel_buy_reservation(

    market,

    timeframe,

    candle_start

):

    start = validate_candle_time(

        timeframe,

        candle_start
    )

    with order_db() as conn:

        cursor = conn.execute("""
            UPDATE buy_reservations

            SET status = 'cancelled',

                updated_at = ?,

                error_message = NULL

            WHERE market = ?

              AND timeframe = ?

              AND candle_start = ?

              AND status = 'pending'
        """, (

            kst(),

            market,

            timeframe,

            candle_time_key(start)
        ))

        if cursor.rowcount != 1:

            raise HTTPException(
                409,
                "취소 가능한 예약이 없습니다."
            )

    return {

        "success": True,

        "message": "예약매수가 취소되었습니다."
    }


# =========================================================
# 기존 예약용 캔들 조회
# =========================================================

def get_order_candle(
    market,
    timeframe,
    candle_start
):

    start = candle_start.astimezone(KST)

    end = start + timedelta(

        minutes=TIMEFRAME_MINUTES[timeframe]
    )

    if timeframe == "1d":

        endpoint = (
            "https://api.upbit.com/v1/candles/days"
        )

    else:

        unit = TIMEFRAME_MINUTES[timeframe]

        endpoint = (

            f"https://api.upbit.com/v1/candles/minutes/{unit}"
        )

    params = {

        "market": market,

        "count": 1
    }

    if datetime.now(KST) >= end:

        params["to"] = end.astimezone(

            UTC

        ).strftime(

            "%Y-%m-%dT%H:%M:%SZ"
        )

    wait_request()

    response = requests.get(

        endpoint,

        params=params,

        timeout=(5, 8)
    )

    response.raise_for_status()

    data = response.json()

    if not isinstance(data, list) or not data:

        raise ValueError(
            "캔들 데이터 없음"
        )

    item = data[0]

    returned_start = datetime.strptime(

        item["candle_date_time_kst"],

        "%Y-%m-%dT%H:%M:%S"

    ).replace(tzinfo=KST)

    if returned_start != start:

        raise ValueError(
            "캔들 시간 불일치"
        )

    open_price = number(
        item["opening_price"]
    )

    close_price = number(
        item["trade_price"]
    )

    if (

        open_price is None

        or close_price is None

        or open_price <= 0

        or close_price <= 0

    ):

        raise ValueError(
            "캔들 가격 오류"
        )

    return {

        "start": start,

        "end": end,

        "open": open_price,

        "close": close_price,

        "change": (

            (close_price - open_price)

            / open_price * 100
        )
    }


# =========================================================
# 예약매수 실행
# =========================================================

def get_pending_reservations():

    now = candle_time_key(

        datetime.now(KST)

        - timedelta(
            seconds=RESERVATION_CLOSE_DELAY
        )
    )

    with order_db() as conn:

        rows = conn.execute("""
            SELECT *

            FROM buy_reservations

            WHERE status = 'pending'

              AND source = 'manual'

              AND candle_end <= ?

            ORDER BY candle_end ASC
        """, (now,)).fetchall()

    return [dict(row) for row in rows]


def execute_buy_reservation(reservation):

    market = reservation["market"]

    timeframe = reservation["timeframe"]

    start_key = reservation["candle_start"]

    start = datetime.fromisoformat(
        start_key
    )

    end = datetime.fromisoformat(
        reservation["candle_end"]
    )

    if reservation.get("source") != "manual":
        return

    if datetime.now(KST) < end + timedelta(

        seconds=RESERVATION_CLOSE_DELAY

    ):

        return

    selected_stop_loss = reservation.get(
        "stop_loss"
    )

    final_change = None

    if selected_stop_loss is None:

        try:

            candle = get_order_candle(

                market,

                timeframe,

                start
            )

            final_change = round(
                candle["change"],
                2
            )

            stop_loss = final_change

        except Exception as e:

            log.warning(

                "예약 캔들 조회 실패 | %s | %s",

                market,

                e
            )

            return

    else:

        stop_loss = number(
            selected_stop_loss
        )

    with order_db() as conn:

        conn.execute("BEGIN IMMEDIATE")

        cursor = conn.execute("""
            UPDATE buy_reservations

            SET status = 'sending',

                updated_at = ?,

                final_change = ?,

                error_message = NULL

            WHERE market = ?

              AND timeframe = ?

              AND candle_start = ?

              AND status = 'pending'

              AND registered_at = ?

              AND stop_loss IS ?

              AND source = 'manual'
        """, (

            kst(),

            final_change,

            market,

            timeframe,

            start_key,

            reservation["registered_at"],

            selected_stop_loss
        ))

        if cursor.rowcount != 1:
            return

    if (

        selected_stop_loss is not None

        and stop_loss not in STOP_LOSS_OPTIONS

    ):

        status = "failed"

        error_message = "저장된 손절률 오류"

    else:

        status, error_message = send_buy_webhook(

            market,

            stop_loss
        )

    with order_db() as conn:

        conn.execute("""
            UPDATE buy_reservations

            SET status = ?,

                final_change = ?,

                updated_at = ?,

                error_message = ?

            WHERE market = ?

              AND timeframe = ?

              AND candle_start = ?

              AND status = 'sending'
        """, (

            status,

            final_change,

            kst(),

            error_message,

            market,

            timeframe,

            start_key
        ))


def reservation_worker():

    log.info(
        "수동 예약매수 감시 시작"
    )

    while True:

        try:

            if (

                USE_BUY_WEBHOOK == "Y"

                and USE_UPBIT == "Y"

                and ORDER_DASHBOARD_PASSWORD

            ):

                reservations = get_pending_reservations()

                for reservation in reservations:

                    try:

                        execute_buy_reservation(
                            reservation
                        )

                    except Exception:

                        log.exception(
                            "예약매수 실행 오류"
                        )

        except Exception:

            log.exception(
                "예약매수 감시 오류"
            )

        time.sleep(
            RESERVATION_CHECK_SECONDS
        )


# =========================================================
# 매수 기록 삭제
# =========================================================

def delete_market_buy_record(

    market,

    timeframe,

    candle_start,

    request_id

):

    start = validate_candle_time(

        timeframe,

        candle_start
    )

    if not request_id or len(request_id) > 128:

        raise HTTPException(
            400,
            "기록 식별자 오류"
        )

    with order_db() as conn:

        cursor = conn.execute("""
            UPDATE market_buy_requests

            SET hidden = 1,

                hidden_at = ?

            WHERE request_id = ?

              AND market = ?

              AND timeframe = ?

              AND candle_start = ?

              AND status IN ('sent', 'failed')

              AND hidden = 0
        """, (

            kst(),

            request_id,

            market,

            timeframe,

            candle_time_key(start)
        ))

        if cursor.rowcount != 1:

            raise HTTPException(
                409,
                "삭제 가능한 매수 기록이 없습니다."
            )

    return {

        "success": True,

        "message": "시장가 매수 기록을 삭제했습니다."
    }


def delete_reservation_record(

    market,

    timeframe,

    candle_start

):

    start = validate_candle_time(

        timeframe,

        candle_start
    )

    with order_db() as conn:

        cursor = conn.execute("""
            UPDATE buy_reservations

            SET hidden = 1,

                hidden_at = ?

            WHERE market = ?

              AND timeframe = ?

              AND candle_start = ?

              AND status IN ('sent', 'failed')

              AND hidden = 0
        """, (

            kst(),

            market,

            timeframe,

            candle_time_key(start)
        ))

        if cursor.rowcount != 1:

            raise HTTPException(
                409,
                "삭제 가능한 예약 기록이 없습니다."
            )

    return {

        "success": True,

        "message": "예약매수 기록을 삭제했습니다."
    }


def get_market_buy_records():

    with order_db() as conn:

        rows = conn.execute("""
            SELECT *

            FROM market_buy_requests

            WHERE hidden = 0

            ORDER BY created_at DESC, rowid DESC
        """).fetchall()

    return [dict(row) for row in rows]


def get_reservation_states():

    with order_db() as conn:

        rows = conn.execute("""
            SELECT *

            FROM buy_reservations
        """).fetchall()

    return {

        (

            row["market"],

            row["timeframe"],

            row["candle_start"]

        ): dict(row)

        for row in rows
    }


# =========================================================
# 매수 API
# =========================================================

class BuyActionRequest(BaseModel):

    action: str

    market: str

    timeframe: str

    candle_start: str

    request_id: str = ""

    stop_loss: Optional[StrictInt] = None


@app.post("/buy_action")
def buy_action(

    data: BuyActionRequest,

    authenticated: bool = Depends(
        require_order_auth
    ),

    x_order_action: str = Header(default="")

):

    if x_order_action != "1":

        raise HTTPException(
            403,
            "허용되지 않은 요청입니다."
        )

    if not data.market.startswith("KRW-"):

        raise HTTPException(
            400,
            "업비트 KRW 종목만 가능합니다."
        )

    args = (

        data.market,

        data.timeframe,

        data.candle_start
    )

    if data.action == "cancel":

        return cancel_buy_reservation(
            *args
        )

    if data.action == "delete_market":

        return delete_market_buy_record(

            *args,

            data.request_id
        )

    if data.action == "delete_reservation":

        return delete_reservation_record(
            *args
        )

    if (

        USE_BUY_WEBHOOK != "Y"

        or USE_UPBIT != "Y"

    ):

        raise HTTPException(
            403,
            "매수 기능 비활성화"
        )

    if data.action == "market":

        return execute_market_buy(

            *args,

            data.request_id,

            data.stop_loss
        )

    if data.action == "reserve":

        return register_buy_reservation(

            *args,

            data.stop_loss
        )

    raise HTTPException(
        400,
        "지원하지 않는 주문 방식입니다."
    )


# =========================================================
# 업비트 대시보드 업데이트
# 자동매수와 독립 실행
# =========================================================

def update_upbit():

    global latest_upbit_data
    global latest_upbit_daily_data
    global latest_signal_data
    global latest_upbit_update_time
    global latest_upbit_daily_update_time
    global latest_upbit_btc_volume_24h

    clear_candle_cache()

    rank_ready.wait(20)

    with live_lock:

        markets = (

            list(rank_rows)

            if ranks_ok()

            else []
        )

    if not markets:
        return

    latest_upbit_btc_volume_24h = next(

        (

            item["volume_24h"]

            for item in markets

            if item["market"] == "KRW-BTC"
        ),

        None
    )

    active_timeframes = get_active_timeframes()

    rows = []

    for rank, item in enumerate(

        markets[:TOP_N],

        1
    ):

        market = item["market"]

        price = item["current_price"]

        with live_lock:

            tick = ticks.get(market)

            if (

                connected

                and tick

                and 0 <= time.time() - tick[0] / 1000 <= 10

            ):

                price = tick[1]

        try:

            daily_df = get_daily_dataframe(
                market
            )

            daily_change = None

            daily_periods = []

            if not daily_df.empty:

                daily_open = number(

                    daily_df.iloc[-1]["open"]
                )

                if daily_open and daily_open > 0:

                    daily_change = (

                        (price - daily_open)

                        / daily_open * 100
                    )

                daily_periods = (

                    daily_df.tail(6)
                    .to_dict("records")
                )

            volume = calculate_volume_from_1h_candles(
                market
            )

        except Exception as e:

            log.warning(

                "일봉 분석 실패 | %s | %s",

                market,

                e
            )

            daily_change = None

            daily_periods = []

            volume = empty_volume()

        analyses = {}

        for timeframe in active_timeframes:

            try:

                df = get_timeframe_dataframe(

                    market,

                    timeframe,

                    price
                )

                analyses[timeframe] = analyze_candles(

                    df,

                    timeframe,

                    price
                )

            except Exception as e:

                log.warning(

                    "캔들 분석 오류 | %s | %s",

                    market,

                    e
                )

                analyses[timeframe] = empty_analysis(
                    timeframe
                )

        row = {

            **item,

            "current_price": price,

            "rank": rank,

            "volume_rank": rank,

            "name": market.replace(
                "KRW-",
                ""
            ),

            "daily_change": daily_change,

            "periods_daily": daily_periods,

            "volume_today": volume.get(
                "volume_today"
            ),

            "volume_prev_day": volume.get(
                "volume_prev_day"
            ),

            "timeframe_analyses": analyses,

            "signal_timeframes": [],

            "signal_pass": False
        }

        rows.append(
            evaluate_row_signal(row)
        )

    latest_upbit_data = rows

    latest_upbit_daily_data = rows

    latest_upbit_update_time = kst()

    latest_upbit_daily_update_time = (
        latest_upbit_update_time
    )

    latest_signal_data = sorted(

        [

            row

            for row in rows

            if row["signal_pass"]
        ],

        key=lambda row: row["volume_24h"],

        reverse=True
    )

    for rank, row in enumerate(

        latest_signal_data,

        1
    ):

        row["signal_rank"] = rank

    log.info(

        "UPBIT | TOP%s | SIGNAL=%s",

        TOP_N,

        len(latest_signal_data)
    )

    # 중요
    # 이곳에서는 자동매수를 실행하지 않음
    # WebSocket 전용 스레드에서 실시간 처리


# =========================================================
# OKX BTC 캔들 조회
# =========================================================

def okx_candles(

    bar,

    limit=300,

    history=False,

    after=None

):

    endpoint = (

        "history-candles"

        if history else

        "candles"
    )

    params = {

        "instId": "BTC-USDT-SWAP",

        "bar": bar,

        "limit": str(
            min(limit, 300)
        )
    }

    if after is not None:

        params["after"] = str(after)

    data = api_json(

        f"https://www.okx.com/api/v5/market/{endpoint}",

        params
    )

    if (

        not isinstance(data, dict)

        or data.get("code") != "0"

    ):

        return pd.DataFrame()

    rows = []

    for item in data.get("data", []):

        try:

            rows.append({

                "datetime": pd.to_datetime(

                    int(item[0]),

                    unit="ms",

                    utc=True

                ).tz_convert(KST),

                "open": float(item[1]),

                "high": float(item[2]),

                "low": float(item[3]),

                "close": float(item[4]),

                "trade_value": (

                    number(item[7])

                    if len(item) > 7

                    else None
                )
            })

        except Exception:

            continue

    return sort_dataframe(
        pd.DataFrame(rows)
    )


def okx_price():

    data = api_json(

        "https://www.okx.com/api/v5/market/ticker",

        {
            "instId": "BTC-USDT-SWAP"
        }
    )

    try:

        if data.get("code") == "0":

            return float(

                data["data"][0]["last"]
            )

    except Exception:

        pass

    return None


def resample_okx_to_kst_timeframe(

    df,

    timeframe

):

    if df is None or df.empty:
        return pd.DataFrame()

    df = sort_dataframe(df)

    df["trade_value"] = pd.to_numeric(

        df["trade_value"],

        errors="coerce"

    ).fillna(0)

    minutes = TIMEFRAME_MINUTES[timeframe]

    df = df.set_index("datetime")

    result = df.resample(

        f"{minutes}min",

        origin=pd.Timestamp(

            "1970-01-01 09:00:00",

            tz=KST
        )

    ).agg({

        "open": "first",

        "high": "max",

        "low": "min",

        "close": "last",

        "trade_value": "sum"
    })

    return result.dropna(

        subset=[

            "open",

            "high",

            "low",

            "close"
        ]

    ).reset_index()


def get_okx_btc_timeframe(timeframe):

    if timeframe == "15m":

        return okx_candles(
            "15m",
            300
        )

    if timeframe == "1h":

        return okx_candles(
            "1H",
            300
        )

    if timeframe not in ("4h", "1d"):

        return pd.DataFrame()

    raw = okx_candles(
        "1H",
        300
    )

    if raw.empty:
        return raw

    chunks = [raw]

    oldest = int(

        raw.iloc[0]["datetime"].timestamp()

        * 1000
    )

    rounds = (

        18 if timeframe == "1d" else 2
    )

    for _ in range(rounds):

        older = okx_candles(

            "1H",

            300,

            history=True,

            after=oldest
        )

        if older.empty:
            break

        new_oldest = int(

            older.iloc[0]["datetime"].timestamp()

            * 1000
        )

        if new_oldest >= oldest:
            break

        chunks.append(older)

        oldest = new_oldest

        if len(older) < 300:
            break

    raw = sort_dataframe(

        pd.concat(

            chunks,

            ignore_index=True
        )
    )

    return resample_okx_to_kst_timeframe(

        raw,

        timeframe
    )


def calculate_btc_daily_change(

    price,

    daily_df=None

):

    if price is None:
        return None

    if daily_df is None:

        daily_df = get_okx_btc_timeframe(
            "1d"
        )

    if daily_df.empty:
        return None

    start = get_candle_start(

        datetime.now(KST),

        "1d"
    )

    matched = daily_df[

        daily_df["datetime"] == start
    ]

    if matched.empty:
        return None

    daily_open = float(

        matched.iloc[-1]["open"]
    )

    if daily_open <= 0:
        return None

    return (

        (price - daily_open)

        / daily_open * 100
    )


def update_okx_btc():

    global latest_btc_okx_price
    global latest_btc_daily_change
    global latest_btc_timeframe_data
    global latest_btc_volume_data

    price = okx_price()

    if price is None:
        return

    latest_btc_okx_price = price

    latest_btc_volume_data = calculate_volume_periods(

        okx_candles("1H", 100),

        strict=True
    )

    analyses = {}

    daily_df = None

    for timeframe in get_active_timeframes():

        try:

            df = get_okx_btc_timeframe(
                timeframe
            )

            if timeframe == "1d":

                daily_df = df.copy(deep=True)

            analyses[timeframe] = analyze_candles(

                df,

                timeframe,

                price
            )

        except Exception:

            log.exception(
                "OKX BTC 분석 오류"
            )

            analyses[timeframe] = empty_analysis(
                timeframe
            )

    latest_btc_timeframe_data = analyses

    latest_btc_daily_change = calculate_btc_daily_change(

        price,

        daily_df
    )


# =========================================================
# 대시보드 전체 업데이트
# =========================================================

def update_dashboard():

    if not update_lock.acquire(False):
        return

    try:

        if USE_OKX == "Y":

            try:
                update_okx_btc()

            except Exception:
                log.exception(
                    "OKX 업데이트 오류"
                )

        if USE_UPBIT == "Y":

            try:
                update_upbit()

            except Exception:
                log.exception(
                    "업비트 업데이트 오류"
                )

    finally:

        update_lock.release()


# =========================================================
# 화면 표시 공통 함수
# =========================================================

def esc(value):

    return html.escape(
        str(value),
        quote=True
    )


def fmt_price(value):

    value = number(value)

    if value is None:
        return "-"

    if value >= 100000000:
        return f"{value / 100000000:.2f}억"

    if value >= 10000:
        return f"{value:,.0f}"

    if value >= 1:
        return f"{value:,.2f}"

    return f"{value:.6f}"


def fmt_vol(value):

    value = number(value)

    if value is None:
        return "-"

    if value >= 1e12:
        return f"{value / 1e12:.1f}조"

    if value >= 1e8:
        return f"{value / 1e8:.0f}억"

    if value >= 1e4:
        return f"{value / 1e4:.0f}만"

    return f"{value:,.0f}"


def fmt_change(value):

    value = number(value)

    if value is None:

        return '<span class="zero">-</span>'

    if value > 0:

        return (

            f'<span class="up">'

            f'▲ +{value:.2f}%</span>'
        )

    if value < 0:

        return (

            f'<span class="down">'

            f'▼ {value:.2f}%</span>'
        )

    return '<span class="zero">0.00%</span>'


def fmt_stop_loss(value):

    value = number(value)

    return (
        "-"
        if value is None
        else f"{value:g}%"
    )


def alignment_badge(row, candle=False):

    direction = row.get(
        "ema_alignment_direction"
    )

    count = row.get(
        "ema_alignment_count",
        0
    )

    if direction not in (
        "bullish",
        "bearish"
    ):

        return ""

    if not 1 <= count <= ALIGNMENT_SIGNAL_MAX_CANDLES:

        return ""

    label = (

        "정배열"

        if direction == "bullish"

        else "역배열"
    )

    css = (

        "up"

        if direction == "bullish"

        else "down"
    )

    size = "tiny" if candle else "badge"

    return (

        f'<span class="{css} {size}">'

        f'{label} {count}/{ALIGNMENT_SIGNAL_MAX_CANDLES}'

        f'</span>'
    )


# =========================================================
# 캔들 이미지
# =========================================================

def candle_icon_html(candle):

    try:

        o = float(candle["open"])

        h = float(candle["high"])

        low = float(candle["low"])

        c = float(candle["close"])

    except Exception:

        return "-"

    candle_range = h - low

    if candle_range <= 0:

        top = 13

        height = 2

    else:

        top = (

            (h - max(o, c))

            / candle_range * 27
        )

        height = (

            abs(c - o)

            / candle_range * 27
        )

    top = max(
        0,
        min(27, top)
    )

    height = max(
        1,
        min(27 - top, height)
    )

    color = (

        "#35d6a0"

        if c > o

        else "#ff7485"

        if c < o

        else "#94a3b8"
    )

    return f"""
        <div class="mini-candle">

            <div class="wick"></div>

            <div
                class="body"
                style="
                    top:{top:.2f}px;
                    height:{height:.2f}px;
                    background:{color};
                "
            ></div>

        </div>
    """


# =========================================================
# 최근 6개 캔들
# =========================================================

def last_three_pattern_html(
    analysis,
    trade_currency="원"
):

    candles = analysis.get(

        "last_three_patterns",

        []

    )[-DISPLAY_CANDLE_COUNT:]

    boxes = []

    for candle in candles:

        css = []

        for kind in ("golden", "death"):

            if any(

                candle.get(

                    f"ema_{kind}_cross_{fast}_{slow}"

                ) is True

                for fast, slow in get_ema_pairs()

            ):

                css.append(kind)

        if candle.get(
            "rsi_bullish_breakout"
        ):

            css.append("rsi-golden")

        elif candle.get(
            "rsi_bearish_breakout"
        ):

            css.append("rsi-death")

        rsi = number(
            candle.get("rsi")
        )

        if rsi is None:

            rsi_text = "RSI -"

            rsi_css = "zero"

        else:

            rsi_text = f"RSI {rsi:.1f}"

            rsi_css = (

                "down"

                if rsi <= 50

                else "up"

                if rsi < 70

                else "yellow"
            )

        change = number(
            candle.get("change")
        )

        change_text = (

            f"{change:+.2f}%"

            if change is not None

            else "-"
        )

        change_css = (

            "up"

            if change is not None and change > 0

            else "down"

            if change is not None and change < 0

            else "zero"
        )

        live = (

            '<span class="yellow">진행</span>'

            if candle.get("active")

            else ""
        )

        start = candle["start"]

        boxes.append(f"""

        <div class="candle {' '.join(css)}">

            <div>{start.strftime("%m/%d")}</div>

            <div>
                {start.strftime("%H:%M")} {live}
            </div>

            {alignment_badge(candle, True)}

            {candle_icon_html(candle)}

            <div class="{change_css}">
                {change_text}
            </div>

            <div class="rsi {rsi_css}">
                {rsi_text}
            </div>

            <div class="yellow">
                {fmt_vol(candle.get("trade_value"))}
                {trade_currency}
            </div>

        </div>

        """)

    count = max(1, len(boxes))

    return f"""

        <div
            class="candles"
            style="
                grid-template-columns:
                repeat({count},minmax(0,1fr));
            "
        >

            {''.join(boxes)}

        </div>
    """


# =========================================================
# 거래대금 화면
# =========================================================

def volume_grid_html(row, btc=False):

    items = [

        ("-2일", "volume_today"),

        ("-1일", "volume_prev_day"),

        ("24H", "volume_24h")
    ]

    currency = " 💲" if btc else ""

    boxes = []

    for label, key in items:

        boxes.append(f"""

            <div>

                <span>{label}</span>

                <strong>
                    {fmt_vol(row.get(key))}{currency}
                </strong>

            </div>
        """)

    return f"""

        <div class="volume-grid">

            {''.join(boxes)}

        </div>
    """


# =========================================================
# BTC 화면
# =========================================================

def btc_html():

    sections = []

    for timeframe in get_active_timeframes():

        analysis = latest_btc_timeframe_data.get(
            timeframe
        )

        if not analysis:
            continue

        sections.append(f"""

            <div class="sub-title">

                {get_timeframe_label(timeframe)}봉

                {alignment_badge(analysis)}

                <span class="muted">
                    최근 {DISPLAY_CANDLE_COUNT}봉
                    RSI({RSI_PERIOD})
                </span>

            </div>

            {last_three_pattern_html(analysis, "💲")}

        """)

    return f"""

        <section class="panel btc">

            <div class="heading">

                <strong>₿ BTC / USDT</strong>

                <span class="badge">OKX</span>

            </div>

            <div class="btc-price">

                {fmt_price(latest_btc_okx_price)}

                {fmt_change(latest_btc_daily_change)}

            </div>

            {volume_grid_html(latest_btc_volume_data, True)}

            {''.join(sections)}

        </section>
    """


# =========================================================
# 실시간 자동매수 제어판
# =========================================================

def auto_buy_panel(records):

    with live_lock:

        on = enabled

        online = (

            connected

            and ranks_ok()

            and time.monotonic() - last_rx

            < WS_TIMEOUT_SECONDS
        )

        ready = 0

        if online:

            for market in watch:

                if market not in ticks:
                    continue

                if all(

                    (market, timeframe) in bases

                    and bases[(market, timeframe)][0]

                    == get_candle_start(

                        datetime.now(KST),

                        timeframe
                    )

                    for timeframe in get_active_timeframes()

                ):

                    ready += 1

        pending_count = len(
            pending_crosses
        )

    auto_records = [

        row

        for row in records

        if row.get("stop_loss_mode") == "auto"
    ]

    def count(status):

        return sum(

            row["status"] == status

            for row in auto_records
        )

    if not on:

        ws_text = "감시 중지"

        ws_css = "down"

    elif online:

        ws_text = "실시간 수신"

        ws_css = "up"

    else:

        ws_text = "연결 대기"

        ws_css = "yellow"

    active = ", ".join(

        get_timeframe_label(tf)

        for tf in get_active_timeframes()
    )

    return f"""

        <section class="panel auto-panel">

            <div class="heading">

                <strong>
                    자동 시장가 매수
                    · {active}봉
                </strong>

                <span class="{'up' if on else 'down'}">

                    {"● ON" if on else "● OFF"}

                </span>

            </div>

            <div class="ws-status">

                <span class="{ws_css}">

                    ● WebSocket {ws_text}

                </span>

                <span>

                    감시 준비 {ready}/{TOP_N}

                </span>

            </div>

            <div class="auto-grid">

                <div>

                    <span>손절률</span>

                    <strong class="down">
                        {AUTO_BUY_STOP_LOSS}%
                    </strong>

                </div>

                <div>

                    <span>전송중</span>

                    <strong class="yellow">
                        {count("sending")}건
                    </strong>

                </div>

                <div>

                    <span>매수완료</span>

                    <strong class="up">
                        {count("sent")}건
                    </strong>

                </div>

            </div>

            <div class="actions">

                <button
                    class="green"
                    onclick="toggleAuto(1)"
                    {"disabled" if on else ""}
                >
                    자동매수 ON
                </button>

                <button
                    class="red"
                    onclick="toggleAuto(0)"
                    {"" if on else "disabled"}
                >
                    자동매수 OFF
                </button>

            </div>

            <div class="note">

                {get_auto_buy_ema_text()}
                실시간 돌파 · 종가 대기 없음

            </div>

            <div class="note">

                돌파 대기 {pending_count}건
                · 미전송 {count("failed")}건
                · 기존 매수 기록 중복 차단

            </div>

        </section>
    """


# =========================================================
# 매수 버튼
# =========================================================

def buy_button_attributes(
    market,
    timeframe,
    candle_start
):

    return (

        f'data-market="{esc(market)}" '

        f'data-timeframe="{esc(timeframe)}" '

        f'data-candle-start="'

        f'{esc(candle_time_key(candle_start))}"'
    )


def common_buy_buttons_html(

    market,

    timeframe,

    analysis,

    reservation_states

):

    candles = analysis.get(
        "last_three_patterns"
    ) or []

    if not candles:
        return ""

    start = get_candle_start(

        datetime.now(KST),

        timeframe
    )

    end = start + timedelta(

        minutes=TIMEFRAME_MINUTES[timeframe]
    )

    start_key = candle_time_key(
        start
    )

    reservation = reservation_states.get(

        (

            market,

            timeframe,

            start_key
        ),

        {}
    )

    status = reservation.get("status")

    current_candle = next(

        (

            candle

            for candle in reversed(candles)

            if candle["start"] == start
        ),

        None
    )

    available = (

        USE_BUY_WEBHOOK == "Y"

        and USE_UPBIT == "Y"

        and bool(ORDER_DASHBOARD_PASSWORD)
    )

    reserve_allowed = (

        available

        and current_candle is not None

        and status in (None, "cancelled")
    )

    reserve_labels = {

        "pending": "예약완료",

        "sending": "전송중",

        "sent": "매수완료",

        "unknown": "처리중단",

        "interrupted": "처리중단",

        "failed": "매수미전송"
    }

    reserve_text = reserve_labels.get(

        status,

        "예약매수"
    )

    attributes = buy_button_attributes(

        market,

        timeframe,

        start
    )

    numbers = "".join(

        f"""

        <button
            class="stop"
            data-stop="{n}"
            {"" if available else "disabled"}
        >
            {n}
        </button>

        """

        for n in STOP_LOSS_OPTIONS
    )

    if current_candle is None:

        note = "현재 진행 캔들 조회 대기"

    elif status == "pending":

        note = (

            f"예약대기 · 손절 "

            f"{fmt_stop_loss(reservation.get('stop_loss'))}"

            f" · {end.strftime('%m/%d %H:%M')}"
        )

    else:

        note = (

            f"예약마감 {end.strftime('%m/%d %H:%M')} KST"
        )

    return f"""

        <div class="buy-panel" data-selected="">

            <div class="heading">

                <strong>손절률 %</strong>

                <span class="yellow selected-text">
                    미선택
                </span>

            </div>

            <div class="stops">

                {numbers}

            </div>

            <div class="actions">

                <button
                    class="green order"
                    data-action="market"
                    data-available="{int(available)}"
                    {attributes}
                    disabled
                >
                    시장가 매수
                </button>

                <button
                    class="blue order"
                    data-action="reserve"
                    data-available="{int(reserve_allowed)}"
                    {attributes}
                    disabled
                >
                    {reserve_text}
                </button>

            </div>

            <div class="note">

                {esc(note)}

            </div>

        </div>
    """


# =========================================================
# 매수 기록 화면
# =========================================================

def market_buy_section(records):

    if not records:
        return ""

    labels = {

        "preparing": "매수준비중",

        "sending": "매수전송중",

        "sent": "매수완료",

        "unknown": "처리중단",

        "interrupted": "처리중단",

        "failed": "매수미전송"
    }

    boxes = []

    for row in records:

        market = row["market"]

        timeframe = row["timeframe"]

        status = row["status"]

        start = datetime.fromisoformat(
            row["candle_start"]
        )

        mode = row.get(
            "stop_loss_mode"
        )

        source = (

            "자동"

            if mode == "auto"

            else "수동"
        )

        stop = (

            row.get("stop_loss")

            if row.get("stop_loss_ready", 1)

            else None
        )

        stop_label = (

            "손절"

            if mode in ("manual", "auto")

            else "변동률"
        )

        attributes = buy_button_attributes(

            market,

            timeframe,

            start
        )

        css = (

            "up"

            if status == "sent"

            else "down"

            if status == "failed"

            else "yellow"
        )

        delete_html = ""

        if status in ("sent", "failed"):

            delete_html = f"""

                <button
                    class="red small order"
                    data-action="delete_market"
                    data-request-id="{esc(row["request_id"])}"
                    {attributes}
                >
                    삭제
                </button>
            """

        error = ""

        if (

            status == "failed"

            and row.get("error_message")

        ):

            error = (

                '<div class="down">'

                + esc(row["error_message"])

                + '</div>'
            )

        boxes.append(f"""

            <div class="history">

                <div>

                    <strong>

                        {esc(market.replace("KRW-", ""))}

                    </strong>

                    <span class="badge">

                        {source}

                    </span>

                    {get_timeframe_label(timeframe)}

                    <span class="yellow">

                        {stop_label} {fmt_stop_loss(stop)}

                    </span>

                    <div class="muted">

                        캔들 {start.strftime("%m/%d %H:%M")}

                    </div>

                    <div class="muted">

                        요청 {esc(row["created_at"])}

                    </div>

                    <div class="muted">

                        처리 {esc(row["updated_at"])}

                    </div>

                    {error}

                </div>

                <div>

                    <span class="{css}">

                        {esc(labels.get(status, status))}

                    </span>

                    {delete_html}

                </div>

            </div>
        """)

    completed = sum(

        row["status"] == "sent"

        for row in records
    )

    automatic = sum(

        row.get("stop_loss_mode") == "auto"

        for row in records
    )

    return f"""

        <section class="panel">

            <div class="heading">

                <strong>시장가 매수</strong>

                <span class="muted">

                    전체 {len(records)}
                    · 자동 {automatic}
                    · 완료 {completed}

                </span>

            </div>

            {''.join(boxes)}

        </section>
    """


# =========================================================
# 예약매수 관리 화면
# =========================================================

def reservation_section(states):

    rows = [

        row

        for row in states.values()

        if row["status"] not in ("cancelled",)

        and not row.get("hidden", 0)
    ]

    if not rows:
        return ""

    active = sorted(

        [

            row for row in rows

            if row["status"] != "sent"
        ],

        key=lambda row: row["candle_end"]
    )

    completed = sorted(

        [

            row for row in rows

            if row["status"] == "sent"
        ],

        key=lambda row: row["updated_at"],

        reverse=True
    )

    labels = {

        "pending": "예약대기",

        "sending": "전송중",

        "sent": "예약매수완료",

        "failed": "매수미전송",

        "unknown": "처리중단",

        "interrupted": "처리중단"
    }

    boxes = []

    for row in active + completed:

        market = row["market"]

        timeframe = row["timeframe"]

        status = row["status"]

        start = datetime.fromisoformat(
            row["candle_start"]
        )

        end = datetime.fromisoformat(
            row["candle_end"]
        )

        attributes = buy_button_attributes(

            market,

            timeframe,

            start
        )

        action = ""

        if status == "pending":

            action = f"""

                <button
                    class="red small order"
                    data-action="cancel"
                    {attributes}
                >
                    예약취소
                </button>
            """

        elif status in ("sent", "failed"):

            action = f"""

                <button
                    class="red small order"
                    data-action="delete_reservation"
                    {attributes}
                >
                    삭제
                </button>
            """

        stop = row.get("stop_loss")

        stop_text = (

            f"손절 {fmt_stop_loss(stop)}"

            if stop is not None

            else "기존 종가 변동률 방식"
        )

        source = (

            "자동"

            if row.get("source") == "auto"

            else "수동"
        )

        error = (

            esc(row.get("error_message") or "")

            if status in ("pending", "failed")

            else ""
        )

        boxes.append(f"""

            <div class="history">

                <div>

                    <strong>

                        {esc(market.replace("KRW-", ""))}

                    </strong>

                    <span class="badge">

                        {source}

                    </span>

                    {get_timeframe_label(timeframe)}

                    <span class="yellow">

                        {stop_text}

                    </span>

                    <div class="muted">

                        {start.strftime("%m/%d %H:%M")}

                        ~

                        {end.strftime("%m/%d %H:%M")}

                    </div>

                    <div class="muted">

                        {esc(row["updated_at"])}

                    </div>

                    <div class="down">

                        {error}

                    </div>

                </div>

                <div>

                    {esc(labels.get(status, status))}

                    {action}

                </div>

            </div>
        """)

    pending_count = sum(

        row["status"] == "pending"

        for row in rows
    )

    return f"""

        <section class="panel">

            <div class="heading">

                <strong>예약매수</strong>

                <span class="muted">

                    대기 {pending_count}
                    · 완료 {len(completed)}

                </span>

            </div>

            {''.join(boxes)}

        </section>
    """


# =========================================================
# SIGNAL 체크리스트
# =========================================================

def signal_checklist_html(
    row,
    timeframe,
    analysis
):

    if SHOW_SIGNAL_CHECKLIST != "Y":
        return ""

    checks = get_signal_condition_checks(

        row,

        analysis
    )

    boxes = []

    for key, label, use in get_signal_conditions():

        if use != "Y":
            continue

        if (

            key == "ema_alignment_count"

            and USE_SIGNAL_EMA_ALIGNMENT_COUNT_CHECKLIST != "Y"

        ):

            continue

        value = checks.get(key)

        if value is True:

            css = "up"

            status = "✓ 통과"

        elif value is False:

            css = "down"

            status = "✕ 미통과"

        else:

            css = "zero"

            status = "확인불가"

        boxes.append(f"""

            <div class="heading">

                <span>{esc(label)}</span>

                <span class="{css}">

                    {status}

                </span>

            </div>
        """)

    return (

        '<div class="checklist">'

        + "".join(boxes)

        + "</div>"
    )


# =========================================================
# 코인 카드
# =========================================================

def coin_card(

    row,

    signal=False,

    reservation_states=None

):

    if reservation_states is None:
        reservation_states = {}

    market = row["market"]

    timeframes = (

        row.get("signal_timeframes", [])

        if signal

        else get_active_timeframes()
    )

    badges = []

    for status in row.get(
        "market_status",
        []
    ):

        css = (

            "down"

            if status == "유의"

            else "yellow"
        )

        badges.append(

            f'<span class="badge {css}">'

            f'{esc(status)}</span>'
        )

    if "4h" in row.get(
        "signal_timeframes",
        []
    ):

        badges.append(

            '<span class="badge up">4시간 통과</span>'
        )

    sections = []

    for timeframe in timeframes:

        analysis = row.get(

            "timeframe_analyses",

            {}

        ).get(timeframe)

        if not analysis:
            continue

        passed = (

            timeframe in row.get(
                "signal_timeframes",
                []
            )
        )

        sections.append(f"""

            <div class="sub-title">

                <strong>

                    {get_timeframe_label(timeframe)}봉

                </strong>

                <span class="{'up' if passed else 'zero'}">

                    SIGNAL {"통과" if passed else "미통과"}

                </span>

                {alignment_badge(analysis)}

                <span class="muted">

                    최근 {DISPLAY_CANDLE_COUNT}봉

                </span>

            </div>

            {signal_checklist_html(
                row,
                timeframe,
                analysis
            )}

            {last_three_pattern_html(analysis)}

            {common_buy_buttons_html(
                market,
                timeframe,
                analysis,
                reservation_states
            )}

        """)

    return f"""

        <article class="coin">

            <div class="coin-head">

                <span class="yellow">

                    #{row["volume_rank"]}

                </span>

                <strong>

                    {esc(row["name"])}

                </strong>

                <span>

                    {fmt_price(row["current_price"])}

                </span>

                {fmt_change(row.get("daily_change"))}

                {''.join(badges)}

            </div>

            {volume_grid_html(row)}

            {''.join(sections)}

        </article>
    """


# =========================================================
# SIGNAL / TOP 영역
# =========================================================

def signal_section(states):

    conditions = "".join(

        f'<span class="badge">{esc(label)}</span>'

        for _, label, use in get_signal_conditions()

        if use == "Y"
    )

    cards = "".join(

        coin_card(

            row,

            signal=True,

            reservation_states=states
        )

        for row in latest_signal_data
    )

    if not cards:

        cards = (

            '<div class="empty">'

            '현재 SIGNAL 종목 없음'

            '</div>'
        )

    return f"""

        <section class="panel">

            <div class="heading">

                <strong class="up">

                    ● SIGNAL {len(latest_signal_data)}

                </strong>

                <span class="muted">

                    TOP {TOP_N}

                </span>

            </div>

            <div class="conditions">

                {conditions}

            </div>

            {cards}

        </section>
    """


def ranking_section(states):

    cards = "".join(

        coin_card(

            row,

            reservation_states=states
        )

        for row in latest_upbit_data
    )

    if not cards:

        cards = (

            '<div class="empty">'

            '거래대금 데이터 조회 대기'

            '</div>'
        )

    return f"""

        <section class="panel">

            <div class="heading">

                <strong class="yellow">

                    RANKING TOP {TOP_N}

                </strong>

                <span class="muted">

                    24시간 거래대금 순

                </span>

            </div>

            {cards}

        </section>
    """


# =========================================================
# 모바일 대시보드 CSS
# =========================================================

CSS = """

:root {
    color-scheme:dark;
    --bg:#080e17;
    --panel:#111c28;
    --panel2:#182536;
    --panel3:#0b1420;
    --line:#29394b;
    --text:#edf2f7;
    --muted:#94a3b8;
    --green:#35d6a0;
    --red:#ff7485;
    --yellow:#e8c56e;
}

* {
    box-sizing:border-box;
}

body {
    max-width:1000px;
    margin:0 auto;
    padding:6px;
    background:var(--bg);
    color:var(--text);
    font-family:Arial,"Malgun Gothic",sans-serif;
    font-size:11px;
    line-height:1.35;
}

button {
    font-family:inherit;
    font-weight:900;
    color:white;
    border-radius:5px;
    cursor:pointer;
    touch-action:manipulation;
}

button:disabled {
    opacity:.4;
    cursor:default;
}

button:active:not(:disabled) {
    filter:brightness(1.25);
}

.up {
    color:var(--green)!important;
    font-weight:900;
}

.down {
    color:var(--red)!important;
    font-weight:900;
}

.yellow {
    color:var(--yellow)!important;
    font-weight:900;
}

.zero,.muted,.note {
    color:var(--muted);
}

.muted,.note {
    font-size:9px;
}

.note {
    margin-top:4px;
    text-align:right;
}

header {
    display:flex;
    justify-content:space-between;
    align-items:center;
    padding:6px 2px;
    margin-bottom:6px;
    border-bottom:1px solid var(--line);
}

header strong {
    font-size:15px;
    letter-spacing:-.5px;
}

.panel {
    padding:6px;
    margin-bottom:6px;
    border:1px solid var(--line);
    border-radius:7px;
    background:var(--panel);
    overflow:hidden;
}

.heading,.ws-status {
    display:flex;
    justify-content:space-between;
    align-items:center;
    gap:5px;
    padding:4px 2px;
}

.heading strong {
    font-size:12px;
}

.ws-status {
    color:var(--muted);
    font-size:10px;
}

.badge {
    display:inline-block;
    white-space:nowrap;
    border:1px solid #34495e;
    background:#1b2b3d;
    padding:2px 4px;
    border-radius:4px;
    font-size:9px;
}

.btc {
    background:linear-gradient(
        135deg,
        #182738,
        #101a27
    );
}

.btc-price {
    display:flex;
    justify-content:space-between;
    align-items:center;
    font-size:23px;
    font-weight:900;
    padding:4px;
}

.btc-price span {
    font-size:13px;
}

.auto-panel {
    border-color:#28644f;
}

.volume-grid,.auto-grid {
    display:grid;
    grid-template-columns:repeat(3,minmax(0,1fr));
    background:var(--panel3);
    border:1px solid var(--line);
    border-radius:5px;
    overflow:hidden;
    margin:4px 0;
}

.volume-grid>div,.auto-grid>div {
    display:flex;
    flex-direction:column;
    justify-content:center;
    align-items:center;
    gap:3px;
    min-height:36px;
    padding:3px;
}

.volume-grid>div+div,.auto-grid>div+div {
    border-left:1px solid var(--line);
}

.volume-grid span,.auto-grid span {
    color:var(--muted);
    font-size:9px;
}

.volume-grid strong {
    font-size:12px;
}

.auto-grid strong {
    font-size:15px;
}

.actions {
    display:grid;
    grid-template-columns:1fr 1fr;
    gap:5px;
    margin-top:5px;
}

.actions button {
    min-height:35px;
    font-size:12px;
}

.green {
    background:#168653;
    border:1px solid #35d6a0;
}

.red {
    background:#a83242;
    border:1px solid #ff7485;
}

.blue {
    background:#215da4;
    border:1px solid #60a5fa;
}

.coin {
    margin-top:6px;
    background:var(--panel3);
    border:1px solid var(--line);
    border-radius:6px;
    padding:5px;
}

.coin-head {
    display:flex;
    align-items:center;
    flex-wrap:wrap;
    gap:5px;
    font-size:12px;
    background:var(--panel2);
    padding:6px;
    border-radius:4px;
}

.coin-head strong {
    font-size:14px;
}

.sub-title {
    display:flex;
    align-items:center;
    flex-wrap:wrap;
    gap:5px;
    padding:5px 1px;
    font-size:10px;
}

.sub-title .muted {
    margin-left:auto;
}

.candles {
    display:grid;
    gap:3px;
    width:100%;
}

.candle {
    display:flex;
    flex-direction:column;
    align-items:center;
    justify-content:space-between;
    min-width:0;
    height:112px;
    padding:3px 1px;
    background:#142131;
    border:1px solid #304052;
    border-radius:5px;
    overflow:hidden;
    white-space:nowrap;
    text-align:center;
    font-weight:800;
    font-size:8px;
}

.tiny {
    font-size:7px;
}

.mini-candle {
    position:relative;
    width:10px;
    height:27px;
    flex:0 0 27px;
    transform:scale(.8);
}

.wick {
    position:absolute;
    top:0;
    left:50%;
    width:1px;
    height:27px;
    background:#aab6c1;
}

.body {
    position:absolute;
    left:1px;
    width:8px;
    min-height:1px;
    border-radius:1px;
}

.rsi {
    width:100%;
    text-align:center;
    background:#1b2935;
    border-radius:3px;
    padding:2px 0;
}

.golden {
    background:#174c3b;
    border:1px solid var(--green);
}

.death {
    background:#4b2633;
    border:1px solid var(--red);
}

.rsi-golden {
    background:rgba(255,215,0,.3);
    border:1px solid #ffd700;
}

.rsi-death {
    background:rgba(255,45,65,.3);
    border:1px solid #ff4055;
}

.buy-panel {
    margin-top:6px;
    padding-top:4px;
    border-top:1px solid var(--line);
}

.stops {
    display:grid;
    grid-template-columns:repeat(10,minmax(0,1fr));
    gap:3px;
}

.stop {
    min-width:0;
    min-height:32px;
    padding:0;
    font-size:12px;
    background:#253447;
    border:1px solid #3c4e62;
}

.stop.selected {
    color:#17130a;
    background:var(--yellow);
    border-color:#ffdf8a;
}

.history {
    display:flex;
    justify-content:space-between;
    align-items:center;
    gap:5px;
    padding:6px 2px;
    border-top:1px solid var(--line);
}

.history strong {
    font-size:13px;
}

.small {
    min-height:27px;
    font-size:10px;
    margin-left:3px;
}

.conditions {
    display:flex;
    gap:4px;
    overflow-x:auto;
    padding:3px 0;
    scrollbar-width:none;
}

.checklist {
    background:#142131;
    padding:4px;
    border-radius:4px;
    margin:4px 0;
}

.empty {
    text-align:center;
    padding:18px;
    color:var(--muted);
}

footer {
    color:var(--muted);
    font-size:9px;
    text-align:center;
    padding:8px 0;
}

@media(max-width:600px) {

    body {
        font-size:10px;
        padding:5px;
    }

    .panel {
        padding:5px;
    }

    header strong {
        font-size:14px;
    }

    .btc-price {
        font-size:21px;
    }

    .candles {
        gap:2px;
    }

    .candle {
        height:106px;
        font-size:7px;
    }

    .tiny {
        font-size:6px;
    }

    .coin-head {
        font-size:11px;
    }

    .coin-head strong {
        font-size:13px;
    }

    .volume-grid strong {
        font-size:11px;
    }

    .actions button {
        font-size:11px;
    }

    .stop {
        font-size:11px;
    }
}

@media(max-width:380px) {

    body {
        padding:4px;
    }

    .candle {
        height:103px;
        font-size:6px;
    }

    .stops {
        gap:2px;
    }

    .badge {
        font-size:8px;
    }

    .muted,.note {
        font-size:8px;
    }
}

"""


# =========================================================
# 매수 버튼 JavaScript
# =========================================================

BUY_SCRIPT = r"""

let orderProcessing = false;


async function postOrderAction(url, payload) {

    const response = await fetch(url, {

        method: "POST",

        credentials: "same-origin",

        headers: {

            "Content-Type": "application/json",

            "X-Order-Action": "1"
        },

        body: JSON.stringify(payload)
    });

    let result;

    try {

        result = await response.json();

    } catch (error) {

        throw new Error(

            "처리 결과 확인 실패. 매수 기록을 먼저 확인하세요."
        );
    }

    if (!response.ok) {

        throw new Error(

            typeof result.detail === "string"

                ? result.detail

                : "처리 요청 오류"
        );
    }

    return result;
}


// ========================================================
// 실시간 자동매수 ON / OFF
// ========================================================

async function toggleAuto(enabled) {

    if (orderProcessing) {
        return;
    }

    if (enabled === 1) {

        const message =

            "실시간 자동 시장가 매수를 시작하시겠습니까?\n\n"

            + "감시 방식: 업비트 WebSocket 실시간 체결\n"

            + "감시 종목: 거래대금 TOP __TOP_N__\n"

            + "EMA: __AUTO_EMA_PAIRS__\n"

            + "손절률: __AUTO_STOP__%\n\n"

            + "직전 확정봉 미정배열 필수\n"

            + "현재 진행봉 신규 상향 돌파 시 매수\n"

            + "기존 SIGNAL 조건 동시 충족\n"

            + "종가 마감 대기 없음\n"

            + "대시보드 갱신 대기 없음\n"

            + "최초 감시 기존 정배열 매수 금지\n"

            + "재연결 기존 정배열 매수 금지\n"

            + "유의종목 매수 금지\n"

            + "시장경보 매수 허용\n"

            + "기존 시장가 매수 기록 중복 차단\n"

            + "동일 캔들 중복 자동매수 금지\n"

            + "주문 직전 재하락 시 매수 취소\n\n"

            + "서버 재시작 후에도 ON 상태가 유지됩니다.";

        if (!window.confirm(message)) {
            return;
        }
    }

    orderProcessing = true;

    try {

        const result = await postOrderAction(

            "/auto_buy_toggle",

            {
                enabled: enabled
            }
        );

        window.alert(result.message);

    } catch (error) {

        window.alert(error.message);

    } finally {

        window.location.reload();
    }
}


// ========================================================
// 손절률 선택
// ========================================================

function selectStopLoss(panel, value) {

    panel.dataset.selected = String(value);

    panel.querySelectorAll(

        "button.stop"

    ).forEach(function(button) {

        const selected = (

            Number(button.dataset.stop) === value
        );

        button.classList.toggle(

            "selected",

            selected
        );

        button.setAttribute(

            "aria-pressed",

            String(selected)
        );
    });

    panel.querySelector(

        ".selected-text"

    ).textContent = value + "% 선택";

    panel.querySelectorAll(

        ".actions button.order"

    ).forEach(function(button) {

        button.disabled = (

            button.dataset.available !== "1"
        );
    });
}


// ========================================================
// 버튼 클릭 이벤트
// ========================================================

document.addEventListener(

    "click",

    async function(event) {

        if (orderProcessing) {
            return;
        }

        const stopButton = event.target.closest(

            "button.stop"
        );

        if (stopButton) {

            if (stopButton.disabled) {
                return;
            }

            const panel = stopButton.closest(

                ".buy-panel"
            );

            const value = Number(

                stopButton.dataset.stop
            );

            if (

                panel

                && Number.isInteger(value)

                && value >= 1

                && value <= 10

            ) {

                selectStopLoss(

                    panel,

                    value
                );
            }

            return;
        }

        const button = event.target.closest(

            "button.order"
        );

        if (!button || button.disabled) {
            return;
        }

        const action = button.dataset.action;

        const market = button.dataset.market;

        const timeframe = button.dataset.timeframe;

        const candleStart = button.dataset.candleStart;

        if (

            !action

            || !market

            || !timeframe

            || !candleStart

        ) {

            return;
        }

        let stopLoss = null;

        if (

            action === "market"

            || action === "reserve"

        ) {

            const panel = button.closest(

                ".buy-panel"
            );

            stopLoss = Number(

                panel

                    ? panel.dataset.selected

                    : 0
            );

            if (

                !Number.isInteger(stopLoss)

                || stopLoss < 1

                || stopLoss > 10

            ) {

                window.alert(

                    "손절률 1~10%를 선택하세요."
                );

                return;
            }

        } else {

            let message =

                market.replace("KRW-", "")

                + "\n"

                + candleStart.replace("T", " ").slice(0, 16)

                + "\n\n";

            if (action === "cancel") {

                message +=

                    "예약매수를 취소하시겠습니까?";

            } else if (action === "delete_market") {

                if (!button.dataset.requestId) {

                    window.alert(

                        "매수 기록 식별자가 없습니다."
                    );

                    return;
                }

                message +=

                    "시장가 매수 기록을 삭제하시겠습니까?\n\n"

                    + "실제 주문에는 영향을 주지 않습니다.\n"

                    + "기존 매수 기록이 모두 삭제되면 "

                    + "이후 신규 돌파에서 자동매수할 수 있습니다.";

            } else if (

                action === "delete_reservation"

            ) {

                message +=

                    "예약매수 기록을 삭제하시겠습니까?\n"

                    + "실제 주문에는 영향을 주지 않습니다.";

            } else {

                return;
            }

            if (!window.confirm(message)) {

                return;
            }
        }

        orderProcessing = true;

        button.disabled = true;

        button.textContent = "처리중";

        try {

            let requestId;

            if (action === "delete_market") {

                requestId = button.dataset.requestId;

            } else {

                requestId =

                    window.crypto

                    && typeof window.crypto.randomUUID === "function"

                    ? window.crypto.randomUUID()

                    : String(Date.now())

                        + "-"

                        + Math.random().toString(36).slice(2);
            }

            const result = await postOrderAction(

                "/buy_action",

                {

                    action: action,

                    market: market,

                    timeframe: timeframe,

                    candle_start: candleStart,

                    request_id: requestId,

                    stop_loss: stopLoss
                }
            );

            let message = (

                result.message

                || "처리 완료"
            );

            if (result.stop_loss !== undefined) {

                message +=

                    "\n손절률: "

                    + result.stop_loss

                    + "%";
            }

            if (result.candle_end !== undefined) {

                message +=

                    "\n예약 마감: "

                    + result.candle_end

                        .replace("T", " ")

                        .slice(0, 16);
            }

            if (result.completed_at !== undefined) {

                message +=

                    "\n처리 시간: "

                    + result.completed_at;
            }

            window.alert(message);

        } catch (error) {

            window.alert(

                error.message

                || "매수 기록을 확인하세요."
            );

        } finally {

            window.location.reload();
        }
    }
);


// ========================================================
// 대시보드 자동 새로고침
// 실시간 자동매수와 별개
// ========================================================

setInterval(function() {

    if (!orderProcessing) {

        window.location.reload();
    }

}, 60000);

"""

BUY_SCRIPT = BUY_SCRIPT.replace(

    "__AUTO_STOP__",

    str(AUTO_BUY_STOP_LOSS)

).replace(

    "__AUTO_EMA_PAIRS__",

    get_auto_buy_ema_text()

).replace(

    "__TOP_N__",

    str(TOP_N)
)


# =========================================================
# DASHBOARD
# =========================================================

@app.get(
    "/",
    response_class=HTMLResponse
)
def dashboard(

    credentials: HTTPBasicCredentials = Depends(
        security
    )

):

    check_order_auth(credentials)

    reservation_states = get_reservation_states()

    market_buy_records = get_market_buy_records()

    content = ""

    if USE_OKX == "Y":

        content += btc_html()

    if USE_UPBIT == "Y":

        content += auto_buy_panel(
            market_buy_records
        )

        content += market_buy_section(
            market_buy_records
        )

        content += reservation_section(
            reservation_states
        )

        content += signal_section(
            reservation_states
        )

        if SHOW_TOP_LIST == "Y":

            content += ranking_section(
                reservation_states
            )

    timeframes = ", ".join(

        get_timeframe_label(tf)

        for tf in get_active_timeframes()
    )

    ready = latest_upbit_update_time != "-"

    return f"""

    <!doctype html>

    <html lang="ko">

    <head>

        <meta charset="utf-8">

        <meta
            name="viewport"
            content="width=device-width, initial-scale=1"
        >

        <title>
            TRADING SIGNAL CENTER
        </title>

        <style>

            {CSS}

        </style>

    </head>

    <body>

        <header>

            <div>

                <strong>

                    TRADING SIGNAL CENTER

                </strong>

                <div class="muted">

                    UPBIT · OKX
                    · {timeframes}
                    · TOP {TOP_N}

                </div>

            </div>

            <div style="text-align:right">

                <div class="{'up' if ready else 'yellow'}">

                    {"● UPDATED" if ready else "● WAITING"}

                </div>

                <div class="muted">

                    {esc(latest_upbit_update_time)}

                </div>

            </div>

        </header>

        {content}

        <footer>

            KST · 화면 60초 새로고침

            <br>

            자동매수 WebSocket 실시간 독립 감시

            <br>

            매수완료는 웹훅 전송 시도 기준
            · 실제 체결 확인 아님

        </footer>

        <script>

            {BUY_SCRIPT}

        </script>

    </body>

    </html>

    """


# =========================================================
# 스케줄러
# =========================================================

def scheduler():

    while True:

        try:

            schedule.run_pending()

        except Exception:

            log.exception(
                "스케줄러 오류"
            )

        time.sleep(1)


# =========================================================
# STARTUP
# =========================================================

@app.on_event("startup")
def startup():

    init_order_db()

    validate_stop_loss(
        AUTO_BUY_STOP_LOSS
    )

    if not get_active_timeframes():

        raise RuntimeError(
            "사용할 시간봉이 없습니다."
        )

    for fast, slow in get_ema_pairs():

        if fast < 1 or fast >= slow:

            raise RuntimeError(
                "EMA 크로스 설정 오류"
            )

    log.info(
        "========================================"
    )

    log.info(
        "TRADING SIGNAL CENTER 시작"
    )

    log.info(

        "거래대금 TOP%s",

        TOP_N
    )

    log.info(

        "사용 시간봉 | %s",

        get_active_timeframes()
    )

    log.info(

        "EMA 크로스 | %s",

        get_auto_buy_ema_text()
    )

    log.info(

        "EMA 배열 | %s",

        get_ema_condition_text()
    )

    log.info(

        "EMA 카운팅 | %s~%s",

        ALIGNMENT_SIGNAL_MIN_CANDLES,

        ALIGNMENT_SIGNAL_MAX_CANDLES
    )

    log.info(

        "SIGNAL 조건 | %s",

        " AND ".join(

            label

            for _, label, use in get_signal_conditions()

            if use == "Y"
        )
    )

    log.info(

        "자동매수 상태 | %s",

        "ON" if enabled else "OFF"
    )

    log.info(

        "자동매수 손절률 | %s%%",

        AUTO_BUY_STOP_LOSS
    )

    log.info(
        "실시간 WebSocket 체결 감시"
    )

    log.info(
        "거래대금 순위 독립 갱신"
    )

    log.info(
        "직전 확정봉 EMA 기준값 사전 계산"
    )

    log.info(
        "실시간 신규 골든크로스 감지"
    )

    log.info(
        "대시보드 업데이트 대기 없음"
    )

    log.info(
        "종가 마감 대기 없음"
    )

    log.info(
        "최초 검색 기존 정배열 매수 차단"
    )

    log.info(
        "TOP 신규 진입 기존 정배열 매수 차단"
    )

    log.info(
        "재연결 기존 정배열 매수 차단"
    )

    log.info(
        "직전 확정봉 정배열 재돌파 차단"
    )

    log.info(
        "유의종목 매수 제외"
    )

    log.info(
        "시장경보 종목 매수 허용"
    )

    log.info(
        "기존 시장가 매수 기록 중복 차단"
    )

    log.info(
        "동일 캔들 중복 자동매수 차단"
    )

    log.info(
        "주문 직전 실시간 재하락 확인"
    )

    log.info(

        "최대 신호 지연 허용 | %s초",

        MAX_DELAY
    )

    log.info(
        "웹훅 자동 재전송 없음"
    )

    log.info(
        "매수완료는 웹훅 전송 시도 기준"
    )

    log.info(
        "4시간봉 KST 01, 05, 09, 13, 17, 21시"
    )

    log.info(
        "========================================"
    )

    if not ORDER_DASHBOARD_PASSWORD:

        log.warning(

            "ORDER_DASHBOARD_PASSWORD 미설정 "
            "대시보드 로그인 및 매수 기능 비활성화"
        )

    # =====================================================
    # 1. 거래대금 TOP 순위 갱신
    # =====================================================

    if USE_UPBIT == "Y":

        threading.Thread(

            target=refresh_rank,

            daemon=True,

            name="rank-worker"

        ).start()

        # =================================================
        # 2. 직전 확정봉 EMA 사전 계산
        # =================================================

        threading.Thread(

            target=seed_worker,

            daemon=True,

            name="ema-seed-worker"

        ).start()

        # =================================================
        # 3. WebSocket 실시간 체결 감시
        # =================================================

        threading.Thread(

            target=stream_worker,

            daemon=True,

            name="websocket-worker"

        ).start()

        # =================================================
        # 4. 실시간 자동매수 주문 처리
        # =================================================

        threading.Thread(

            target=order_worker,

            daemon=True,

            name="auto-buy-worker"

        ).start()

        # =================================================
        # 5. 수동 예약매수 감시
        # =================================================

        threading.Thread(

            target=reservation_worker,

            daemon=True,

            name="reservation-worker"

        ).start()

    # =====================================================
    # 6. 최초 대시보드 업데이트
    # =====================================================

    threading.Thread(

        target=update_dashboard,

        daemon=True,

        name="dashboard-worker"

    ).start()

    # =====================================================
    # 7. 대시보드 주기적 업데이트
    # =====================================================

    schedule.every(

        UPDATE_MINUTES

    ).minutes.do(

        update_dashboard
    )

    threading.Thread(

        target=scheduler,

        daemon=True,

        name="scheduler-worker"

    ).start()


# =========================================================
# 실행
# =========================================================

if __name__ == "__main__":

    uvicorn.run(

        app,

        host="0.0.0.0",

        port=8000,

        workers=1
    )
