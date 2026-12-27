from fastapi import FastAPI, HTTPException, Depends, Header
from fastapi.responses import HTMLResponse
from fastapi.security import HTTPBasic, HTTPBasicCredentials
from pydantic import BaseModel, StrictInt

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

TOP_N = 10
SHOW_TOP_LIST = "Y"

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

# SIGNAL EMA 크로스 설정 공통 사용
# 직전 확정 캔들 EMA 미정배열 필수
# 현재 진행 캔들 신규 골든크로스 발생 시 매수
# 직전 확정봉 정배열 상태에서 재돌파 매수 금지
# 최초 검색 시 기존 정배열 매수 금지
# 기존 SIGNAL 조건 동시 충족 필요
# 동시 발생 시 거래대금 높은 순서로 매수
# 유의종목 자동매수 제외
# 동일 캔들 중복 자동매수 방지
# 동일 종목 시장가 매수 기록 존재 시 자동매수 차단
# 매수완료 기록 삭제 후 신규 골든크로스 매수 허용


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
    "0614"
)

security = HTTPBasic(auto_error=False)


# =========================================================
# 시간봉별 사용 설정
# =========================================================

USE_TIMEFRAME_15M = "Y"
USE_TIMEFRAME_1H = "N"
USE_TIMEFRAME_4H = "N"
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

EMA_FAST_PERIOD = 10
EMA_MIDDLE_PERIOD = 20
EMA_SLOW_PERIOD = 50
EMA_LONG_PERIOD = 200

USE_EMA_5 = "Y"
USE_EMA_10 = "Y"
USE_EMA_20 = "Y"
USE_EMA_50 = "Y"

USE_EMA_BULLISH_ALIGNMENT = "Y"
USE_EMA_BEARISH_ALIGNMENT = "N"


# =========================================================
# EMA 정배열 / 역배열 카운팅
# =========================================================

ALIGNMENT_SIGNAL_MIN_CANDLES = 20
ALIGNMENT_SIGNAL_MAX_CANDLES = 200


# =========================================================
# EMA 크로스 설정
# SIGNAL / 자동 시장가 매수 공통
# =========================================================

EMA_CROSS_FAST_PERIODS = [1]
EMA_CROSS_SLOW_PERIODS = [20]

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
# 전역 데이터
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
# 자동매수 EMA 감시 상태
# =========================================================

auto_buy_ema_states = {}
auto_buy_generation = 0

auto_buy_state_lock = threading.Lock()


# =========================================================
# Lock 및 캐시
# =========================================================

request_lock = threading.Lock()
update_lock = threading.Lock()
candle_cache_lock = threading.Lock()

last_request_time = 0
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

    with candle_cache_lock:
        if not df.empty:
            df = candle_cache.setdefault(
                key, df.copy(deep=True)
            )

    return df.copy(deep=True)


# =========================================================
# 공통 설정 함수
# =========================================================

def kst():
    return datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S")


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
    return TIMEFRAME_LABEL.get(timeframe, timeframe)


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
    return (
        " 또는 ".join(
            f"EMA{fast}/{slow}"
            for fast, slow in get_ema_pairs()
        )
        or "EMA 미설정"
    )


def get_ema_condition_text():
    enabled = [
        f"EMA{period}"
        for _, period, use in get_ema_settings()
        if use == "Y"
    ]

    if not enabled:
        return "EMA 배열 조건 사용 안 함"

    if len(enabled) == 1:
        return f"{enabled[0]} 단독 사용"

    conditions = []

    if USE_EMA_BULLISH_ALIGNMENT == "Y":
        conditions.append(
            " > ".join(enabled) + " 정배열"
        )

    if USE_EMA_BEARISH_ALIGNMENT == "Y":
        conditions.append(
            " < ".join(enabled) + " 역배열"
        )

    return (
        " 또는 ".join(conditions)
        or "EMA 배열 조건 사용 안 함"
    )


# =========================================================
# 캔들 시작 시간
# =========================================================

def get_candle_start(now, timeframe):
    now = now.astimezone(KST)

    minutes = TIMEFRAME_MINUTES.get(timeframe)

    if minutes is None:
        return None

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


# =========================================================
# API 요청
# =========================================================

def wait_request():
    global last_request_time

    with request_lock:
        gap = time.monotonic() - last_request_time

        if gap < REQUEST_INTERVAL:
            time.sleep(REQUEST_INTERVAL - gap)

        last_request_time = time.monotonic()


def retry(func, *args, **kwargs):
    for n in range(MAX_RETRIES):
        try:
            wait_request()

            r = func(*args, **kwargs)

            if (
                not hasattr(r, "status_code")
                or r.status_code == 200
            ):
                return r

            if r.status_code == 429:
                time.sleep(
                    min(RATE_LIMIT_WAIT * (n + 1), 60)
                )

            elif r.status_code >= 500:
                time.sleep(min(2 * (n + 1), 30))

            else:
                return r

        except Exception as e:
            log.warning(
                "API 오류 %s/%s: %s",
                n + 1, MAX_RETRIES, e
            )

            if n < MAX_RETRIES - 1:
                time.sleep(min(2 * (n + 1), 20))

    return None


def api_json(url, params=None):
    r = retry(
        requests.get,
        url,
        params=params,
        timeout=15
    )

    if r is None:
        return None

    try:
        return r.json()
    except Exception:
        return None


# =========================================================
# 공통 데이터 처리
# =========================================================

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


def number(value):
    try:
        return float(value) if pd.notna(value) else None
    except (TypeError, ValueError):
        return None


def empty_volume():
    return {
        "volume_today": None,
        "volume_prev_day": None,
        "volume_24h": None
    }


# =========================================================
# 매수 기능 인증
# =========================================================

def check_order_auth(credentials):
    if not ORDER_DASHBOARD_PASSWORD:
        raise HTTPException(
            status_code=503,
            detail="매수 기능 비밀번호가 설정되지 않았습니다."
        )

    if credentials is None:
        raise HTTPException(
            status_code=401,
            detail="로그인이 필요합니다.",
            headers={"WWW-Authenticate": "Basic"}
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
            headers={"WWW-Authenticate": "Basic"}
        )


def require_order_auth(
    credentials: HTTPBasicCredentials = Depends(security)
):
    check_order_auth(credentials)
    return True


# =========================================================
# SQLite DB 연결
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


# =========================================================
# SQLite DB 초기화
# =========================================================

def init_order_db():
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
            CREATE INDEX IF NOT EXISTS
            idx_buy_reservation_status
            ON buy_reservations (status, candle_end)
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
                id, enabled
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

        # 기존 예약매수 DB 호환

        reservation_columns = {
            row["name"]
            for row in conn.execute(
                "PRAGMA table_info(buy_reservations)"
            ).fetchall()
        }

        if "hidden" not in reservation_columns:
            conn.execute("""
                ALTER TABLE buy_reservations
                ADD COLUMN hidden INTEGER NOT NULL DEFAULT 0
            """)

        if "hidden_at" not in reservation_columns:
            conn.execute("""
                ALTER TABLE buy_reservations
                ADD COLUMN hidden_at TEXT
            """)

        if "stop_loss" not in reservation_columns:
            conn.execute("""
                ALTER TABLE buy_reservations
                ADD COLUMN stop_loss REAL
            """)

        if "source" not in reservation_columns:
            conn.execute("""
                ALTER TABLE buy_reservations
                ADD COLUMN source TEXT NOT NULL DEFAULT 'manual'
            """)

        # 기존 시장가 매수 DB 호환

        market_columns = {
            row["name"]
            for row in conn.execute(
                "PRAGMA table_info(market_buy_requests)"
            ).fetchall()
        }

        if "hidden" not in market_columns:
            conn.execute("""
                ALTER TABLE market_buy_requests
                ADD COLUMN hidden INTEGER NOT NULL DEFAULT 0
            """)

        if "hidden_at" not in market_columns:
            conn.execute("""
                ALTER TABLE market_buy_requests
                ADD COLUMN hidden_at TEXT
            """)

        if "stop_loss_ready" not in market_columns:
            conn.execute("""
                ALTER TABLE market_buy_requests
                ADD COLUMN stop_loss_ready
                INTEGER NOT NULL DEFAULT 1
            """)

        if "stop_loss_mode" not in market_columns:
            conn.execute("""
                ALTER TABLE market_buy_requests
                ADD COLUMN stop_loss_mode
                TEXT NOT NULL DEFAULT 'candle'
            """)

        # 기존 웹훅 응답 오류 기록 처리

        conn.execute("""
            UPDATE market_buy_requests
            SET status = 'sent', error_message = NULL
            WHERE status IN ('unknown', 'failed')
              AND stop_loss_ready = 1
              AND (
                  error_message LIKE '웹훅 HTTP 오류:%'
                  OR error_message = '웹훅 전송 결과 확인 필요'
              )
        """)

        conn.execute("""
            UPDATE buy_reservations
            SET status = 'sent', error_message = NULL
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

        # 서버 재시작 시 준비 중 주문 처리

        conn.execute("""
            UPDATE market_buy_requests
            SET status = 'failed',
                updated_at = ?,
                error_message = ?
            WHERE status = 'preparing'
        """, (
            kst(),
            "서버 재시작: 매수 준비 중 종료, 매수 미전송"
        ))

        # 전송 처리 중 재시작: 자동 재전송 금지

        conn.execute("""
            UPDATE buy_reservations
            SET status = 'interrupted',
                updated_at = ?,
                error_message = NULL
            WHERE status = 'sending'
        """, (kst(),))

        conn.execute("""
            UPDATE market_buy_requests
            SET status = 'interrupted',
                updated_at = ?,
                error_message = NULL
            WHERE status = 'sending'
        """, (kst(),))

        conn.execute("""
            UPDATE buy_reservations
            SET status = 'interrupted',
                error_message = NULL
            WHERE status = 'unknown'
              AND error_message LIKE '서버 재시작:%'
        """)

        conn.execute("""
            UPDATE market_buy_requests
            SET status = 'interrupted',
                error_message = NULL
            WHERE status = 'unknown'
              AND error_message LIKE '서버 재시작:%'
        """)

        # 기존 자동 예약대기만 취소

        cursor = conn.execute("""
            UPDATE buy_reservations
            SET status = 'cancelled',
                updated_at = ?,
                error_message = NULL
            WHERE source = 'auto'
              AND status = 'pending'
        """, (kst(),))

        if cursor.rowcount:
            log.info(
                "자동 시장가 매수 전환 | 기존 자동예약 취소=%s건",
                cursor.rowcount
            )

        conn.execute("""
            CREATE INDEX IF NOT EXISTS
            idx_auto_reservation_source
            ON buy_reservations (source, status)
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

        # 종목별 기존 매수 기록 중복 검사 인덱스

        conn.execute("""
            CREATE INDEX IF NOT EXISTS
            idx_market_buy_duplicate
            ON market_buy_requests (
                market,
                hidden,
                status
            )
        """)

    log.info(
        "매수 기록 DB 초기화 완료: %s",
        ORDER_DB_FILE
    )


# =========================================================
# 종목별 기존 매수 기록 검사
# =========================================================

def has_existing_market_buy(conn, market):
    """
    동일 종목의 삭제되지 않은 시장가 매수 기록 검사.

    수동 / 자동 시장가 매수 기록 모두 검사.
    시간봉 및 캔들 시간과 관계없이 종목 기준으로 검사.

    preparing   : 차단
    sending     : 차단
    sent        : 차단
    unknown     : 차단
    interrupted : 차단
    failed      : 허용

    hidden = 1인 삭제 기록은 제외.
    기존 동일 캔들 중복 방지 기능은 별도로 유지.
    """

    record = conn.execute("""
        SELECT request_id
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


# =========================================================
# 캔들 식별자
# =========================================================

def candle_time_key(value):
    if isinstance(value, str):
        value = datetime.fromisoformat(value)

    if value.tzinfo is None:
        raise ValueError("시간대 정보가 필요합니다.")

    return value.astimezone(KST).isoformat(
        timespec="seconds"
    )


def validate_candle_time(timeframe, candle_start):
    if timeframe not in TIMEFRAME_MINUTES:
        raise HTTPException(
            status_code=400,
            detail="지원하지 않는 시간봉입니다."
        )

    try:
        start = datetime.fromisoformat(candle_start)

        if start.tzinfo is None:
            raise ValueError("시간대 없음")

        start = start.astimezone(KST)

    except Exception:
        raise HTTPException(
            status_code=400,
            detail="잘못된 캔들 시간입니다."
        )

    if get_candle_start(start, timeframe) != start:
        raise HTTPException(
            status_code=400,
            detail="올바른 캔들 시작시간이 아닙니다."
        )

    if start > datetime.now(KST):
        raise HTTPException(
            status_code=400,
            detail="미래 캔들은 선택할 수 없습니다."
        )

    return start


def validate_stop_loss(stop_loss):
    if (
        type(stop_loss) is not int
        or stop_loss not in STOP_LOSS_OPTIONS
    ):
        raise HTTPException(
            status_code=400,
            detail="손절률 1~10% 중 하나를 선택하세요."
        )

    return stop_loss


# =========================================================
# 현재 대시보드 캔들 찾기
# =========================================================

def find_dashboard_candle(
    market,
    timeframe,
    candle_start
):
    start_key = candle_time_key(candle_start)

    for row in latest_upbit_data:

        if row.get("market") != market:
            continue

        analysis = row.get(
            "timeframe_analyses", {}
        ).get(timeframe)

        if not analysis:
            continue

        for candle in analysis.get(
            "last_three_patterns", []
        ):
            if candle_time_key(candle["start"]) == start_key:
                return candle

    return None


def validate_buy_market(market, timeframe):
    if timeframe not in get_active_timeframes():
        raise HTTPException(
            status_code=400,
            detail="현재 사용하지 않는 시간봉입니다."
        )

    for row in latest_upbit_data:
        if row.get("market") == market:

            analysis = row.get(
                "timeframe_analyses", {}
            ).get(timeframe, {})

            if analysis.get("last_three_patterns"):
                return row

    raise HTTPException(
        status_code=404,
        detail="현재 대시보드에서 종목을 찾을 수 없습니다."
    )


# =========================================================
# 매수용 정확한 캔들 조회
# =========================================================

def get_order_candle(market, timeframe, candle_start):
    start = candle_start.astimezone(KST)

    end = start + timedelta(
        minutes=TIMEFRAME_MINUTES[timeframe]
    )

    if timeframe == "1d":
        endpoint = "https://api.upbit.com/v1/candles/days"

    else:
        unit = TIMEFRAME_MINUTES[timeframe]

        endpoint = (
            f"https://api.upbit.com/v1/candles/minutes/{unit}"
        )

    for attempt in range(2):

        now = datetime.now(KST)

        params = {
            "market": market,
            "count": 1
        }

        if now >= end:
            params["to"] = end.astimezone(UTC).strftime(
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
            raise ValueError("캔들 데이터 없음")

        item = data[0]

        returned_start = datetime.strptime(
            item["candle_date_time_kst"],
            "%Y-%m-%dT%H:%M:%S"
        ).replace(tzinfo=KST)

        if returned_start != start:

            if attempt == 0 and datetime.now(KST) >= end:
                continue

            raise ValueError(
                "선택한 캔들과 조회된 캔들의 시간이 다릅니다."
            )

        open_price = float(item["opening_price"])
        close_price = float(item["trade_price"])

        if (
            not math.isfinite(open_price)
            or not math.isfinite(close_price)
            or open_price <= 0
            or close_price <= 0
        ):
            raise ValueError("캔들 가격 오류")

        change = (
            (close_price - open_price)
            / open_price * 100
        )

        return {
            "start": start,
            "end": end,
            "open": open_price,
            "close": close_price,
            "change": change
        }

    raise ValueError("선택한 캔들 조회 실패")


# =========================================================
# 자동매수 유의종목 실시간 확인
# =========================================================

def get_upbit_warning_for_auto_buy(market):
    """
    True  : 유의종목 → 자동매수 차단
    False : 유의종목 아님 → 자동매수 가능
    None  : 확인 실패 → 자동매수 차단

    시장경보는 매수 차단 조건으로 사용하지 않음.
    수동매수에는 적용하지 않음.
    """

    try:
        wait_request()

        response = requests.get(
            "https://api.upbit.com/v1/market/all",
            params={"isDetails": "true"},
            timeout=(3, 5)
        )

        response.raise_for_status()

        data = response.json()

        if not isinstance(data, list):
            return None

        for item in data:

            if (
                not isinstance(item, dict)
                or item.get("market") != market
            ):
                continue

            event = item.get("market_event")

            if not isinstance(event, dict):
                return None

            warning = event.get("warning")

            return (
                warning
                if type(warning) is bool
                else None
            )

    except Exception as e:
        log.warning(
            "자동매수 유의종목 확인 실패 | %s | %s",
            market, e
        )

    return None


# =========================================================
# 웹훅 매수 신호 전송
# =========================================================

def send_buy_webhook(market, stop_loss):
    if USE_BUY_WEBHOOK != "Y":
        return "failed", "웹훅 매수 기능 비활성화"

    stop_loss = float(stop_loss)

    if not math.isfinite(stop_loss):
        return "failed", "손절률 계산 오류"

    if stop_loss <= 0:

        error_message = (
            f"캔들 변동률 {stop_loss:.2f}%: "
            "0% 이하로 매수 미전송"
        )

        log.warning(
            "BUY WEBHOOK 미전송 | %s | stop_loss=%s",
            market, stop_loss
        )

        return "failed", error_message

    payload = {
        "Action": "Buy",
        "coin": market,
        "volume": BUY_VOLUME,
        "stop_loss": stop_loss
    }

    log.info(
        "BUY WEBHOOK | %s | volume=%s | stop_loss=%s",
        market, BUY_VOLUME, stop_loss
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
                "BUY WEBHOOK | %s | HTTP %s",
                market,
                response.status_code
            )

            if not 200 <= response.status_code < 300:
                log.warning(
                    "BUY WEBHOOK HTTP 응답 | %s | HTTP %s",
                    market,
                    response.status_code
                )

    except requests.RequestException as e:
        log.warning(
            "BUY WEBHOOK 응답 또는 연결 오류 | %s | %s",
            market, e
        )

    log.info(
        "BUY WEBHOOK 전송 시도 완료 | %s | stop_loss=%s",
        market, stop_loss
    )

    return "sent", None


# =========================================================
# 자동 시장가 매수 상태 조회
# =========================================================

def get_auto_buy_info():
    with order_db() as conn:

        setting = conn.execute("""
            SELECT enabled
            FROM auto_buy_settings
            WHERE id = 1
        """).fetchone()

        rows = conn.execute("""
            SELECT status, COUNT(*) AS total
            FROM market_buy_requests
            WHERE stop_loss_mode = 'auto'
              AND hidden = 0
            GROUP BY status
        """).fetchall()

    counts = {
        row["status"]: row["total"]
        for row in rows
    }

    return {
        "enabled": bool(setting and setting["enabled"]),
        "pending": 0,
        "sending": counts.get("sending", 0),
        "completed": counts.get("sent", 0),
        "failed": counts.get("failed", 0)
    }


# =========================================================
# 자동 시장가 매수 ON / OFF
# =========================================================

def set_auto_buy_enabled(enabled):
    global auto_buy_generation

    cancelled = 0

    with auto_buy_state_lock:

        with order_db() as conn:

            conn.execute("BEGIN IMMEDIATE")

            previous = conn.execute("""
                SELECT enabled
                FROM auto_buy_settings
                WHERE id = 1
            """).fetchone()

            previous_enabled = bool(
                previous and previous["enabled"]
            )

            conn.execute("""
                UPDATE auto_buy_settings
                SET enabled = ?
                WHERE id = 1
            """, (int(enabled),))

            if not enabled:

                cursor = conn.execute("""
                    UPDATE buy_reservations
                    SET status = 'cancelled',
                        updated_at = ?,
                        error_message = NULL
                    WHERE source = 'auto'
                      AND status = 'pending'
                """, (kst(),))

                cancelled = cursor.rowcount

        if previous_enabled != enabled:

            auto_buy_ema_states.clear()
            auto_buy_generation += 1

            log.info(
                "자동매수 EMA 감시 상태 초기화"
            )

    log.info(
        "자동 시장가 매수 | %s | 기존 자동예약 취소=%s",
        "ON" if enabled else "OFF",
        cancelled
    )

    return {
        "success": True,
        "enabled": enabled,
        "cancelled": cancelled,
        "message": (
            "자동 시장가 매수 ON"
            if enabled
            else "자동 시장가 매수 OFF"
        )
    }


# =========================================================
# 자동매수 EMA 크로스 감시
# SIGNAL EMA 크로스 설정 공통 사용
# =========================================================

def get_auto_buy_crosses(rows):

    with auto_buy_state_lock:

        generation = auto_buy_generation

        if not get_auto_buy_info()["enabled"]:

            auto_buy_ema_states.clear()

            return {}, generation

        previous_states = dict(
            auto_buy_ema_states
        )

        current_states = {}
        new_crosses = {}

        now = datetime.now(KST)

        active_timeframes = get_active_timeframes()
        ema_pairs = get_ema_pairs()

        for row in rows:

            market = row["market"]

            for timeframe in active_timeframes:

                start = get_candle_start(
                    now, timeframe
                )

                start_key = candle_time_key(start)

                analysis = row.get(
                    "timeframe_analyses", {}
                ).get(timeframe, {})

                candles = analysis.get(
                    "last_three_patterns"
                ) or []

                if not candles:
                    continue

                current = candles[-1]

                # 마지막 진행 캔들만 검사

                if current["start"] != start:
                    continue

                for fast, slow in ema_pairs:

                    suffix = f"{fast}_{slow}"

                    above_key = (
                        f"auto_buy_ema_above_{suffix}"
                    )

                    above = current.get(above_key)

                    if type(above) is not bool:
                        continue

                    key = (
                        market,
                        timeframe,
                        fast,
                        slow
                    )

                    previous = previous_states.get(key)

                    current_states[key] = {
                        "candle_start": start_key,
                        "above": above
                    }

                    # 최초 검색은 상태만 저장

                    if previous is None:

                        log.info(
                            "자동매수 최초 감시 | %s | %s | EMA%s/%s=%s",
                            market,
                            timeframe,
                            fast,
                            slow,
                            "정배열" if above else "미정배열"
                        )

                        continue

                    # 이전 검색 미정배열 → 현재 검색 정배열

                    if previous["above"] is not False:
                        continue

                    if above is not True:
                        continue

                    # 직전 확정 캔들 미정배열 필수

                    if len(candles) < 2:
                        continue

                    previous_candle = candles[-2]

                    if previous_candle["end"] != start:
                        continue

                    previous_closed_above = (
                        previous_candle.get(above_key)
                    )

                    # 직전 캔들이 정배열이면 재돌파 차단

                    if previous_closed_above is not False:

                        log.info(
                            "자동매수 재돌파 차단 | %s | %s | "
                            "EMA%s/%s | 직전 확정봉 정배열 또는 확인불가",
                            market,
                            timeframe,
                            fast,
                            slow
                        )

                        continue

                    # 이전 캔들에서 발생한 돌파 제외

                    if previous["candle_start"] != start_key:

                        if (
                            candle_time_key(
                                previous_candle["start"]
                            ) != previous["candle_start"]
                        ):
                            continue

                        if previous_candle["end"] != start:
                            continue

                        if previous_candle.get(
                            above_key
                        ) is not False:
                            continue

                    signal_key = (
                        market,
                        timeframe,
                        start_key
                    )

                    new_crosses.setdefault(
                        signal_key,
                        set()
                    ).add(
                        (fast, slow)
                    )

                    log.info(
                        "자동매수 신규 EMA 정배열 | %s | %s | "
                        "직전 확정봉 미정배열 | "
                        "EMA%s > EMA%s | 캔들=%s",
                        market,
                        timeframe,
                        fast,
                        slow,
                        start_key
                    )

        # TOP 이탈 및 조회 실패 종목 제거

        auto_buy_ema_states.clear()

        auto_buy_ema_states.update(
            current_states
        )

        return new_crosses, generation


# =========================================================
# SIGNAL 조건 충족 시 자동 시장가 매수
# =========================================================

def auto_reserve_signals(rows):

    if (
        USE_BUY_WEBHOOK != "Y"
        or USE_UPBIT != "Y"
        or not ORDER_DASHBOARD_PASSWORD
    ):
        return

    if (
        type(AUTO_BUY_STOP_LOSS) is not int
        or AUTO_BUY_STOP_LOSS not in STOP_LOSS_OPTIONS
    ):
        log.error("자동매수 손절률 설정 오류")
        return

    new_crosses, generation = get_auto_buy_crosses(rows)

    if not new_crosses:
        return

    # 거래대금 높은 종목 우선 매수

    for row in sorted(
        rows,
        key=lambda x: x["volume_24h"],
        reverse=True
    ):

        if not row.get("signal_pass"):
            continue

        market = row["market"]

        market_status = row.get(
            "market_status"
        ) or []

        # 유의종목 제외 / 시장경보 허용

        if "유의" in market_status:

            log.info(
                "자동 시장가 매수 제외 | %s | 유의종목",
                market
            )

            continue

        # ================================================
        # 신규 추가
        # 동일 종목 기존 매수 기록 존재 시 자동매수 차단
        # ================================================

        with order_db() as conn:

            if has_existing_market_buy(conn, market):

                log.info(
                    "자동매수 중복 차단 | %s | "
                    "삭제되지 않은 기존 시장가 매수 기록 존재",
                    market
                )

                continue

        for timeframe in row.get(
            "signal_timeframes", []
        ):

            if timeframe not in get_active_timeframes():
                continue

            if not get_auto_buy_info()["enabled"]:
                return

            now = datetime.now(KST)

            start = get_candle_start(
                now, timeframe
            )

            start_key = candle_time_key(start)

            crossed_pairs = new_crosses.get(
                (
                    market,
                    timeframe,
                    start_key
                )
            )

            if not crossed_pairs:
                continue

            analysis = row.get(
                "timeframe_analyses", {}
            ).get(timeframe, {})

            candles = analysis.get(
                "last_three_patterns"
            ) or []

            current_candle = next(
                (
                    candle
                    for candle in reversed(candles)
                    if candle["start"] == start
                ),
                None
            )

            if current_candle is None:
                continue

            valid_crosses = [
                (fast, slow)
                for fast, slow in sorted(crossed_pairs)
                if current_candle.get(
                    f"auto_buy_ema_above_{fast}_{slow}"
                ) is True
            ]

            if not valid_crosses:
                continue

            cross_text = ", ".join(
                f"EMA{fast}>{slow}"
                for fast, slow in valid_crosses
            )

            open_price = number(
                current_candle.get("open")
            )

            if (
                open_price is None
                or not math.isfinite(open_price)
                or open_price <= 0
            ):
                continue

            signal_start = start_key

            # 동일 캔들 중복매수 확인

            with order_db() as conn:

                exists = conn.execute("""
                    SELECT 1
                    FROM auto_buy_signals
                    WHERE market = ?
                      AND timeframe = ?
                      AND signal_start = ?
                """, (
                    market,
                    timeframe,
                    signal_start
                )).fetchone()

                if exists:
                    continue

                exists = conn.execute("""
                    SELECT 1
                    FROM market_buy_requests
                    WHERE market = ?
                      AND timeframe = ?
                      AND candle_start = ?
                      AND stop_loss_mode = 'auto'
                """, (
                    market,
                    timeframe,
                    start_key
                )).fetchone()

                if exists:
                    continue

            # 실행 직전 유의종목 실시간 확인

            warning = get_upbit_warning_for_auto_buy(
                market
            )

            if warning is not False:

                error_message = (
                    "유의종목"
                    if warning is True
                    else "유의 여부 확인 실패"
                )

                log.warning(
                    "자동 시장가 매수 차단 | %s | %s",
                    market,
                    error_message
                )

                continue

            request_id = (
                f"auto:{market}:{timeframe}:{signal_start}"
            )

            # ON/OFF 및 중복매수 동시 처리 방지

            with auto_buy_state_lock, order_db() as conn:

                if generation != auto_buy_generation:
                    return

                conn.execute("BEGIN IMMEDIATE")

                setting = conn.execute("""
                    SELECT enabled
                    FROM auto_buy_settings
                    WHERE id = 1
                """).fetchone()

                if not setting or not setting["enabled"]:
                    return

                # 확인 중 캔들이 변경되면 제외

                if get_candle_start(
                    datetime.now(KST),
                    timeframe
                ) != start:
                    continue

                # ========================================
                # 신규 추가
                # 주문 직전 동일 종목 매수 기록 재확인
                # ========================================

                if has_existing_market_buy(conn, market):

                    log.info(
                        "자동매수 최종 중복 차단 | %s | "
                        "기존 시장가 매수 기록 존재",
                        market
                    )

                    continue

                exists = conn.execute("""
                    SELECT 1
                    FROM auto_buy_signals
                    WHERE market = ?
                      AND timeframe = ?
                      AND signal_start = ?
                """, (
                    market,
                    timeframe,
                    signal_start
                )).fetchone()

                if exists:
                    continue

                exists = conn.execute("""
                    SELECT 1
                    FROM market_buy_requests
                    WHERE market = ?
                      AND timeframe = ?
                      AND candle_start = ?
                      AND stop_loss_mode = 'auto'
                """, (
                    market,
                    timeframe,
                    start_key
                )).fetchone()

                if exists:
                    continue

                # 기존 자동 예약매수 이력 중복 방지

                exists = conn.execute("""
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
                """, (
                    market,
                    timeframe,
                    start_key
                )).fetchone()

                if exists:
                    continue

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
                        'sending', ?, ?, NULL, 1, 'auto'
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
                    continue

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
                    signal_start
                ))

            # 신규 골든크로스 시장가 매수

            log.info(
                "자동 시장가 매수 실행 | %s | %s | "
                "%s 신규 정배열 | 거래대금=%s | 손절률=%s%%",
                market,
                timeframe,
                cross_text,
                row["volume_24h"],
                AUTO_BUY_STOP_LOSS
            )

            status, error_message = send_buy_webhook(
                market,
                AUTO_BUY_STOP_LOSS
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

            log.info(
                "자동 시장가 매수 처리 완료 | %s | %s | "
                "상태=%s | 손절률=%s%%",
                market,
                timeframe,
                status,
                AUTO_BUY_STOP_LOSS
            )


# =========================================================
# 수동 예약매수 등록
# =========================================================

def register_buy_reservation(
    market,
    timeframe,
    candle_start,
    stop_loss
):
    stop_loss = validate_stop_loss(stop_loss)

    start = validate_candle_time(
        timeframe,
        candle_start
    )

    end = start + timedelta(
        minutes=TIMEFRAME_MINUTES[timeframe]
    )

    if datetime.now(KST) >= end:
        raise HTTPException(
            status_code=400,
            detail="이미 종료된 캔들입니다. 화면을 새로고침하세요."
        )

    validate_buy_market(market, timeframe)

    candle = find_dashboard_candle(
        market,
        timeframe,
        start
    )

    if candle is None:
        raise HTTPException(
            status_code=404,
            detail="현재 진행 캔들을 찾을 수 없습니다. 화면을 새로고침하세요."
        )

    open_price = number(candle.get("open"))

    if (
        open_price is None
        or not math.isfinite(open_price)
        or open_price <= 0
    ):
        raise HTTPException(
            status_code=400,
            detail="캔들 시가 오류"
        )

    start_key = candle_time_key(start)
    end_key = candle_time_key(end)

    with order_db() as conn:

        if datetime.now(KST) >= end:
            raise HTTPException(
                status_code=400,
                detail="캔들이 이미 종료되었습니다."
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
                'pending', NULL, NULL, ?, 'manual'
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
                status_code=409,
                detail="이미 예약 또는 처리된 캔들입니다."
            )

    log.info(
        "수동 예약매수 등록 | %s | %s | %s ~ %s | 손절률=%s%%",
        market,
        timeframe,
        start_key,
        end_key,
        stop_loss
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

    start_key = candle_time_key(start)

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
            start_key
        ))

        if cursor.rowcount != 1:
            raise HTTPException(
                status_code=409,
                detail="취소 가능한 예약이 없거나 이미 전송 처리가 시작되었습니다."
            )

    log.info(
        "예약매수 취소 | %s | %s | %s",
        market,
        timeframe,
        start_key
    )

    return {
        "success": True,
        "message": "예약매수가 취소되었습니다."
    }


# =========================================================
# 시장가 매수 기록 삭제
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
            status_code=400,
            detail="매수 기록 식별자 오류"
        )

    start_key = candle_time_key(start)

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
            start_key
        ))

        if cursor.rowcount != 1:
            raise HTTPException(
                status_code=409,
                detail="삭제 가능한 시장가 매수 기록이 없습니다."
            )

    log.info(
        "시장가 매수 기록 삭제 | %s | %s | %s",
        market,
        timeframe,
        request_id
    )

    return {
        "success": True,
        "message": "시장가 매수 기록을 삭제했습니다."
    }


# =========================================================
# 예약매수 기록 삭제
# =========================================================

def delete_reservation_record(
    market,
    timeframe,
    candle_start
):
    start = validate_candle_time(
        timeframe,
        candle_start
    )

    start_key = candle_time_key(start)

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
            start_key
        ))

        if cursor.rowcount != 1:
            raise HTTPException(
                status_code=409,
                detail="삭제 가능한 예약매수 기록이 없습니다."
            )

    log.info(
        "예약매수 기록 삭제 | %s | %s | %s",
        market,
        timeframe,
        start_key
    )

    return {
        "success": True,
        "message": "예약매수 기록을 삭제했습니다."
    }


# =========================================================
# 예약매수 상태 조회
# =========================================================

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


def get_pending_reservations():
    now = candle_time_key(
        datetime.now(KST) - timedelta(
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


# =========================================================
# 시장가 매수 전체 기록 조회
# =========================================================

def get_market_buy_records():
    with order_db() as conn:

        rows = conn.execute("""
            SELECT *
            FROM market_buy_requests
            WHERE hidden = 0
            ORDER BY created_at DESC, rowid DESC
        """).fetchall()

    return [dict(row) for row in rows]


# =========================================================
# 수동 예약매수 실행
# =========================================================

def execute_buy_reservation(reservation):
    market = reservation["market"]
    timeframe = reservation["timeframe"]

    start_key = reservation["candle_start"]

    start = datetime.fromisoformat(start_key)

    end = datetime.fromisoformat(
        reservation["candle_end"]
    )

    source = reservation.get("source", "manual")

    if source == "auto":

        with order_db() as conn:

            conn.execute("""
                UPDATE buy_reservations
                SET status = 'cancelled',
                    updated_at = ?,
                    error_message = NULL
                WHERE market = ?
                  AND timeframe = ?
                  AND candle_start = ?
                  AND source = 'auto'
                  AND status = 'pending'
            """, (
                kst(),
                market,
                timeframe,
                start_key
            ))

        return

    if datetime.now(KST) < end + timedelta(
        seconds=RESERVATION_CLOSE_DELAY
    ):
        return

    selected_stop_loss = reservation.get("stop_loss")
    final_change = None

    if selected_stop_loss is None:

        try:

            candle = get_order_candle(
                market,
                timeframe,
                start
            )

            final_change = round(candle["change"], 2)

        except Exception as e:

            log.warning(
                "예약 캔들 조회 실패 | %s | %s | %s",
                market,
                timeframe,
                e
            )

            with order_db() as conn:

                conn.execute("""
                    UPDATE buy_reservations
                    SET updated_at = ?,
                        error_message = ?
                    WHERE market = ?
                      AND timeframe = ?
                      AND candle_start = ?
                      AND status = 'pending'
                      AND registered_at = ?
                      AND source = ?
                """, (
                    kst(),
                    "종가 조회 실패: 재조회 대기",
                    market,
                    timeframe,
                    start_key,
                    reservation["registered_at"],
                    source
                ))

            return

        stop_loss = final_change

    else:
        stop_loss = number(selected_stop_loss)

    with order_db() as conn:

        conn.execute("BEGIN IMMEDIATE")

        cursor = conn.execute("""
            UPDATE buy_reservations
            SET status = 'sending',
                final_change = ?,
                updated_at = ?,
                error_message = NULL
            WHERE market = ?
              AND timeframe = ?
              AND candle_start = ?
              AND status = 'pending'
              AND registered_at = ?
              AND stop_loss IS ?
              AND source = ?
        """, (
            final_change,
            kst(),
            market,
            timeframe,
            start_key,
            reservation["registered_at"],
            selected_stop_loss,
            source
        ))

        if cursor.rowcount != 1:
            return

    log.info(
        "수동 예약매수 실행 | %s | %s | 손절률=%s%%",
        market,
        timeframe,
        stop_loss
    )

    if selected_stop_loss is not None and (
        stop_loss is None
        or stop_loss not in STOP_LOSS_OPTIONS
    ):

        status = "failed"
        error_message = "저장된 손절률 오류: 매수 미전송"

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
              AND source = ?
        """, (
            status,
            final_change,
            kst(),
            error_message,
            market,
            timeframe,
            start_key,
            source
        ))

    log.info(
        "예약매수 처리 완료 | %s | %s | %s | 상태=%s",
        source,
        market,
        timeframe,
        status
    )


# =========================================================
# 수동 예약매수 감시 스레드
# =========================================================

def reservation_worker():
    log.info("수동 예약매수 감시 시작")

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
                        execute_buy_reservation(reservation)

                    except Exception as e:
                        log.exception(
                            "예약매수 실행 오류: %s",
                            e
                        )

        except Exception as e:
            log.exception(
                "예약매수 감시 오류: %s",
                e
            )

        time.sleep(RESERVATION_CHECK_SECONDS)


# =========================================================
# 시장가 매수 요청 기록 저장
# =========================================================

def create_market_buy_request(
    request_id,
    market,
    timeframe,
    candle_start,
    stop_loss
):
    if not request_id or len(request_id) > 128:
        raise HTTPException(
            status_code=400,
            detail="주문 요청 식별자 오류"
        )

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
                'preparing', ?, ?, NULL, 1, 'manual'
            )
        """, (
            request_id,
            market,
            timeframe,
            candle_time_key(candle_start),
            stop_loss,
            request_time,
            request_time
        ))

        if cursor.rowcount != 1:
            raise HTTPException(
                status_code=409,
                detail="이미 처리 중이거나 처리된 매수 요청입니다."
            )

    log.info(
        "시장가 매수 요청 기록 | %s | %s | "
        "캔들=%s | 요청시간=%s | 손절률=%s%%",
        market,
        timeframe,
        candle_time_key(candle_start),
        request_time,
        stop_loss
    )


# =========================================================
# 시장가 매수 준비 실패 기록
# =========================================================

def fail_market_buy_request(request_id, error_message):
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
            error_message,
            request_id
        ))


# =========================================================
# 수동 시장가 매수 실행
# =========================================================

def execute_market_buy(
    market,
    timeframe,
    candle_start,
    request_id,
    stop_loss
):
    stop_loss = validate_stop_loss(stop_loss)

    validate_candle_time(
        timeframe,
        candle_start
    )

    start = get_candle_start(
        datetime.now(KST),
        timeframe
    )

    create_market_buy_request(
        request_id,
        market,
        timeframe,
        start,
        stop_loss
    )

    try:
        validate_buy_market(
            market,
            timeframe
        )

    except HTTPException as e:

        fail_market_buy_request(
            request_id,
            str(e.detail) + " / 매수 미전송"
        )

        raise

    with order_db() as conn:

        cursor = conn.execute("""
            UPDATE market_buy_requests
            SET status = 'sending',
                updated_at = ?,
                error_message = NULL
            WHERE request_id = ?
              AND status = 'preparing'
        """, (
            kst(),
            request_id
        ))

        if cursor.rowcount != 1:
            raise HTTPException(
                status_code=409,
                detail="매수 요청 상태가 변경되었습니다. 매수 미전송"
            )

    log.info(
        "시장가 매수 | %s | %s | 손절률=%s%% | 전송시간=%s",
        market,
        timeframe,
        stop_loss,
        kst()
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

    log.info(
        "시장가 매수 처리 완료 | %s | 상태=%s | 손절률=%s%%",
        market,
        status,
        stop_loss
    )

    if status != "sent":
        raise HTTPException(
            status_code=400,
            detail=error_message or "매수 미전송"
        )

    return {
        "success": True,
        "message": "시장가 매수완료 (웹훅 전송 시도 기준)",
        "market": market,
        "timeframe": timeframe,
        "candle_start": candle_time_key(start),
        "stop_loss": stop_loss,
        "completed_at": completed_at
    }


# =========================================================
# 매수 버튼 요청 모델
# =========================================================

class BuyActionRequest(BaseModel):
    action: str
    market: str
    timeframe: str
    candle_start: str
    request_id: str = ""
    stop_loss: Optional[StrictInt] = None


class AutoBuyRequest(BaseModel):
    enabled: StrictInt


# =========================================================
# 매수 API
# =========================================================

@app.post("/buy_action")
def buy_action(
    data: BuyActionRequest,
    authenticated: bool = Depends(require_order_auth),
    x_order_action: str = Header(default="")
):
    if x_order_action != "1":
        raise HTTPException(
            status_code=403,
            detail="허용되지 않은 주문 요청입니다."
        )

    if not data.market.startswith("KRW-"):
        raise HTTPException(
            status_code=400,
            detail="업비트 KRW 종목만 가능합니다."
        )

    if data.action == "cancel":

        return cancel_buy_reservation(
            data.market,
            data.timeframe,
            data.candle_start
        )

    if data.action == "delete_market":

        return delete_market_buy_record(
            data.market,
            data.timeframe,
            data.candle_start,
            data.request_id
        )

    if data.action == "delete_reservation":

        return delete_reservation_record(
            data.market,
            data.timeframe,
            data.candle_start
        )

    if USE_BUY_WEBHOOK != "Y" or USE_UPBIT != "Y":
        raise HTTPException(
            status_code=403,
            detail="매수 기능이 비활성화되어 있습니다."
        )

    if data.action == "market":

        return execute_market_buy(
            data.market,
            data.timeframe,
            data.candle_start,
            data.request_id,
            data.stop_loss
        )

    if data.action == "reserve":

        return register_buy_reservation(
            data.market,
            data.timeframe,
            data.candle_start,
            data.stop_loss
        )

    raise HTTPException(
        status_code=400,
        detail="지원하지 않는 주문 방식입니다."
    )


# =========================================================
# 자동 시장가 매수 ON / OFF API
# =========================================================

@app.post("/auto_buy_toggle")
def auto_buy_toggle(
    data: AutoBuyRequest,
    authenticated: bool = Depends(require_order_auth),
    x_order_action: str = Header(default="")
):
    if x_order_action != "1":
        raise HTTPException(
            status_code=403,
            detail="허용되지 않은 요청입니다."
        )

    if data.enabled not in (0, 1):
        raise HTTPException(
            status_code=400,
            detail="자동매수 ON/OFF 설정 오류"
        )

    if data.enabled and (
        USE_BUY_WEBHOOK != "Y"
        or USE_UPBIT != "Y"
    ):
        raise HTTPException(
            status_code=403,
            detail="매수 기능이 비활성화되어 있습니다."
        )

    return set_auto_buy_enabled(
        bool(data.enabled)
    )


# =========================================================
# 업비트 시장 상태
# =========================================================

def get_upbit_market_status(market_info):
    event = market_info.get("market_event") or {}

    if not isinstance(event, dict):
        return []

    statuses = []

    if event.get("warning") is True:
        statuses.append("유의")

    caution = event.get("caution")

    active = (
        any(v is True for v in caution.values())
        if isinstance(caution, dict)
        else caution is True
    )

    if active:
        statuses.append("시장경보")

    return statuses


# =========================================================
# 업비트 마켓 조회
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
        x["market"]: x
        for x in data
        if x.get("market", "").startswith("KRW-")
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
            continue

        for x in data:

            try:

                market = x["market"]

                result.append({
                    "market": market,
                    "current_price": float(
                        x["trade_price"]
                    ),
                    "volume_24h": float(
                        x["acc_trade_price_24h"]
                    ),
                    "market_status": get_upbit_market_status(
                        market_map.get(market, {})
                    )
                })

            except Exception:
                pass

    latest_upbit_markets = [
        x["market"] for x in result
    ]

    return result


# =========================================================
# 업비트 분봉 / 일봉 공통 조회
# =========================================================

def get_upbit_candles(
    market,
    timeframe,
    count=CANDLE_HISTORY_COUNT
):
    if timeframe == "1d":

        endpoint = "https://api.upbit.com/v1/candles/days"

    elif timeframe in TIMEFRAME_MINUTES:

        unit = TIMEFRAME_MINUTES[timeframe]

        endpoint = (
            f"https://api.upbit.com/v1/candles/minutes/{unit}"
        )

    else:
        return pd.DataFrame()

    count = min(max(int(count), 1), 400)

    rows = []
    to = None

    while len(rows) < count:

        batch = min(count - len(rows), 200)

        params = {
            "market": market,
            "count": batch
        }

        if to is not None:
            params["to"] = to

        data = api_json(endpoint, params)

        if not isinstance(data, list) or not data:
            break

        for x in data:

            try:

                rows.append({
                    "datetime": datetime.strptime(
                        x["candle_date_time_kst"],
                        "%Y-%m-%dT%H:%M:%S"
                    ).replace(tzinfo=KST),

                    "datetime_utc": datetime.strptime(
                        x["candle_date_time_utc"],
                        "%Y-%m-%dT%H:%M:%S"
                    ).replace(tzinfo=UTC),

                    "open": float(x["opening_price"]),
                    "high": float(x["high_price"]),
                    "low": float(x["low_price"]),
                    "close": float(x["trade_price"]),

                    "trade_value": number(
                        x.get("candle_acc_trade_price")
                    )
                })

            except Exception:
                pass

        if len(data) < batch:
            break

        next_to = min(
            x["candle_date_time_utc"]
            for x in data
        ) + "Z"

        if next_to == to:
            break

        to = next_to

    return sort_dataframe(
        pd.DataFrame(rows),
        count
    )


def get_upbit_minute_candles(
    market,
    unit,
    count=CANDLE_HISTORY_COUNT
):
    timeframe = {
        15: "15m",
        60: "1h",
        240: "4h"
    }.get(unit)

    return get_upbit_candles(
        market,
        timeframe,
        count
    )


def get_upbit_daily_candles(
    market,
    count=CANDLE_HISTORY_COUNT
):
    return get_upbit_candles(
        market,
        "1d",
        count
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

        if strict:

            if (
                len(selected) != 24
                or selected["trade_value"].isna().any()
            ):

                log.warning(
                    "거래대금 데이터 부족: %s",
                    key
                )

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
# 현재 진행 캔들 가격 반영
# =========================================================

def update_current_candle(
    df,
    current_start,
    price
):
    if df is None or df.empty or price is None:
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
# RSI / EMA 계산
# =========================================================

def calculate_rsi(close_series, period=14):
    if close_series is None:
        return pd.Series(dtype=float)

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


def calculate_ema(close_series, period):
    if close_series is None:
        return pd.Series(dtype=float)

    return pd.to_numeric(
        close_series,
        errors="coerce"
    ).ewm(
        span=period,
        min_periods=period,
        adjust=False
    ).mean()


# =========================================================
# 자동매수 EMA 상태 계산
# =========================================================

def apply_auto_buy_ema_states(periods, ema_map):

    for fast_period, slow_period in get_ema_pairs():

        fast_ema = ema_map[fast_period]
        slow_ema = ema_map[slow_period]

        suffix = f"{fast_period}_{slow_period}"

        for i, candle in enumerate(periods):

            fast = number(fast_ema.iloc[i])
            slow = number(slow_ema.iloc[i])

            if (
                fast is None
                or slow is None
                or not math.isfinite(fast)
                or not math.isfinite(slow)
            ):
                above = None

            else:
                above = bool(fast > slow)

            candle.update({
                f"auto_buy_ema_fast_{suffix}": fast,
                f"auto_buy_ema_slow_{suffix}": slow,
                f"auto_buy_ema_above_{suffix}": above
            })

    return periods


# =========================================================
# RSI 상승 / 하락 돌파 판정
# =========================================================

def apply_rsi_breakout_signals(periods, rsi):
    previous_rsi = rsi.shift(1)

    valid = previous_rsi.notna() & rsi.notna()

    bullish_breakout = (
        valid
        & (previous_rsi < RSI_RANGE_MAX)
        & (rsi >= RSI_RANGE_MAX)
    )

    bearish_breakout = (
        valid
        & (previous_rsi > RSI_RANGE_MIN)
        & (rsi <= RSI_RANGE_MIN)
    )

    for i, candle in enumerate(periods):

        bullish = bool(bullish_breakout.iloc[i])
        bearish = bool(bearish_breakout.iloc[i])

        candle.update({
            "rsi_bullish_breakout": bullish,
            "rsi_bearish_breakout": bearish,
            "rsi_breakout": bullish or bearish
        })

    return periods


# =========================================================
# EMA 정배열 / 역배열 판정
# =========================================================

def get_alignment_direction(values):
    if not values or len(values) < 2:
        return None

    values = [number(v) for v in values]

    if any(v is None for v in values):
        return None

    if all(
        a > b
        for a, b in zip(values, values[1:])
    ):
        return "bullish"

    if all(
        a < b
        for a, b in zip(values, values[1:])
    ):
        return "bearish"

    return None


def check_ema_alignment_values(values):
    if (
        USE_EMA_BULLISH_ALIGNMENT != "Y"
        and USE_EMA_BEARISH_ALIGNMENT != "Y"
    ):
        return True

    if values is None or len(values) < 2:
        return True

    direction = get_alignment_direction(values)

    return (
        direction == "bullish"
        and USE_EMA_BULLISH_ALIGNMENT == "Y"
    ) or (
        direction == "bearish"
        and USE_EMA_BEARISH_ALIGNMENT == "Y"
    )


# =========================================================
# EMA 배열 카운팅
# =========================================================

def apply_ema_alignment_counters(periods, ema_map):
    enabled = [
        ema_map[period]
        for _, period, use in get_ema_settings()
        if use == "Y"
    ]

    previous_direction = None
    count = 0

    for i, candle in enumerate(periods):

        direction = get_alignment_direction([
            series.iloc[i]
            for series in enabled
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

    return periods


# =========================================================
# EMA 골든크로스 / 데드크로스
# =========================================================

def apply_ema_cross_signals(periods, ema_map):

    for fast, slow in get_ema_pairs():

        fast_ema = ema_map[fast]
        slow_ema = ema_map[slow]

        golden = (
            (fast_ema.shift(1) <= slow_ema.shift(1))
            & (fast_ema > slow_ema)
        )

        death = (
            (fast_ema.shift(1) >= slow_ema.shift(1))
            & (fast_ema < slow_ema)
        )

        for i, candle in enumerate(periods):

            g = bool(golden.iloc[i])
            d = bool(death.iloc[i])

            above = bool(
                fast_ema.iloc[i] > slow_ema.iloc[i]
            )

            below = bool(
                fast_ema.iloc[i] < slow_ema.iloc[i]
            )

            suffix = f"{fast}_{slow}"

            candle.update({
                f"ema_golden_cross_{suffix}": g,
                f"ema_death_cross_{suffix}": d,

                f"ema_golden_cross_progress_{suffix}":
                    above and not g,

                f"ema_death_cross_progress_{suffix}":
                    below and not d,

                f"ema_bullish_alignment_{suffix}":
                    above
            })

    return periods


# =========================================================
# 개별 캔들 모양
# =========================================================

BULLISH_HIGHLIGHT_PATTERNS = [
    "장대양봉"
]

BEARISH_HIGHLIGHT_PATTERNS = [
    "장대음봉",
    "음수도지"
]


def get_candle_patterns(previous, current):
    if current is None:
        return []

    try:
        o, h, l, c = [
            float(current[key])
            for key in ("open", "high", "low", "close")
        ]

    except Exception:
        return []

    candle_range = h - l

    if candle_range <= 0:
        return []

    body = abs(c - o)
    ratio = body / candle_range

    patterns = []

    if ratio <= 0.10:
        patterns.append(
            "양수도지" if c >= o else "음수도지"
        )

    if h >= max(o, c) and l <= min(o, c):

        effective_body = max(
            body,
            candle_range * 0.01
        )

        upper = h - max(o, c)
        lower = min(o, c) - l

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
# 공통 캔들 기간 생성
# =========================================================

def build_timeframe_periods(
    df,
    timeframe,
    current_price=None
):
    if df is None or df.empty:
        return []

    df = sort_dataframe(df)

    current_start = get_candle_start(
        datetime.now(KST),
        timeframe
    )

    minutes = TIMEFRAME_MINUTES[timeframe]

    periods = []

    for row in df.to_dict("records"):

        start = row["datetime"]

        o = float(row["open"])
        h = float(row["high"])
        l = float(row["low"])
        c = float(row["close"])

        active = start == current_start

        if active and current_price is not None:
            c = float(current_price)
            h = max(h, c)
            l = min(l, c)

        periods.append({
            "start": start,

            "end": start + timedelta(
                minutes=minutes
            ),

            "active": active,

            "label": start.strftime(
                "%m/%d %H:%M"
            ),

            "open": o,
            "high": h,
            "low": l,
            "close": c,

            "change": (
                (c - o) / o * 100
                if o else None
            ),

            "trade_value": number(
                row.get("trade_value")
            )
        })

    return periods


# =========================================================
# 공통 분석 결과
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
        "pattern_signal": False,
        "current_signal": False,
        "previous_signal": False,
        "signal_change": None,
        "signal_period": None,
        "signal_reason": None,

        "previous_pattern": [],
        "current_pattern": [],
        "previous_bullish_engulfing": False,
        "current_bullish_engulfing": False,

        "consecutive_bullish": 0,
        "consecutive_bearish": 0,
        "consecutive_bullish_candles": 0,

        "realtime_below_ema5": False
    }


# =========================================================
# 업비트 / OKX 공통 캔들 분석
# =========================================================

def analyze_candles(df, timeframe, price=None):
    result = empty_analysis(timeframe)

    if df is None or df.empty:
        return result

    df = sort_dataframe(df)

    df = update_current_candle(
        df,
        get_candle_start(
            datetime.now(KST),
            timeframe
        ),
        price
    )

    periods = build_timeframe_periods(
        df,
        timeframe,
        price
    )

    if not periods:
        return result

    close = df["close"]

    ema_periods = {
        period
        for _, period, _ in get_ema_settings()
    }

    for fast, slow in get_ema_pairs():
        ema_periods.update((fast, slow))

    ema_map = {
        period: calculate_ema(close, period)
        for period in ema_periods
    }

    rsi = calculate_rsi(
        close,
        RSI_PERIOD
    )

    for i, candle in enumerate(periods):

        candle["rsi"] = number(
            rsi.iloc[i]
        )

        candle["patterns"] = get_candle_patterns(
            periods[i - 1] if i else None,
            candle
        )

    apply_rsi_breakout_signals(periods, rsi)
    apply_ema_alignment_counters(periods, ema_map)
    apply_ema_cross_signals(periods, ema_map)
    apply_auto_buy_ema_states(periods, ema_map)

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
            enabled_values.append(result[key])

    current_bullish = (
        latest["close"] > latest["open"]
    )

    previous_bullish = bool(
        previous
        and previous["close"] > previous["open"]
    )

    def consecutive_count(condition):
        count = 0

        for candle in reversed(periods):

            if not condition(candle):
                break

            count += 1

        return count

    result.update({
        "periods": recent,
        "last_three_patterns": recent,

        "rsi_values": [
            x["rsi"] for x in recent
        ],

        "rsi_range_pass": any(
            candle.get("rsi_breakout") is True
            for candle in recent
        ),

        "ema_alignment": check_ema_alignment_values(
            enabled_values
        ),

        "current_pattern": latest["patterns"],

        "previous_pattern": (
            previous["patterns"]
            if previous else []
        ),

        "current_signal": current_bullish,
        "previous_signal": previous_bullish,

        "pattern_signal": (
            current_bullish or previous_bullish
        ),

        "consecutive_bullish": consecutive_count(
            lambda x: "장대양봉" in x["patterns"]
        ),

        "consecutive_bearish": consecutive_count(
            lambda x: "장대음봉" in x["patterns"]
        ),

        "consecutive_bullish_candles": consecutive_count(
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
# 업비트 시간봉 분석
# =========================================================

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


def analyze_signal_candles(
    market,
    price,
    timeframe
):
    df = get_timeframe_dataframe(
        market,
        timeframe,
        price
    )

    return analyze_candles(
        df,
        timeframe,
        price
    )


# =========================================================
# 일봉 변동률 및 거래대금
# =========================================================

def analyze_daily_change(market, price):
    result = {
        "change": None,
        "periods": [],
        **empty_volume()
    }

    df = get_daily_dataframe(market)

    periods = build_timeframe_periods(
        df,
        "1d",
        price
    )[-6:]

    if not periods:
        return result

    result["periods"] = periods
    result["change"] = periods[-1]["change"]

    try:
        result.update(
            calculate_volume_from_1h_candles(
                market
            )
        )

    except Exception as e:
        log.warning(
            "%s 거래대금 오류: %s",
            market,
            e
        )

    return result


# =========================================================
# SIGNAL 활성 조건
# =========================================================

def get_signal_conditions():
    combinations = ", ".join(
        f"EMA{fast}↔EMA{slow}"
        for fast, slow in get_ema_pairs()
    )

    return [
        (
            "daily_change",
            f"당일 변동률 > {DAILY_CHANGE_MIN:.2f}%",
            USE_SIGNAL_DAILY_CHANGE
        ),

        (
            "rsi_range",
            f"최근 {DISPLAY_CANDLE_COUNT}개 봉 중 "
            f"RSI {RSI_RANGE_MAX} 상승 돌파 또는 "
            f"RSI {RSI_RANGE_MIN} 하락 돌파 1회 이상",
            USE_SIGNAL_RSI_RANGE
        ),

        (
            "ema_alignment",
            get_ema_condition_text(),
            USE_SIGNAL_EMA_ALIGNMENT
        ),

        (
            "ema_alignment_count",
            f"EMA 배열 카운팅 "
            f"{ALIGNMENT_SIGNAL_MIN_CANDLES}~"
            f"{ALIGNMENT_SIGNAL_MAX_CANDLES}",
            USE_SIGNAL_EMA_ALIGNMENT
        ),

        (
            "ema_bullish_candle",
            f"최근 {DISPLAY_CANDLE_COUNT}개 봉 중 "
            f"골든크로스 실제 발생 1회 이상 "
            f"({combinations})",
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


# =========================================================
# SIGNAL 조건 판정
# =========================================================

def get_signal_condition_checks(
    row,
    analysis=None
):
    if analysis is None:
        analysis = row

    daily = number(row.get("daily_change"))
    volume = number(row.get("volume_24h"))

    previous_volume = number(
        row.get("volume_prev_day")
    )

    candles = analysis.get(
        "last_three_patterns"
    ) or []

    rsi_breakout = (
        any(
            candle.get("rsi_bullish_breakout") is True
            or candle.get("rsi_bearish_breakout") is True

            for candle in candles[
                -DISPLAY_CANDLE_COUNT:
            ]
        )
        if candles else None
    )

    enabled_emas = [
        analysis.get(key)
        for key, _, use in get_ema_settings()
        if use == "Y"
    ]

    if (
        USE_EMA_BULLISH_ALIGNMENT != "Y"
        and USE_EMA_BEARISH_ALIGNMENT != "Y"
    ):
        alignment = True

    elif len(enabled_emas) < 2:
        alignment = True

    elif any(v is None for v in enabled_emas):
        alignment = None

    else:
        alignment = check_ema_alignment_values(
            enabled_emas
        )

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

    checks = {
        "daily_change": (
            daily > DAILY_CHANGE_MIN
            if daily is not None
            else None
        ),

        "volume_compare": (
            volume > previous_volume
            if volume is not None
            and previous_volume is not None
            else None
        ),

        "rsi_range": rsi_breakout,

        "ema_alignment": alignment,

        "ema_alignment_count": bool(
            direction_enabled
            and ALIGNMENT_SIGNAL_MIN_CANDLES
            <= count
            <= ALIGNMENT_SIGNAL_MAX_CANDLES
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
            v is True
            for v in cross_results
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
            "timeframe_analyses", {}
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
            passed_timeframes.append(timeframe)

    row["timeframe_checks"] = timeframe_checks
    row["signal_timeframes"] = passed_timeframes
    row["signal_pass"] = bool(passed_timeframes)

    return row


# =========================================================
# 업비트 업데이트
# =========================================================

def update_upbit():
    global latest_upbit_data
    global latest_upbit_daily_data
    global latest_upbit_update_time
    global latest_upbit_daily_update_time
    global latest_signal_data
    global latest_upbit_btc_volume_24h

    clear_candle_cache()

    markets = get_upbit_markets()

    if not markets:

        with auto_buy_state_lock:
            auto_buy_ema_states.clear()

        return

    latest_upbit_btc_volume_24h = next(
        (
            x["volume_24h"]
            for x in markets
            if x["market"] == "KRW-BTC"
        ),
        None
    )

    markets.sort(
        key=lambda x: x["volume_24h"],
        reverse=True
    )

    active_timeframes = get_active_timeframes()
    rows = []

    for rank, item in enumerate(
        markets[:TOP_N],
        1
    ):

        market = item["market"]
        price = item["current_price"]

        try:
            daily = analyze_daily_change(
                market,
                price
            )

        except Exception as e:

            log.warning(
                "%s 일봉 오류: %s",
                market,
                e
            )

            daily = {
                "change": None,
                "periods": [],
                **empty_volume()
            }

        analyses = {}

        for timeframe in active_timeframes:

            try:
                analyses[timeframe] = analyze_signal_candles(
                    market,
                    price,
                    timeframe
                )

            except Exception as e:

                log.warning(
                    "%s %s 분석 오류: %s",
                    market,
                    timeframe,
                    e
                )

                analyses[timeframe] = empty_analysis(
                    timeframe
                )

        row = {
            **item,

            "rank": rank,
            "volume_rank": rank,

            "name": market.replace("KRW-", ""),

            "daily_change": daily["change"],
            "periods_daily": daily["periods"],

            "volume_today": daily.get(
                "volume_today"
            ),

            "volume_prev_day": daily.get(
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
        key=lambda x: x["volume_24h"],
        reverse=True
    )

    for rank, row in enumerate(
        latest_signal_data,
        1
    ):
        row["signal_rank"] = rank

    log.info(
        "UPBIT | TOP%s | 시간봉=%s | SIGNAL=%s",
        TOP_N,
        ",".join(active_timeframes),
        len(latest_signal_data)
    )

    try:
        auto_reserve_signals(rows)

    except Exception as e:
        log.exception(
            "자동 시장가 매수 오류: %s",
            e
        )


# =========================================================
# OKX 캔들 조회
# =========================================================

def okx_candles(
    bar,
    limit=300,
    history=False,
    after=None
):
    endpoint = (
        "history-candles"
        if history
        else "candles"
    )

    params = {
        "instId": "BTC-USDT-SWAP",
        "bar": bar,
        "limit": str(min(limit, 300))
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

    for x in data.get("data", []):

        try:

            rows.append({
                "datetime": pd.to_datetime(
                    int(x[0]),
                    unit="ms",
                    utc=True
                ).tz_convert(KST),

                "open": float(x[1]),
                "high": float(x[2]),
                "low": float(x[3]),
                "close": float(x[4]),

                "trade_value": (
                    number(x[7])
                    if len(x) > 7
                    else None
                )
            })

        except Exception:
            pass

    return sort_dataframe(
        pd.DataFrame(rows)
    )


# =========================================================
# OKX BTC 거래대금 및 현재가
# =========================================================

def calculate_okx_btc_volume():
    return calculate_volume_periods(
        okx_candles("1H", 100),
        strict=True
    )


def okx_price():
    data = api_json(
        "https://www.okx.com/api/v5/market/ticker",
        {"instId": "BTC-USDT-SWAP"}
    )

    try:

        if data.get("code") == "0":

            return float(
                data["data"][0]["last"]
            )

    except Exception:
        pass

    return None


# =========================================================
# OKX 캔들 KST 시간봉 변환
# =========================================================

def resample_okx_to_kst_timeframe(
    df,
    timeframe
):
    if df is None or df.empty:
        return pd.DataFrame()

    if timeframe not in TIMEFRAME_MINUTES:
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


# =========================================================
# BTC 시간봉 데이터
# =========================================================

def get_okx_btc_timeframe(timeframe):
    if timeframe == "15m":
        return okx_candles("15m", 300)

    if timeframe == "1h":
        return okx_candles("1H", 300)

    if timeframe not in ("4h", "1d"):
        return pd.DataFrame()

    raw = okx_candles("1H", 300)

    if raw.empty:
        return raw

    chunks = [raw]

    oldest = int(
        raw.iloc[0]["datetime"].timestamp() * 1000
    )

    rounds = 18 if timeframe == "1d" else 2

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
            older.iloc[0]["datetime"].timestamp() * 1000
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


# =========================================================
# BTC 당일 변동률
# =========================================================

def calculate_btc_daily_change(
    price,
    daily_df=None
):
    if price is None:
        return None

    if daily_df is None:
        daily_df = get_okx_btc_timeframe("1d")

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


# =========================================================
# BTC 업데이트
# =========================================================

def update_okx_btc():
    global latest_btc_okx_price
    global latest_btc_daily_change
    global latest_btc_timeframe_data
    global latest_btc_volume_data

    price = okx_price()

    latest_btc_okx_price = price

    if price is None:
        return

    latest_btc_volume_data = calculate_okx_btc_volume()

    latest_btc_timeframe_data = {}

    daily_df = None

    for timeframe in get_active_timeframes():

        try:

            df = get_okx_btc_timeframe(timeframe)

            if timeframe == "1d":
                daily_df = df.copy(deep=True)

            latest_btc_timeframe_data[timeframe] = (
                analyze_candles(
                    df,
                    timeframe,
                    price
                )
            )

        except Exception as e:

            log.warning(
                "BTC %s 분석 오류: %s",
                timeframe,
                e
            )

            latest_btc_timeframe_data[timeframe] = (
                empty_analysis(timeframe)
            )

    latest_btc_daily_change = (
        calculate_btc_daily_change(
            price,
            daily_df
        )
    )

    log.info(
        "BTC OKX | 가격=%s | 당일 변동률=%s",
        price,
        latest_btc_daily_change
    )


# =========================================================
# 전체 업데이트
# =========================================================

def update_dashboard():
    if not update_lock.acquire(False):
        return

    try:

        if USE_OKX == "Y":
            update_okx_btc()

        if USE_UPBIT == "Y":
            update_upbit()

    except Exception as e:
        log.exception(
            "업데이트 오류: %s",
            e
        )

    finally:
        update_lock.release()


# =========================================================
# 가격 / 거래대금 / 변동률 표시
# =========================================================

def fmt_price(v):
    v = number(v)

    if v is None:
        return "-"

    if v >= 100000000:
        return f"{v / 100000000:.2f}억"

    if v >= 10000:
        return f"{v:,.0f}"

    if v >= 1:
        return f"{v:,.2f}"

    return f"{v:.6f}"


def fmt_vol(v):
    v = number(v)

    if v is None:
        return "-"

    if v >= 1e12:
        return f"{v / 1e12:.1f}조"

    if v >= 1e8:
        return f"{v / 1e8:.0f}억"

    if v >= 1e4:
        return f"{v / 1e4:.0f}만"

    return f"{v:,.0f}"


def fmt_change(v):
    v = number(v)

    if v is None:
        return '<span class="zero">-</span>'

    if v > 0:
        return f'<span class="up">▲ +{v:.2f}%</span>'

    if v < 0:
        return f'<span class="down">▼ {v:.2f}%</span>'

    return '<span class="zero">0.00%</span>'


def fmt_stop_loss(v):
    v = number(v)
    return "-" if v is None else f"{v:g}%"


# =========================================================
# EMA 배열 배지
# =========================================================

def alignment_badge(row, candle=False):
    if not candle and USE_SIGNAL_EMA_ALIGNMENT != "Y":
        return ""

    direction = row.get("ema_alignment_direction")

    try:
        count = int(
            row.get("ema_alignment_count", 0)
        )

    except (TypeError, ValueError):
        return ""

    if direction not in ("bullish", "bearish"):
        return ""

    if not 1 <= count <= ALIGNMENT_SIGNAL_MAX_CANDLES:
        return ""

    label = (
        "정배열"
        if direction == "bullish"
        else "역배열"
    )

    css = (
        f"candle-alignment-count "
        f"candle-alignment-{direction}"

        if candle else

        f"ema-alignment-badge "
        f"ema-{direction}-badge"
    )

    return (
        f'<span class="{css}">'
        f'{label} {count}/{ALIGNMENT_SIGNAL_MAX_CANDLES}'
        f'</span>'
    )


# =========================================================
# 코인 현재가 / 시장경보
# =========================================================

def coin_subline_html(row):
    statuses = []

    for status in row.get("market_status", []):

        if status == "유의":

            statuses.append(
                '<span class="market-status-badge market-status-warning">'
                '유의 종목</span>'
            )

        elif status == "시장경보":

            statuses.append(
                '<span class="market-status-badge market-status-caution">'
                '시장경보</span>'
            )

    if "4h" in row.get("signal_timeframes", []):

        statuses.append(
            '<span class="four-hour-pass-badge">4시간 통과</span>'
        )

    status_html = ""

    if statuses:
        status_html = (
            '<span class="coin-sub-status">'
            + "".join(statuses)
            + '</span>'
        )

    return f"""
    <div class="coin-subline">
        <span class="coin-sub-price">
            현재가
            <strong>{fmt_price(row.get("current_price"))}</strong>
        </span>
        <span class="coin-sub-change">
            <strong>{fmt_change(row.get("daily_change"))}</strong>
        </span>
        {status_html}
    </div>
    """


# =========================================================
# 캔들 HTML
# =========================================================

def candle_icon_html(candle):
    try:

        o, h, l, c = [
            float(candle[key])
            for key in ("open", "high", "low", "close")
        ]

    except Exception:
        return '<div class="candle-pattern-visual empty">—</div>'

    if any(pd.isna(v) for v in (o, h, l, c)):
        return '<div class="candle-pattern-visual empty">—</div>'

    if h < l or h < max(o, c) or l > min(o, c):
        return '<div class="candle-pattern-visual empty">—</div>'

    direction = (
        "bullish"
        if c > o
        else "bearish"
        if c < o
        else "neutral"
    )

    candle_range = h - l

    if candle_range == 0:
        top = 12
        height = 3

    else:

        top = (
            (h - max(o, c))
            / candle_range * 27
        )

        height = (
            abs(c - o)
            / candle_range * 27
        )

    top = max(0, min(27, top))
    height = max(1, min(27 - top, height))

    return f"""
    <div class="candle-pattern-visual actual-candle">
        <div class="mini-candle {direction}">
            <span class="wick"></span>
            <span
                class="body"
                style="top:{top:.2f}px;height:{height:.2f}px;"
            ></span>
        </div>
    </div>
    """


def candle_change_html(v):
    v = number(v)

    if v is None:
        css, text = "none", "-"

    elif v > 0:
        css, text = "up", f"+{v:.2f}%"

    elif v < 0:
        css, text = "down", f"{v:.2f}%"

    else:
        css, text = "zero", "0.00%"

    return (
        f'<div class="candle-change candle-change-{css}">'
        f'{text}</div>'
    )


def rsi_html(v):
    v = number(v)

    if v is None:
        return '<div class="rsi-value rsi-unavailable">RSI -</div>'

    css = (
        "low"
        if v <= 50
        else "middle"
        if v < 70
        else "high"
    )

    return f'<div class="rsi-value rsi-{css}">RSI {v:.1f}</div>'


def candle_trade_value_html(v, currency="원"):
    text = (
        "-"
        if number(v) is None
        else f"{fmt_vol(v)} {currency}"
    )

    return f'<div class="candle-trade-value">{text}</div>'


# =========================================================
# 매수 버튼 데이터 속성
# =========================================================

def buy_button_attributes(
    market,
    timeframe,
    candle_start
):
    market = html.escape(
        str(market),
        quote=True
    )

    timeframe = html.escape(
        str(timeframe),
        quote=True
    )

    start = html.escape(
        candle_time_key(candle_start),
        quote=True
    )

    return (
        f'data-market="{market}" '
        f'data-timeframe="{timeframe}" '
        f'data-candle-start="{start}"'
    )


# =========================================================
# 자동 시장가 매수 제어판
# =========================================================

def auto_buy_panel():
    info = get_auto_buy_info()

    enabled = info["enabled"]

    available = (
        USE_BUY_WEBHOOK == "Y"
        and USE_UPBIT == "Y"
        and bool(ORDER_DASHBOARD_PASSWORD)
    )

    status = "ON" if enabled else "OFF"

    status_css = (
        "auto-on"
        if enabled
        else "auto-off"
    )

    panel_css = (
        "auto-panel-active"
        if enabled
        else "auto-panel-inactive"
    )

    if enabled and available:

        description = (
            f"{get_auto_buy_ema_text()} "
            "신규 골든크로스 · 기존 매수 기록 중복 차단"
        )

    elif enabled:
        description = "설정 ON · 매수 기능 비활성화"

    else:
        description = "자동 시장가 매수 중지"

    active = ", ".join(
        get_timeframe_label(tf)
        for tf in get_active_timeframes()
    ) or "미설정"

    on_disabled = (
        "disabled"
        if enabled or not available
        else ""
    )

    off_disabled = (
        "disabled"
        if not enabled or not ORDER_DASHBOARD_PASSWORD
        else ""
    )

    return f"""
    <section class="auto-buy-panel {panel_css}">

        <div class="auto-buy-header">
            <div class="auto-buy-title">
                자동 시장가 매수
                <span class="auto-timeframe">{active}봉</span>
            </div>

            <span class="auto-state {status_css}">
                <span class="state-dot"></span>
                {status}
            </span>
        </div>

        <div class="auto-buy-grid">
            <div class="auto-stat">
                <span>손절률</span>
                <strong class="down">
                    {AUTO_BUY_STOP_LOSS}%
                </strong>
            </div>

            <div class="auto-stat">
                <span>전송중</span>
                <strong class="yellow">
                    {info["sending"]}건
                </strong>
            </div>

            <div class="auto-stat">
                <span>매수완료</span>
                <strong class="up">
                    {info["completed"]}건
                </strong>
            </div>
        </div>

        <div class="auto-buy-buttons">
            <button
                type="button"
                class="auto-control auto-enable"
                data-auto-buy-toggle="1"
                {on_disabled}
            >
                자동매수 ON
            </button>

            <button
                type="button"
                class="auto-control auto-disable"
                data-auto-buy-toggle="0"
                {off_disabled}
            >
                자동매수 OFF
            </button>
        </div>

        <div class="auto-buy-description">
            <span>{description}</span>
            <span>
                {UPDATE_MINUTES}분 감시 · 미전송 {info["failed"]}건
            </span>
        </div>

    </section>
    """


# =========================================================
# 시간봉별 공통 수동 매수 영역
# =========================================================

def common_buy_buttons_html(
    market,
    timeframe,
    analysis,
    reservation_states=None
):
    candles = analysis.get(
        "last_three_patterns"
    ) or []

    if not market or not candles:
        return ""

    reservation_states = (
        reservation_states
        if reservation_states is not None
        else {}
    )

    now = datetime.now(KST)

    start = get_candle_start(
        now,
        timeframe
    )

    start_key = candle_time_key(start)

    end = start + timedelta(
        minutes=TIMEFRAME_MINUTES[timeframe]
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
    source = reservation.get("source", "manual")

    current_candle = next(
        (
            c for c in reversed(candles)
            if c["start"] == start
        ),
        None
    )

    enabled = (
        USE_BUY_WEBHOOK == "Y"
        and USE_UPBIT == "Y"
        and bool(ORDER_DASHBOARD_PASSWORD)
    )

    reserve_allowed = (
        enabled
        and current_candle is not None
        and status in (None, "cancelled")
    )

    market_allowed = enabled

    attributes = buy_button_attributes(
        market,
        timeframe,
        start
    )

    reserve_css = "reserve-buy-button"
    reserve_text = "예약매수"

    if status == "pending":

        reserve_css = "reserve-complete-button"

        reserve_text = (
            "자동예약 완료"
            if source == "auto"
            else "예약완료"
        )

    elif status == "sending":
        reserve_css = "reserve-complete-button"
        reserve_text = "전송중"

    elif status == "sent":
        reserve_css = "reserve-sent-button"
        reserve_text = "매수완료"

    elif status in ("unknown", "interrupted"):
        reserve_css = "reserve-error-button"
        reserve_text = "처리중단"

    elif status == "failed":
        reserve_css = "reserve-error-button"
        reserve_text = "매수미전송"

    numbers = "".join(
        f"""
        <button
            type="button"
            class="stop-loss-button"
            data-stop-loss="{n}"
            aria-pressed="false"
            {"" if enabled else "disabled"}
        >
            {n}
        </button>
        """
        for n in STOP_LOSS_OPTIONS
    )

    reservation_note = (
        f'예약마감 {end.strftime("%m/%d %H:%M")} · KST'
    )

    if current_candle is None:

        reservation_note = (
            "현재 진행 캔들 조회 대기 · 예약매수 불가"
        )

    elif status == "pending":

        saved = reservation.get("stop_loss")

        saved_text = (
            fmt_stop_loss(saved)
            if saved is not None
            else "기존 종가 변동률 방식"
        )

        source_text = (
            "자동예약"
            if source == "auto"
            else "수동예약"
        )

        reservation_note = (
            f"{source_text} 대기 · "
            f"손절 {saved_text} · "
            f'{end.strftime("%m/%d %H:%M")} 마감'
        )

    return f"""
    <div class="common-buy-panel" data-selected-stop="">

        <div class="stop-loss-heading">
            <strong>손절률 %</strong>

            <span
                class="stop-loss-selected"
                aria-live="polite"
            >
                미선택
            </span>
        </div>

        <div class="stop-loss-grid">
            {numbers}
        </div>

        <div class="common-buy-actions">

            <button
                type="button"
                class="candle-buy-button market-buy-button"
                data-action="market"
                data-available="{int(market_allowed)}"
                {attributes}
                disabled
            >
                시장가 매수
            </button>

            <button
                type="button"
                class="candle-buy-button {reserve_css}"
                data-action="reserve"
                data-available="{int(reserve_allowed)}"
                {attributes}
                disabled
            >
                {reserve_text}
            </button>

        </div>

        <div class="common-buy-note">
            {html.escape(reservation_note)}
        </div>

    </div>
    """


# =========================================================
# 최근 캔들 표시
# =========================================================

def last_three_pattern_html(
    row,
    trade_currency="원"
):
    candles = (
        row.get("last_three_patterns")
        or []
    )[-DISPLAY_CANDLE_COUNT:]

    boxes = []

    for i, candle in enumerate(candles):

        parts = (
            candle.get("label")
            or "-"
        ).split(" ", 1)

        date = html.escape(parts[0])

        clock = (
            html.escape(parts[1])
            if len(parts) > 1
            else ""
        )

        live = (
            '<span class="candle-live">진행</span>'

            if i == len(candles) - 1
            and candle.get("active")

            else ""
        )

        classes = []

        for kind in ("golden", "death"):

            if any(
                candle.get(
                    f"ema_{kind}_cross_{fast}_{slow}"
                ) is True
                for fast, slow in get_ema_pairs()
            ):
                classes.append(
                    f"ema-{kind}-cross-card"
                )

        if candle.get("rsi_bullish_breakout") is True:

            classes.append(
                "rsi-bullish-breakout-card"
            )

        elif candle.get("rsi_bearish_breakout") is True:

            classes.append(
                "rsi-bearish-breakout-card"
            )

        card_class = " ".join(classes)

        boxes.append(f"""
        <div class="three-candle-item {card_class}">

            <div class="three-candle-label">
                <div class="candle-date">{date}</div>
                <div class="candle-time">{clock} {live}</div>
                {alignment_badge(candle, candle=True)}
            </div>

            <div class="three-candle-pattern">
                <div class="candle-display-row">
                    <div class="pattern-box actual-single-candle">
                        {candle_icon_html(candle)}
                    </div>
                </div>
            </div>

            <div class="three-candle-change">
                {candle_change_html(candle.get("change"))}
            </div>

            <div class="three-candle-rsi">
                {rsi_html(candle.get("rsi"))}
            </div>

            <div class="three-candle-volume">
                {candle_trade_value_html(
                    candle.get("trade_value"),
                    trade_currency
                )}
            </div>

        </div>
        """)

    count = max(1, len(candles))

    return (
        '<div class="three-candle-list" '
        f'style="grid-template-columns:'
        f'repeat({count},minmax(0,1fr));">'
        + "".join(boxes)
        + "</div>"
    )


# =========================================================
# 시장가 매수 전체 기록
# =========================================================

def market_buy_section(market_buy_records):
    if not market_buy_records:
        return ""

    status_labels = {
        "preparing": "매수준비중",
        "sending": "매수전송중",
        "sent": "매수완료",
        "unknown": "처리중단",
        "interrupted": "처리중단",
        "failed": "매수미전송"
    }

    boxes = []

    completed_count = sum(
        row["status"] == "sent"
        for row in market_buy_records
    )

    auto_count = sum(
        row.get("stop_loss_mode") == "auto"
        for row in market_buy_records
    )

    for row in market_buy_records:

        market = row["market"]
        timeframe = row["timeframe"]
        status = row["status"]

        start = datetime.fromisoformat(
            row["candle_start"]
        )

        requested_at = html.escape(
            str(row.get("created_at") or "-")
        )

        updated_at = html.escape(
            str(row.get("updated_at") or "-")
        )

        stop_loss = (
            row.get("stop_loss")
            if row.get("stop_loss_ready", 1) == 1
            else None
        )

        automatic = (
            row.get("stop_loss_mode") == "auto"
        )

        manual = (
            row.get("stop_loss_mode")
            in ("manual", "auto")
        )

        source_badge = (
            '<span class="auto-source-badge">자동</span>'

            if automatic else

            '<span class="manual-source-badge">수동</span>'
        )

        stop_label = (
            "손절" if manual else "변동률"
        )

        stop_text = (
            fmt_stop_loss(stop_loss)
            if manual
            else fmt_change(stop_loss)
        )

        candle_label = (
            "요청 캔들"
            if manual
            else "선택 캔들"
        )

        request_id = html.escape(
            str(row["request_id"]),
            quote=True
        )

        attributes = buy_button_attributes(
            market,
            timeframe,
            start
        )

        delete_disabled = (
            ""
            if ORDER_DASHBOARD_PASSWORD
            else "disabled"
        )

        status_text = html.escape(
            status_labels.get(status, status)
        )

        error_html = ""

        if status == "failed" and row.get("error_message"):

            error_message = str(
                row["error_message"]
            )

            if not error_message.startswith("웹훅"):

                error_html = (
                    '<div class="reservation-error">'
                    + html.escape(error_message)
                    + '</div>'
                )

        if status == "sent":

            item_css = (
                "reservation-item "
                "market-buy-history-item"
            )

            status_css = "buy-completed-badge"

        elif status in ("preparing", "sending"):

            item_css = (
                "reservation-item "
                "market-buy-pending-item"
            )

            status_css = (
                "buy-completed-badge "
                "buy-pending-badge"
            )

        elif status in ("unknown", "interrupted"):

            item_css = (
                "reservation-item "
                "market-buy-pending-item"
            )

            status_css = (
                "buy-completed-badge "
                "buy-unknown-badge"
            )

        else:

            item_css = (
                "reservation-item "
                "market-buy-failed-item"
            )

            status_css = (
                "buy-completed-badge "
                "buy-failed-badge"
            )

        if automatic:
            item_css += " auto-reservation-item"

        delete_html = ""

        if status in ("sent", "failed"):

            delete_html = f"""
            <button
                type="button"
                class="candle-buy-button history-delete-button"
                data-action="delete_market"
                data-request-id="{request_id}"
                {attributes}
                {delete_disabled}
            >
                삭제
            </button>
            """

        completed_html = ""

        if status == "sent":

            completed_html = (
                f'<span>완료 {updated_at}</span>'
            )

        elif status in ("unknown", "interrupted", "failed"):

            completed_html = (
                f'<span>처리 {updated_at}</span>'
            )

        boxes.append(f"""
        <div class="{item_css}">

            <div class="reservation-info">

                <div class="reservation-title">
                    <strong>
                        {html.escape(market.replace("KRW-", ""))}
                    </strong>

                    {source_badge}

                    <span>
                        {get_timeframe_label(timeframe)}
                    </span>

                    <span class="yellow">
                        {stop_label} {stop_text}
                    </span>
                </div>

                <div class="reservation-time">
                    {candle_label} {start.strftime("%m/%d %H:%M")}
                </div>

                <div class="buy-history-detail">
                    <span>요청 {requested_at}</span>
                    {completed_html}
                </div>

                {error_html}

            </div>

            <div class="buy-history-actions">
                <span class="{status_css}">
                    {status_text}
                </span>
                {delete_html}
            </div>

        </div>
        """)

    return f"""
    <section class="reservation-panel market-buy-history-panel">

        <div class="panel-heading">

            <div class="heading-title">
                <span class="heading-mark market-buy-history-mark"></span>
                시장가 매수

                <span class="heading-count">
                    전체 {len(market_buy_records)}
                </span>

                <span class="heading-count auto-count">
                    자동 {auto_count}
                </span>

                <span class="heading-count">
                    완료 {completed_count}
                </span>
            </div>

            <span class="update-time">
                전송 시도 기준
            </span>

        </div>

        {''.join(boxes)}

    </section>
    """


# =========================================================
# 예약매수 관리 영역
# =========================================================

def reservation_section(reservation_states):
    reservations = [
        row
        for row in reservation_states.values()

        if row["status"] in (
            "pending",
            "sending",
            "sent",
            "unknown",
            "interrupted",
            "failed"
        )

        and not (
            row["status"] in ("sent", "failed")
            and row.get("hidden", 0) == 1
        )
    ]

    if not reservations:
        return ""

    active_reservations = [
        row for row in reservations
        if row["status"] != "sent"
    ]

    completed_reservations = [
        row for row in reservations
        if row["status"] == "sent"
    ]

    active_reservations.sort(
        key=lambda x: x["candle_end"]
    )

    completed_reservations.sort(
        key=lambda x: x["updated_at"],
        reverse=True
    )

    reservations = (
        active_reservations
        + completed_reservations
    )

    pending_count = sum(
        row["status"] == "pending"
        for row in reservations
    )

    auto_pending_count = sum(
        row["status"] == "pending"
        and row.get("source") == "auto"
        for row in reservations
    )

    completed_count = len(completed_reservations)

    status_labels = {
        "pending": "예약대기",
        "sending": "전송중",
        "sent": "예약매수완료",
        "unknown": "처리중단",
        "interrupted": "처리중단",
        "failed": "매수미전송"
    }

    boxes = []

    for row in reservations:

        market = row["market"]
        timeframe = row["timeframe"]

        start = datetime.fromisoformat(
            row["candle_start"]
        )

        end = datetime.fromisoformat(
            row["candle_end"]
        )

        status = row["status"]
        source = row.get("source", "manual")

        label = status_labels.get(
            status,
            status
        )

        attributes = buy_button_attributes(
            market,
            timeframe,
            start
        )

        source_badge = (
            '<span class="auto-source-badge">자동</span>'

            if source == "auto" else

            '<span class="manual-source-badge">수동</span>'
        )

        cancel_disabled = (
            ""
            if status == "pending"
            and ORDER_DASHBOARD_PASSWORD
            else "disabled"
        )

        delete_disabled = (
            ""
            if ORDER_DASHBOARD_PASSWORD
            else "disabled"
        )

        error_html = ""

        if status in ("pending", "failed") and row.get(
            "error_message"
        ):

            error_message = str(
                row["error_message"]
            )

            if not error_message.startswith("웹훅"):

                error_html = (
                    '<div class="reservation-error">'
                    + html.escape(error_message)
                    + '</div>'
                )

        stop = row.get("stop_loss")
        stop_html = ""

        if stop is not None:

            stop_html = (
                f'<span class="yellow">'
                f'손절 {fmt_stop_loss(stop)}</span>'
            )

        elif status in ("pending", "sending"):

            stop_html = (
                '<span class="legacy-stop">'
                '기존 종가 변동률 방식</span>'
            )

        completed_html = ""

        status_html = (
            f'<span class="reservation-status">'
            f'{html.escape(label)}</span>'
        )

        if status in ("sent", "failed"):

            processed_at = html.escape(
                str(row.get("updated_at") or "-")
            )

            time_label = (
                "완료" if status == "sent" else "처리"
            )

            change_html = ""

            if stop is None:

                change_html = f"""
                <span>
                    종가 변동률:
                    {fmt_change(row.get("final_change"))}
                </span>
                """

            completed_html = f"""
            <div class="buy-history-detail">
                <span>
                    {time_label} {processed_at}
                </span>
                {change_html}
            </div>
            """

            status_html = ""

            badge_css = (
                "buy-completed-badge"

                if status == "sent" else

                "buy-completed-badge buy-failed-badge"
            )

            action_html = f"""
            <div class="buy-history-actions">

                <span class="{badge_css}">
                    {html.escape(label)}
                </span>

                <button
                    type="button"
                    class="candle-buy-button history-delete-button"
                    data-action="delete_reservation"
                    {attributes}
                    {delete_disabled}
                >
                    삭제
                </button>

            </div>
            """

        else:

            action_html = f"""
            <button
                type="button"
                class="candle-buy-button reserve-cancel-button reservation-list-cancel"
                data-action="cancel"
                {attributes}
                {cancel_disabled}
            >
                예약취소
            </button>
            """

        if status == "sent":

            item_css = (
                "reservation-item "
                "reservation-completed-item"
            )

        elif status == "failed":

            item_css = (
                "reservation-item "
                "market-buy-failed-item"
            )

        else:
            item_css = "reservation-item"

        if source == "auto":
            item_css += " auto-reservation-item"

        boxes.append(f"""
        <div class="{item_css}">

            <div class="reservation-info">

                <div class="reservation-title">

                    <strong>
                        {html.escape(market.replace("KRW-", ""))}
                    </strong>

                    {source_badge}

                    <span>
                        {get_timeframe_label(timeframe)}
                    </span>

                    {stop_html}
                    {status_html}

                </div>

                <div class="reservation-time">
                    {start.strftime("%m/%d %H:%M")}
                    ~
                    {end.strftime("%m/%d %H:%M")}
                </div>

                {completed_html}
                {error_html}

            </div>

            {action_html}

        </div>
        """)

    return f"""
    <section class="reservation-panel">

        <div class="panel-heading">

            <div class="heading-title">

                <span class="heading-mark reservation-mark"></span>

                예약매수

                <span class="heading-count reservation-count">
                    대기 {pending_count}
                </span>

                <span class="heading-count auto-count">
                    자동 {auto_pending_count}
                </span>

                <span class="heading-count">
                    완료 {completed_count}
                </span>

            </div>

            <span class="update-time">종가 실행</span>

        </div>

        {''.join(boxes)}

    </section>
    """


# =========================================================
# SIGNAL 체크리스트
# =========================================================

def pass_badge(passed, prefix=""):
    css = "pass" if passed else "fail"

    text = "통과" if passed else "미통과"

    return (
        f'<span class="timeframe-{css}">'
        f'{prefix}SIGNAL {text}</span>'
    )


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

    condition_map = {
        key: (label, use)
        for key, label, use in get_signal_conditions()
    }

    items = []

    for key in (
        "daily_change",
        "rsi_range",
        "volume_compare"
    ):

        label, use = condition_map[key]

        if use == "Y":
            items.append((key, label))

    if any(
        use == "Y"
        for _, _, use in get_ema_settings()
    ):

        if USE_SIGNAL_EMA_ALIGNMENT == "Y":

            items.append((
                "ema_alignment",
                get_ema_condition_text()
            ))

            if USE_SIGNAL_EMA_ALIGNMENT_COUNT_CHECKLIST == "Y":

                items.append((
                    "ema_alignment_count",
                    f"EMA 배열 카운팅 "
                    f"{ALIGNMENT_SIGNAL_MIN_CANDLES}~"
                    f"{ALIGNMENT_SIGNAL_MAX_CANDLES}"
                ))

    if USE_SIGNAL_EMA_BEARISH_BULLISH == "Y":

        for fast, slow in get_ema_pairs():

            items.append((
                f"ema_cross_{fast}_{slow}",
                f"최근 {DISPLAY_CANDLE_COUNT}개 봉 "
                f"EMA{fast} ↔ EMA{slow} 골든크로스 발생"
            ))

    if not items:
        return ""

    boxes = []

    for key, label in items:

        value = checks.get(key)

        if value is True:
            symbol = "✓"
            css = "check-pass"
            text = "통과"

        elif value is False:
            symbol = "✕"
            css = "check-fail"
            text = "미통과"

        else:
            symbol = "-"
            css = "check-unknown"
            text = "확인불가"

        boxes.append(f"""
        <div class="checklist-item">
            <span class="checklist-symbol {css}">
                {symbol}
            </span>

            <span class="checklist-label">
                {html.escape(label)}
            </span>

            <span class="checklist-status {css}">
                {text}
            </span>
        </div>
        """)

    passed = timeframe in row.get(
        "signal_timeframes",
        []
    )

    return f"""
    <div class="signal-checklist">

        <div class="checklist-heading">
            {get_timeframe_label(timeframe)} 체크리스트
            {pass_badge(passed, "이 시간봉 ")}
        </div>

        <div class="checklist-grid">
            {''.join(boxes)}
        </div>

    </div>
    """


# =========================================================
# 공통 거래대금 HTML
# =========================================================

def volume_grid_html(row, css, btc=False):
    items = [
        ("-2일", "volume_today"),
        ("-1일", "volume_prev_day"),
        ("24H", "volume_24h")
    ]

    boxes = []

    for label, key in items:

        if btc:
            label += " 거래대금"

        value = fmt_vol(row.get(key))

        currency = " 💲" if btc else ""

        boxes.append(f"""
        <div>
            <span>{label}</span>
            <strong>{value}{currency}</strong>
        </div>
        """)

    return f"""
    <div class="{css}">
        {''.join(boxes)}
    </div>
    """


# =========================================================
# 시간봉별 캔들 섹션
# =========================================================

def timeframe_candle_section(
    row,
    timeframe,
    analysis,
    reservation_states=None
):
    label = get_timeframe_label(timeframe)

    passed = timeframe in row.get(
        "signal_timeframes",
        []
    )

    return f"""
    <div class="timeframe-analysis">

        <div class="timeframe-analysis-heading">

            <strong>{label}봉</strong>

            {pass_badge(passed)}

            {alignment_badge(analysis)}

            <span class="candle-heading-meta">
                최근 {DISPLAY_CANDLE_COUNT}봉 · RSI({RSI_PERIOD})
            </span>

        </div>

        {signal_checklist_html(row, timeframe, analysis)}

        <div class="three-candle-section">

            {last_three_pattern_html(analysis)}

            {common_buy_buttons_html(
                row.get("market"),
                timeframe,
                analysis,
                reservation_states
            )}

        </div>

    </div>
    """


# =========================================================
# BTC 시황 HTML
# =========================================================

def btc_html():
    sections = []

    active = get_active_timeframes()

    for timeframe in active:

        analysis = latest_btc_timeframe_data.get(
            timeframe
        )

        if not analysis:
            continue

        sections.append(f"""
        <div class="btc-candle-section">

            <div class="btc-candle-heading">

                <strong>
                    {get_timeframe_label(timeframe)}봉
                </strong>

                {alignment_badge(analysis)}

                <span class="candle-heading-meta">
                    최근 {DISPLAY_CANDLE_COUNT}봉 · RSI({RSI_PERIOD})
                </span>

            </div>

            {last_three_pattern_html(analysis, "💲")}

        </div>
        """)

    if not active:

        sections.append("""
        <div class="signal-empty">
            BTC 표시 시간봉이 설정되지 않았습니다.
        </div>
        """)

    return f"""
    <section class="btc-panel">

        <div class="btc-top">
            <div class="btc-label">
                <span class="btc-logo">₿</span>
                <strong>BTC / USDT</strong>
                <span class="market-tag">OKX</span>
            </div>

            <span class="update-time">KST</span>
        </div>

        <div class="btc-main">
            <div class="btc-price">
                {fmt_price(latest_btc_okx_price)}
            </div>

            <div class="btc-change">
                {fmt_change(latest_btc_daily_change)}
            </div>
        </div>

        {volume_grid_html(
            latest_btc_volume_data,
            "btc-volume-grid",
            btc=True
        )}

        {''.join(sections)}

    </section>
    """


# =========================================================
# SIGNAL / TOP 공통 코인 카드
# =========================================================

def coin_card(
    row,
    signal=False,
    reservation_states=None
):
    timeframes = (
        row.get("signal_timeframes", [])
        if signal
        else get_active_timeframes()
    )

    sections = []

    for timeframe in timeframes:

        analysis = row.get(
            "timeframe_analyses", {}
        ).get(timeframe)

        if analysis:

            sections.append(
                timeframe_candle_section(
                    row,
                    timeframe,
                    analysis,
                    reservation_states
                )
            )

    if signal:

        card_css = "signal-card"
        head_css = "signal-card-top"
        rank_css = "signal-rank"
        identity_css = "signal-identity"
        volume_css = "signal-volume-grid"
        tag = "div"

    else:

        card_css = "coin-card"
        head_css = "coin-head"
        rank_css = "rank"
        identity_css = "coin-title"
        volume_css = "volume-summary"
        tag = "article"

    rank = row.get(
        "volume_rank" if signal else "rank",
        "-"
    )

    return f"""
    <{tag} class="{card_css}">

        <div class="{head_css}">

            <div class="{identity_css}">

                <span class="{rank_css}">#{rank}</span>

                <div class="coin-name-block">

                    <b class="signal-coin-name">
                        {html.escape(row["name"])}
                    </b>

                    {coin_subline_html(row)}

                </div>

            </div>

        </div>

        {volume_grid_html(row, volume_css)}

        {''.join(sections)}

    </{tag}>
    """


# =========================================================
# SIGNAL 영역
# =========================================================

def signal_section(reservation_states=None):
    active = get_active_timeframes()

    conditions = [
        label
        for _, label, use in get_signal_conditions()
        if use == "Y"
    ]

    if not active:

        body = """
        <div class="signal-empty">
            SIGNAL 시간봉 설정이 없습니다.
        </div>
        """

    elif not conditions:

        body = """
        <div class="signal-empty">
            활성화된 SIGNAL 조건이 없습니다.
        </div>
        """

    elif not latest_signal_data:

        body = """
        <div class="signal-empty">
            현재 SIGNAL 종목 없음
        </div>
        """

    else:

        body = "".join(
            coin_card(
                row,
                signal=True,
                reservation_states=reservation_states
            )
            for row in latest_signal_data
        )

    timeframe_text = ", ".join(
        get_timeframe_label(x)
        for x in active
    )

    if conditions:

        texts = [
            "시간봉별 활성 조건 모두 통과",
            *conditions
        ]

    else:
        texts = ["활성화된 SIGNAL 조건 없음"]

    texts.extend([
        f"검사 시간봉: {timeframe_text}",
        "활성 시간봉 중 하나라도 통과하면 SIGNAL 선정"
    ])

    condition_html = "".join(
        f"<span>{html.escape(text)}</span>"
        for text in texts
    )

    return f"""
    <section class="signal-panel">

        <div class="panel-heading">

            <div class="heading-title">

                <span class="heading-mark signal-mark"></span>

                SIGNAL

                <span class="heading-count">
                    {len(latest_signal_data)}
                </span>

            </div>

            <span class="update-time">
                {timeframe_text} · TOP {TOP_N}
            </span>

        </div>

        <div class="signal-condition">
            {condition_html}
        </div>

        <div class="signal-list">
            {body}
        </div>

    </section>
    """


# =========================================================
# TOP 거래대금 영역
# =========================================================

def ranking_section(reservation_states=None):
    if latest_upbit_data:

        cards = "".join(
            coin_card(
                row,
                reservation_states=reservation_states
            )
            for row in latest_upbit_data
        )

    else:

        cards = f"""
        <div class="signal-empty">
            현재 거래대금 TOP{TOP_N} 데이터 없음
        </div>
        """

    return f"""
    <section class="ranking-panel">

        <div class="panel-heading">

            <div class="heading-title">
                <span class="heading-mark reservation-mark"></span>
                RANKING
                <span>TOP {TOP_N}</span>
            </div>

            <span class="update-time">
                업비트 거래대금 순
            </span>

        </div>

        {cards}

    </section>
    """


# =========================================================
# 컴팩트 대시보드 CSS
# =========================================================

CSS = """

:root {
    color-scheme:dark;
    --bg:#080e17;
    --panel:#111c28;
    --panel2:#182536;
    --panel3:#0b1420;
    --line:#29394b;
    --line-soft:#213043;
    --text:#edf2f7;
    --muted:#94a3b8;
    --green:#35d6a0;
    --red:#ff7485;
    --yellow:#e8c56e;
    --blue:#60a5fa;
    --green-soft:rgba(53,214,160,.10);
    --red-soft:rgba(255,116,133,.10);
    --fs-main:15px;
    --fs-section:12px;
    --fs-coin:14px;
    --fs-value:12px;
    --fs-content:11px;
    --fs-small:10px;
    --fs-tiny:9px;
}

* {box-sizing:border-box;}

html {
    min-height:100%;
    background:var(--bg);
    -webkit-text-size-adjust:100%;
}

body {
    width:100%;
    max-width:1000px;
    min-height:100vh;
    margin:0 auto;
    padding:7px;
    background:var(--bg);
    color:var(--text);
    font-family:-apple-system,BlinkMacSystemFont,
        "Noto Sans KR","Malgun Gothic",Arial,sans-serif;
    font-size:var(--fs-content);
    line-height:1.25;
    letter-spacing:-.2px;
}

button {font-family:inherit;}
section {margin-bottom:6px;}
.up {color:var(--green)!important;font-weight:900;}
.down {color:var(--red)!important;font-weight:900;}
.yellow {color:var(--yellow)!important;}
.zero {color:var(--muted);font-weight:700;}


/* 상단 타이틀 */

.dashboard-header {
    display:flex;
    align-items:center;
    justify-content:space-between;
    gap:6px;
    margin-bottom:6px;
    padding:4px 1px 6px;
    border-bottom:1px solid var(--line);
}

.dashboard-brand {
    display:flex;
    align-items:center;
    gap:5px;
    min-width:0;
}

.dashboard-logo {
    width:25px;
    height:25px;
    flex:0 0 25px;
    display:flex;
    align-items:center;
    justify-content:center;
    background:#11342c;
    color:var(--green);
    border:1px solid #24674f;
    border-radius:5px;
    font-size:15px;
    font-weight:900;
}

.dashboard-title {
    margin:0;
    color:#f1f5f9;
    font-size:var(--fs-main);
    font-weight:900;
    letter-spacing:-.5px;
    line-height:1.1;
}

.dashboard-subtitle {
    margin-top:3px;
    color:var(--muted);
    font-size:var(--fs-tiny);
}

.dashboard-status {
    display:flex;
    flex-direction:column;
    align-items:flex-end;
    gap:2px;
    flex:0 0 auto;
}

.server-status {
    display:inline-flex;
    align-items:center;
    gap:4px;
    padding:2px 5px;
    color:var(--green);
    background:#142e28;
    border:1px solid #245343;
    border-radius:3px;
    font-size:8px;
    font-weight:900;
}

.server-status.waiting {
    color:var(--yellow);
    background:#31291b;
    border-color:#6a5734;
}

.status-dot,.state-dot,.heading-mark {
    display:inline-block;
    width:5px;
    height:5px;
    background:currentColor;
    border-radius:50%;
}

.dashboard-time {
    color:var(--muted);
    font-size:var(--fs-tiny);
}


/* BTC 시황 */

.btc-panel {
    padding:7px;
    background:linear-gradient(135deg,#182738,#101a27);
    border:1px solid #304458;
    border-radius:6px;
    overflow:hidden;
}

.btc-top,.btc-main {
    display:flex;
    align-items:center;
    justify-content:space-between;
    gap:5px;
}

.btc-top {margin-bottom:4px;}

.btc-label {
    display:flex;
    align-items:center;
    gap:5px;
    color:var(--text);
    font-size:var(--fs-section);
    font-weight:900;
}

.btc-logo {
    width:22px;
    height:22px;
    display:flex;
    align-items:center;
    justify-content:center;
    color:#fff;
    background:#f5a623;
    border-radius:50%;
    font-size:16px;
    font-weight:900;
}

.market-tag {
    padding:2px 4px;
    background:#26384b;
    color:#b8c7d8;
    border-radius:3px;
    font-size:8px;
    font-weight:900;
}

.btc-price {
    color:#f1f5f9;
    font-size:23px;
    font-weight:900;
    letter-spacing:-.6px;
    font-variant-numeric:tabular-nums;
}

.btc-change {
    font-size:13px;
    font-weight:900;
}

.btc-candle-section {
    margin-top:6px;
    padding-top:5px;
    border-top:1px solid var(--line);
}


/* 자동 시장가 매수 */

.auto-buy-panel {
    padding:7px;
    background:var(--panel);
    border:1px solid var(--line);
    border-radius:6px;
    overflow:hidden;
}

.auto-panel-active {
    border-color:#28765b;
    background:linear-gradient(145deg,#132b29,#131e2d 65%);
}

.auto-panel-inactive {
    border-color:#394451;
}

.auto-buy-header {
    display:flex;
    align-items:center;
    justify-content:space-between;
    gap:5px;
    margin-bottom:5px;
}

.auto-buy-title {
    display:flex;
    align-items:center;
    gap:5px;
    color:#f1f5f9;
    font-size:var(--fs-section);
    font-weight:900;
}

.auto-timeframe {
    color:var(--muted);
    font-size:var(--fs-tiny);
    font-weight:700;
}

.auto-state {
    display:inline-flex;
    align-items:center;
    justify-content:center;
    gap:4px;
    min-width:45px;
    min-height:20px;
    padding:2px 6px;
    border-radius:4px;
    font-size:10px;
    font-weight:900;
}

.auto-on {
    color:#66edb8;
    background:#174a39;
    border:1px solid #35d6a0;
}

.auto-off {
    color:#ff8794;
    background:#382630;
    border:1px solid #744553;
}

.auto-buy-grid {
    display:grid;
    grid-template-columns:repeat(3,minmax(0,1fr));
    gap:4px;
}

.auto-stat {
    min-width:0;
    min-height:42px;
    display:flex;
    flex-direction:column;
    align-items:center;
    justify-content:center;
    gap:3px;
    padding:3px;
    background:var(--panel3);
    border:1px solid var(--line);
    border-radius:4px;
}

.auto-stat > span {
    color:var(--muted);
    font-size:var(--fs-tiny);
    font-weight:700;
}

.auto-stat strong {
    font-size:15px;
    font-weight:900;
    line-height:1.1;
}

.auto-buy-buttons {
    display:grid;
    grid-template-columns:1fr 1fr;
    gap:4px;
    margin-top:5px;
}

.auto-control {
    min-height:32px;
    padding:3px;
    appearance:none;
    -webkit-appearance:none;
    color:white;
    border-radius:4px;
    font-size:11px;
    font-weight:900;
    cursor:pointer;
    touch-action:manipulation;
}

.auto-enable {
    background:#168653;
    border:1px solid #35d6a0;
}

.auto-disable {
    background:#a83242;
    border:1px solid #ff7485;
}

.auto-control:disabled {
    color:#8392a5;
    background:#263344;
    border:1px solid #3b4c5e;
    cursor:default;
}

.auto-panel-active .auto-enable:disabled {
    color:#52ddb0;
    background:#143a31;
    border-color:#2e7059;
}

.auto-panel-inactive .auto-disable:disabled {
    color:#f38b99;
    background:#352630;
    border-color:#694451;
}

.auto-control:active:not(:disabled) {
    filter:brightness(1.2);
}

.auto-buy-description {
    display:flex;
    align-items:center;
    justify-content:space-between;
    flex-wrap:wrap;
    gap:3px 6px;
    margin-top:4px;
    color:var(--muted);
    font-size:var(--fs-tiny);
    font-weight:700;
}

.auto-panel-active .auto-buy-description > span:first-child {
    color:var(--green);
}


/* 공통 패널 */

.signal-panel,.reservation-panel,.coin-card,.ranking-panel {
    overflow:hidden;
    background:var(--panel);
    border:1px solid var(--line);
    border-radius:6px;
}

.panel-heading {
    display:flex;
    align-items:center;
    justify-content:space-between;
    gap:5px;
    min-height:29px;
    padding:4px 6px;
    background:var(--panel2);
    border-bottom:1px solid var(--line);
}

.heading-title {
    display:flex;
    align-items:center;
    flex-wrap:wrap;
    gap:4px;
    font-size:var(--fs-section);
    font-weight:900;
}

.heading-mark {
    color:var(--green);
    flex:0 0 5px;
}

.signal-mark {
    box-shadow:0 0 5px rgba(53,214,160,.5);
}

.reservation-mark {color:var(--yellow);}
.market-buy-history-mark {color:var(--green);}

.heading-count {
    min-width:16px;
    padding:2px 4px;
    color:var(--green);
    background:var(--green-soft);
    border-radius:3px;
    font-size:var(--fs-tiny);
    font-weight:900;
    text-align:center;
    white-space:nowrap;
}

.reservation-count {
    color:var(--yellow);
    background:rgba(232,197,110,.12);
}

.auto-count {
    color:#81d6f2;
    background:rgba(96,165,250,.15);
}

.update-time {
    flex:0 0 auto;
    color:var(--muted);
    font-size:var(--fs-tiny);
    white-space:nowrap;
}


/* 거래대금 */

.btc-volume-grid,.signal-volume-grid,.volume-summary {
    display:grid;
    grid-template-columns:repeat(3,minmax(0,1fr));
    width:100%;
    background:var(--panel3);
}

.btc-volume-grid {
    margin-top:5px;
    border:1px solid var(--line);
    border-radius:4px;
    overflow:hidden;
}

.signal-volume-grid,.volume-summary {
    border-top:1px solid var(--line-soft);
    border-bottom:1px solid var(--line-soft);
}

.btc-volume-grid > div,
.signal-volume-grid > div,
.volume-summary > div {
    min-width:0;
    min-height:34px;
    display:flex;
    flex-direction:column;
    align-items:center;
    justify-content:center;
    gap:3px;
    padding:3px 2px;
    text-align:center;
}

.btc-volume-grid > div + div,
.signal-volume-grid > div + div,
.volume-summary > div + div {
    border-left:1px solid var(--line);
}

.btc-volume-grid span,
.signal-volume-grid span,
.volume-summary span {
    color:var(--muted);
    font-size:var(--fs-tiny);
    font-weight:700;
}

.btc-volume-grid strong,
.signal-volume-grid strong,
.volume-summary strong {
    color:var(--text);
    font-size:var(--fs-value);
    font-weight:900;
    white-space:nowrap;
}

.btc-volume-grid strong {color:var(--yellow);}


/* SIGNAL 및 코인 정보 */

.signal-condition {
    display:flex;
    align-items:center;
    gap:4px;
    padding:4px 5px;
    overflow-x:auto;
    background:#101a27;
    border-bottom:1px solid var(--line);
    scrollbar-width:none;
    white-space:nowrap;
}

.signal-condition::-webkit-scrollbar {display:none;}

.signal-condition span {
    flex:0 0 auto;
    padding:2px 4px;
    color:#a9bacc;
    background:#1c2a39;
    border:1px solid #2b3c50;
    border-radius:3px;
    font-size:var(--fs-tiny);
    font-weight:700;
}

.signal-list {
    width:100%;
    padding:3px;
}

.signal-card {
    margin-bottom:4px;
    overflow:hidden;
    background:var(--panel);
    border:1px solid #344557;
    border-radius:5px;
}

.signal-card:last-child {margin-bottom:0;}

.signal-card-top,.coin-head {
    display:flex;
    align-items:center;
    justify-content:space-between;
    gap:5px;
    min-height:34px;
    padding:5px 6px;
    background:var(--panel2);
}

.signal-identity,.coin-title {
    display:flex;
    align-items:center;
    gap:5px;
    min-width:0;
    width:100%;
}

.signal-rank,.rank {
    display:inline-flex;
    align-items:center;
    justify-content:center;
    min-width:24px;
    min-height:20px;
    padding:2px 4px;
    color:var(--yellow);
    background:#302c25;
    border:1px solid #544a33;
    border-radius:3px;
    font-size:var(--fs-small);
    font-weight:900;
}

.coin-name-block {
    display:flex;
    align-items:center;
    flex-wrap:wrap;
    gap:3px 8px;
    min-width:0;
}

.signal-coin-name,.coin-title b {
    color:#f1f5f9;
    font-size:var(--fs-coin);
    font-weight:900;
    line-height:1.2;
}

.coin-subline {
    display:flex;
    align-items:center;
    flex-wrap:wrap;
    gap:3px 6px;
    color:#a8b6c7;
    font-size:var(--fs-tiny);
    font-weight:700;
}

.coin-sub-price,.coin-sub-change,.coin-sub-status {
    display:inline-flex;
    align-items:center;
    flex-wrap:wrap;
    gap:3px;
}

.coin-sub-price strong,.coin-sub-change strong {
    color:var(--text);
    font-size:12px;
    font-weight:900;
}

.coin-sub-change .up,
.coin-sub-change .down,
.coin-sub-change .zero {
    font-size:12px;
}

.coin-card {margin:4px;}

.signal-empty {
    min-height:42px;
    display:flex;
    align-items:center;
    justify-content:center;
    padding:6px;
    color:#93a4b6;
    font-size:var(--fs-content);
    text-align:center;
}


/* 유의종목 및 시장경보 */

.market-status-badge,.four-hour-pass-badge {
    display:inline-flex;
    align-items:center;
    justify-content:center;
    padding:2px 4px;
    border-radius:3px;
    font-size:var(--fs-tiny);
    font-weight:900;
    white-space:nowrap;
}

.market-status-warning {
    color:white;
    background:#b82f45;
    border:1px solid #ff7485;
}

.market-status-caution {
    color:#17130a;
    background:var(--yellow);
    border:1px solid #ffdf8a;
}


/* 시간봉 */

.timeframe-analysis {
    border-bottom:1px solid var(--line);
}

.timeframe-analysis:last-child {border-bottom:0;}

.timeframe-analysis-heading {
    min-height:25px;
    display:flex;
    align-items:center;
    flex-wrap:wrap;
    gap:4px;
    padding:3px 5px;
    background:#172332;
}

.timeframe-analysis-heading strong {
    color:var(--text);
    font-size:var(--fs-small);
    font-weight:900;
}

.candle-heading-meta {
    margin-left:auto;
    color:var(--muted);
    font-size:var(--fs-tiny);
    white-space:nowrap;
}


/* EMA 배열 배지 */

.ema-alignment-badge,
.candle-alignment-count,
.timeframe-pass,
.timeframe-fail,
.four-hour-pass-badge {
    display:inline-flex;
    align-items:center;
    justify-content:center;
    padding:2px 4px;
    border-radius:3px;
    font-size:var(--fs-tiny);
    font-weight:900;
    line-height:1.1;
    white-space:nowrap;
}

.ema-bullish-badge,
.candle-alignment-bullish,
.timeframe-pass,
.four-hour-pass-badge {
    color:var(--green);
    background:rgba(53,214,160,.12);
    border:1px solid rgba(53,214,160,.4);
}

.ema-bearish-badge,
.candle-alignment-bearish {
    color:var(--red);
    background:rgba(255,116,133,.12);
    border:1px solid rgba(255,116,133,.4);
}

.timeframe-fail {
    color:#94a3b8;
    background:rgba(148,163,184,.10);
    border:1px solid rgba(148,163,184,.25);
}

.candle-alignment-count {
    max-width:100%;
    margin-top:1px;
    padding:1px 2px;
    border-radius:2px;
    font-size:7px;
}


/* 최근 캔들 카드 */

.three-candle-section {
    padding:5px 4px;
    background:var(--panel3);
}

.three-candle-heading,.btc-candle-heading {
    display:flex;
    align-items:center;
    flex-wrap:wrap;
    gap:4px;
    margin-bottom:4px;
    color:#a9bacc;
    font-size:var(--fs-small);
    font-weight:800;
}

.three-candle-list {
    display:grid;
    width:100%;
    gap:3px;
}

.three-candle-item {
    min-width:0;
    height:108px;
    display:grid;
    grid-template-rows:29px minmax(0,1fr) 13px 14px 12px;
    row-gap:2px;
    align-items:stretch;
    padding:3px 1px;
    background:#142131;
    border:1px solid #304052;
    border-radius:4px;
    overflow:hidden;
}

.three-candle-label {
    display:flex;
    flex-direction:column;
    align-items:center;
    justify-content:center;
    min-width:0;
    min-height:0;
    width:100%;
    text-align:center;
    line-height:1.05;
    white-space:nowrap;
    overflow:hidden;
}

.candle-date {
    color:#cbd5e1;
    font-size:8px;
    font-weight:800;
}

.candle-time {
    display:flex;
    align-items:center;
    justify-content:center;
    gap:2px;
    margin-top:1px;
    color:#91a4b8;
    font-size:8px;
    font-weight:700;
}

.candle-live {
    color:var(--yellow);
    font-size:6px;
    font-weight:900;
}

.three-candle-pattern,
.three-candle-change,
.three-candle-rsi,
.three-candle-volume {
    display:flex;
    align-items:center;
    justify-content:center;
    width:100%;
    min-width:0;
    min-height:0;
    overflow:hidden;
}

.pattern-box,.candle-display-row,.candle-pattern-visual {
    display:flex;
    align-items:center;
    justify-content:center;
}

.pattern-box {
    flex:1 1 auto;
    min-width:0;
}

.candle-display-row {
    width:100%;
    height:100%;
}

.candle-pattern-visual {
    position:relative;
    width:30px;
    min-width:30px;
    height:28px;
    transform:scale(.8);
}

.mini-candle {
    position:relative;
    display:block;
    width:10px;
    height:27px;
}

.mini-candle .wick {
    position:absolute;
    top:0;
    left:50%;
    width:1px;
    height:27px;
    transform:translateX(-50%);
    background:#aab6c1;
    z-index:1;
}

.mini-candle .body {
    position:absolute;
    left:1px;
    width:8px;
    min-height:1px;
    z-index:2;
    border-radius:1px;
}

.mini-candle.bullish .body {background:var(--green);}
.mini-candle.bearish .body {background:var(--red);}
.mini-candle.neutral .body {background:#aab6c1;}


/* 캔들 변동률 및 거래대금 */

.candle-change,.candle-trade-value {
    display:flex;
    align-items:center;
    justify-content:center;
    width:100%;
    font-weight:900;
    line-height:1;
    white-space:nowrap;
    overflow:hidden;
}

.candle-change {
    height:13px;
    font-size:9px;
}

.candle-trade-value {
    height:12px;
    color:var(--yellow);
    font-size:8px;
}

.candle-change-up {color:var(--green);}
.candle-change-down {color:var(--red);}
.candle-change-zero {color:#aab9c6;}
.candle-change-none {color:#71808c;}


/* RSI */

.rsi-value {
    display:flex;
    align-items:center;
    justify-content:center;
    width:100%;
    height:14px;
    padding:1px;
    color:#aab9c6;
    background:#1b2935;
    border:1px solid #344451;
    border-radius:3px;
    font-size:8px;
    font-weight:800;
    line-height:1;
    white-space:nowrap;
}

.rsi-value.rsi-low {
    color:var(--red);
    background:rgba(255,116,133,.14);
    border-color:#a75365;
}

.rsi-value.rsi-middle {
    color:var(--green);
    background:rgba(53,214,160,.14);
    border-color:#297b60;
}

.rsi-value.rsi-high {
    color:var(--yellow);
    background:rgba(232,197,110,.14);
    border-color:#8f7849;
}

.rsi-value.rsi-unavailable {
    color:#71808c;
    background:#141e27;
    border-color:#26343f;
}


/* EMA 골든크로스 / 데드크로스 */

.three-candle-item.ema-golden-cross-card {
    background:#174c3b;
    border:1px solid var(--green);
    box-shadow:
        inset 0 0 0 1px rgba(53,214,160,.15),
        0 0 5px rgba(53,214,160,.16);
}

.ema-golden-cross-card .candle-date,
.ema-golden-cross-card .candle-time {
    color:#78f2bf;
}

.three-candle-item.ema-death-cross-card {
    background:#4b2633;
    border:1px solid var(--red);
    box-shadow:
        inset 0 0 0 1px rgba(255,116,133,.15),
        0 0 5px rgba(255,116,133,.16);
}

.ema-death-cross-card .candle-date,
.ema-death-cross-card .candle-time {
    color:#ff9aab;
}


/* RSI 상승 / 하락 돌파 */

.three-candle-item.rsi-bullish-breakout-card {
    background:rgba(255,215,0,.30);
    border:1px solid #ffd700;
    box-shadow:
        inset 0 0 0 1px rgba(255,215,0,.35),
        0 0 5px rgba(255,215,0,.35);
}

.rsi-bullish-breakout-card .candle-date,
.rsi-bullish-breakout-card .candle-time {
    color:#ffe45c;
}

.rsi-bullish-breakout-card .rsi-value {
    color:#17130a;
    background:#ffd700;
    border-color:#ffe45c;
    font-weight:900;
}

.three-candle-item.rsi-bearish-breakout-card {
    background:rgba(255,45,65,.30);
    border:1px solid #ff4055;
    box-shadow:
        inset 0 0 0 1px rgba(255,45,65,.35),
        0 0 5px rgba(255,45,65,.35);
}

.rsi-bearish-breakout-card .candle-date,
.rsi-bearish-breakout-card .candle-time {
    color:#ff6575;
}

.rsi-bearish-breakout-card .rsi-value {
    color:white;
    background:#c92d43;
    border-color:#ff6575;
    font-weight:900;
}


/* SIGNAL 체크리스트 */

.signal-checklist {
    padding:5px;
    background:#101b28;
    border-top:1px solid var(--line);
    border-bottom:1px solid var(--line);
}

.checklist-heading {
    display:flex;
    align-items:center;
    justify-content:space-between;
    gap:4px;
    margin-bottom:4px;
    color:#b7c5d0;
    font-size:var(--fs-small);
    font-weight:900;
}

.checklist-grid {
    display:grid;
    grid-template-columns:repeat(2,minmax(0,1fr));
    gap:3px;
}

.checklist-item {
    display:flex;
    align-items:center;
    min-width:0;
    min-height:22px;
    gap:4px;
    padding:3px 4px;
    background:var(--panel2);
    border:1px solid var(--line);
    border-radius:3px;
}

.checklist-symbol {
    display:flex;
    align-items:center;
    justify-content:center;
    width:15px;
    min-width:15px;
    height:15px;
    border-radius:3px;
    font-size:10px;
    font-weight:900;
}

.checklist-label {
    flex:1;
    min-width:0;
    color:#bdc9d3;
    font-size:var(--fs-tiny);
    font-weight:700;
    overflow-wrap:anywhere;
}

.checklist-status {
    flex:0 0 auto;
    font-size:var(--fs-tiny);
    font-weight:900;
    white-space:nowrap;
}

.check-pass {color:var(--green);}
.check-fail {color:var(--red);}
.check-unknown {color:#83919c;}

.checklist-symbol.check-pass {
    background:var(--green-soft);
    border:1px solid rgba(53,214,160,.35);
}

.checklist-symbol.check-fail {
    background:var(--red-soft);
    border:1px solid rgba(255,116,133,.35);
}

.checklist-symbol.check-unknown {
    background:rgba(131,145,156,.12);
    border:1px solid rgba(131,145,156,.3);
}


/* 손절률 숫자 버튼 */

.common-buy-panel {
    display:grid;
    gap:4px;
    margin-top:5px;
    padding-top:5px;
    border-top:1px solid var(--line);
}

.stop-loss-heading {
    display:flex;
    align-items:center;
    justify-content:space-between;
    color:#dce6ee;
    font-size:var(--fs-small);
    font-weight:900;
}

.stop-loss-selected {
    color:var(--yellow);
    font-size:var(--fs-tiny);
}

.stop-loss-grid {
    display:grid;
    grid-template-columns:repeat(10,minmax(0,1fr));
    gap:3px;
}

.stop-loss-button {
    appearance:none;
    -webkit-appearance:none;
    min-width:0;
    min-height:31px;
    padding:0;
    color:#d9e5ef;
    background:#253447;
    border:1px solid #3c4e62;
    border-radius:4px;
    font-size:12px;
    font-weight:900;
    line-height:1;
    cursor:pointer;
    touch-action:manipulation;
}

.stop-loss-button.selected {
    color:#17130a;
    background:var(--yellow);
    border-color:#ffdf8a;
    box-shadow:0 0 4px rgba(232,197,110,.3);
}

.stop-loss-button:disabled {
    opacity:.4;
    cursor:default;
}

.stop-loss-button:focus-visible,
.candle-buy-button:focus-visible,
.auto-control:focus-visible {
    outline:2px solid white;
    outline-offset:1px;
}


/* 시장가 / 예약매수 버튼 */

.common-buy-actions {
    display:grid;
    grid-template-columns:repeat(2,minmax(0,1fr));
    gap:4px;
}

.common-buy-actions .candle-buy-button {
    height:34px;
    font-size:11px;
    border-radius:4px;
}

.common-buy-note {
    color:#8495a5;
    font-size:var(--fs-tiny);
    text-align:right;
}

.candle-buy-button {
    appearance:none;
    -webkit-appearance:none;
    display:flex;
    align-items:center;
    justify-content:center;
    width:100%;
    min-width:0;
    height:100%;
    margin:0;
    padding:2px;
    border-radius:4px;
    color:white;
    font-size:10px;
    font-weight:900;
    line-height:1;
    white-space:nowrap;
    overflow:hidden;
    cursor:pointer;
    touch-action:manipulation;
}

.market-buy-button {
    background:#168653;
    border:1px solid var(--green);
}

.reserve-buy-button {
    background:#215da4;
    border:1px solid #60a5fa;
}

.reserve-cancel-button {
    background:#8d3041;
    border:1px solid var(--red);
}

.reserve-complete-button {
    color:#17130a;
    background:var(--yellow);
    border:1px solid #ffdf8a;
}

.reserve-sent-button {
    background:#168653;
    border:1px solid var(--green);
}

.reserve-error-button {
    background:#8d3041;
    border:1px solid var(--red);
}

.candle-buy-button:disabled {
    opacity:.4;
    cursor:default;
}

.reserve-complete-button:disabled,
.reserve-sent-button:disabled,
.reserve-error-button:disabled {
    opacity:1;
}

.candle-buy-button:active:not(:disabled) {
    filter:brightness(1.25);
}

.candle-buy-button.processing {opacity:.6;}


/* 예약매수 및 매수 기록 */

.reservation-item {
    display:flex;
    align-items:center;
    justify-content:space-between;
    gap:5px;
    padding:5px 6px;
    border-bottom:1px solid var(--line);
}

.reservation-item:last-child {border-bottom:0;}

.reservation-info {
    flex:1;
    min-width:0;
}

.reservation-title {
    display:flex;
    align-items:center;
    flex-wrap:wrap;
    gap:3px 5px;
    color:#aab9c8;
    font-size:var(--fs-small);
}

.reservation-title strong {
    color:var(--text);
    font-size:var(--fs-coin);
    font-weight:900;
}

.reservation-status {
    color:var(--yellow);
    font-size:var(--fs-tiny);
    font-weight:900;
}

.reservation-time {
    margin-top:3px;
    color:#aab8c4;
    font-size:var(--fs-tiny);
}

.reservation-error {
    margin-top:3px;
    color:var(--red);
    font-size:var(--fs-tiny);
}

.reservation-list-cancel {
    width:61px;
    min-width:61px;
    height:27px;
}

.auto-source-badge,.manual-source-badge {
    display:inline-flex;
    align-items:center;
    justify-content:center;
    padding:2px 4px;
    border-radius:3px;
    font-size:8px;
    font-weight:900;
    line-height:1.1;
}

.auto-source-badge {
    color:#72e8b7;
    background:#174a39;
    border:1px solid #328364;
}

.manual-source-badge {
    color:#a9c5e5;
    background:#263c52;
    border:1px solid #405b75;
}

.auto-reservation-item {
    border-left:2px solid #328364;
}

.market-buy-history-item,.reservation-completed-item {
    background:rgba(53,214,160,.04);
}

.market-buy-pending-item {
    background:rgba(232,197,110,.05);
}

.market-buy-failed-item {
    background:rgba(255,116,133,.05);
}

.buy-history-detail {
    display:flex;
    align-items:center;
    flex-wrap:wrap;
    gap:2px 6px;
    margin-top:3px;
    color:#aab8c4;
    font-size:var(--fs-tiny);
    font-weight:700;
}

.buy-completed-badge {
    display:inline-flex;
    align-items:center;
    justify-content:center;
    flex:0 0 auto;
    min-width:62px;
    min-height:25px;
    padding:3px 4px;
    color:var(--green);
    background:rgba(53,214,160,.12);
    border:1px solid rgba(53,214,160,.5);
    border-radius:3px;
    font-size:var(--fs-tiny);
    font-weight:900;
    white-space:nowrap;
}

.buy-pending-badge,.buy-unknown-badge {
    color:var(--yellow);
    background:rgba(232,197,110,.12);
    border-color:rgba(232,197,110,.5);
}

.buy-failed-badge {
    color:var(--red);
    background:rgba(255,116,133,.12);
    border-color:rgba(255,116,133,.5);
}

.buy-history-actions {
    display:flex;
    align-items:center;
    justify-content:flex-end;
    flex:0 0 auto;
    gap:3px;
}

.history-delete-button {
    flex:0 0 auto;
    width:32px;
    min-width:32px;
    height:25px;
    background:#8d3041;
    border:1px solid var(--red);
    font-size:9px;
}

.order-config-warning {
    margin-bottom:5px;
    padding:5px;
    color:var(--yellow);
    background:#30291b;
    border:1px solid #6d603b;
    border-radius:4px;
    font-size:var(--fs-small);
}


/* 하단 정보 */

.dashboard-footer {
    display:flex;
    align-items:center;
    justify-content:center;
    flex-wrap:wrap;
    gap:3px 7px;
    padding:5px 2px 8px;
    color:#8495a5;
    font-size:var(--fs-tiny);
    text-align:center;
}


/* PC 화면 */

@media (min-width:900px) {

    body {padding:10px;}

    .btc-panel,.auto-buy-panel {padding:9px;}

    .btc-price {font-size:25px;}

    .three-candle-item {height:112px;}
}


/* 모바일 컴팩트 화면 */

@media (max-width:600px) {

    :root {
        --fs-main:14px;
        --fs-section:11px;
        --fs-coin:13px;
        --fs-value:11px;
        --fs-content:10px;
        --fs-small:9px;
        --fs-tiny:8px;
    }

    body {padding:5px;}

    section {margin-bottom:5px;}

    .dashboard-header {
        margin-bottom:5px;
        padding:3px 0 5px;
    }

    .dashboard-logo {
        width:23px;
        height:23px;
        flex-basis:23px;
        font-size:14px;
    }

    .dashboard-subtitle {font-size:8px;}
    .server-status {font-size:7px;}

    .btc-panel,.auto-buy-panel {
        padding:6px;
        border-radius:5px;
    }

    .btc-price {font-size:20px;}
    .btc-change {font-size:12px;}

    .btc-logo {
        width:20px;
        height:20px;
        font-size:14px;
    }

    .auto-stat {min-height:42px;}
    .auto-stat strong {font-size:14px;}

    .auto-control {
        min-height:32px;
        font-size:10px;
    }

    .panel-heading {
        min-height:28px;
        padding:4px 5px;
    }

    .signal-card-top,.coin-head {
        min-height:32px;
        padding:4px 5px;
    }

    .signal-rank,.rank {
        min-width:21px;
        min-height:18px;
        padding:2px 3px;
    }

    .coin-name-block {gap:3px 6px;}
    .coin-subline {gap:3px 5px;}

    .coin-sub-price strong,
    .coin-sub-change strong,
    .coin-sub-change .up,
    .coin-sub-change .down,
    .coin-sub-change .zero {
        font-size:11px;
    }

    .btc-volume-grid > div,
    .signal-volume-grid > div,
    .volume-summary > div {
        min-height:32px;
        padding:3px 1px;
    }

    .three-candle-section {padding:4px 3px;}

    .three-candle-list {gap:2px;}

    .three-candle-item {
        height:104px;
        grid-template-rows:
            28px minmax(0,1fr) 13px 14px 12px;
        row-gap:2px;
        padding:3px 1px;
        border-radius:3px;
    }

    .candle-date,.candle-time {font-size:8px;}

    .candle-alignment-count {font-size:6px;}

    .candle-pattern-visual {transform:scale(.75);}

    .rsi-value {
        height:14px;
        font-size:7px;
    }

    .candle-change {font-size:8px;}
    .candle-trade-value {font-size:7px;}

    .checklist-grid {grid-template-columns:1fr;}

    .stop-loss-grid {gap:3px;}

    .stop-loss-button {
        min-height:30px;
        font-size:11px;
    }

    .common-buy-actions .candle-buy-button {
        height:34px;
        font-size:11px;
    }

    .reservation-item {
        padding:5px;
        gap:4px;
    }

    .reservation-list-cancel {
        width:58px;
        min-width:58px;
        height:26px;
        font-size:9px;
    }

    .buy-completed-badge {
        min-width:57px;
        min-height:25px;
        font-size:8px;
    }

    .history-delete-button {
        width:30px;
        min-width:30px;
        height:25px;
    }
}


/* 소형 모바일 */

@media (max-width:380px) {

    :root {
        --fs-main:13px;
        --fs-section:11px;
        --fs-coin:12px;
        --fs-value:10px;
        --fs-content:10px;
        --fs-small:9px;
        --fs-tiny:8px;
    }

    body {padding:4px;}

    .dashboard-logo {display:none;}
    .dashboard-time {font-size:7px;}

    .btc-price {font-size:19px;}

    .btc-panel,.auto-buy-panel {padding:5px;}

    .auto-stat strong {font-size:13px;}

    .three-candle-item {
        height:101px;
        grid-template-rows:
            27px minmax(0,1fr) 13px 13px 12px;
    }

    .candle-date,.candle-time {font-size:7px;}

    .candle-alignment-count {
        font-size:6px;
        padding:1px;
    }

    .rsi-value {
        height:13px;
        font-size:7px;
    }

    .candle-trade-value {font-size:6px;}

    .stop-loss-grid {gap:2px;}

    .stop-loss-button {
        min-height:30px;
        font-size:11px;
    }

    .coin-sub-price strong,
    .coin-sub-change strong,
    .coin-sub-change .up,
    .coin-sub-change .down,
    .coin-sub-change .zero {
        font-size:10px;
    }

    .candle-heading-meta {font-size:7px;}
    .buy-completed-badge {font-size:7px;}
}

"""


# =========================================================
# 매수 버튼 JavaScript
# =========================================================

BUY_SCRIPT = r"""

let orderProcessing = false;

const actionLabels = {
    market: "시장가 매수",
    reserve: "예약매수",
    cancel: "예약취소",
    delete_market: "시장가 매수 기록 삭제",
    delete_reservation: "예약매수 기록 삭제"
};


function timeframeLabel(timeframe) {

    const labels = {
        "15m": "15분봉",
        "1h": "1시간봉",
        "4h": "4시간봉",
        "1d": "일봉"
    };

    return labels[timeframe] || timeframe;
}


// ========================================================
// 손절률 숫자 선택
// ========================================================

function selectStopLoss(panel, value) {

    panel.dataset.selectedStop = String(value);

    panel.querySelectorAll(
        ".stop-loss-button"
    ).forEach(function(button) {

        const selected = (
            Number(button.dataset.stopLoss) === value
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
        ".stop-loss-selected"
    ).textContent = value + "% 선택";

    panel.querySelectorAll(
        ".common-buy-actions .candle-buy-button"
    ).forEach(function(button) {

        button.disabled = (
            button.dataset.available !== "1"
        );
    });
}


// ========================================================
// 공통 POST 요청
// ========================================================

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

    } catch (_) {

        throw new Error(
            "대시보드 처리 결과를 읽지 못했습니다. 기록을 먼저 확인하세요."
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
// 자동 시장가 매수 ON / OFF
// ========================================================

async function toggleAutoBuy(button) {

    const enabled = Number(
        button.dataset.autoBuyToggle
    );

    if (enabled !== 0 && enabled !== 1) {
        return;
    }

    if (enabled === 1) {

        const message =

            "SIGNAL 자동 시장가 매수를 시작하시겠습니까?\n\n" +

            "손절률: __AUTO_BUY_STOP_LOSS__%\n" +

            "매수조건: 기존 SIGNAL 조건 충족\n" +

            "SIGNAL / 자동매수 공통 EMA 설정\n" +

            "직전 확정 캔들 __AUTO_EMA_PAIRS__ 미정배열 필수\n" +

            "마지막 진행 캔들 __AUTO_EMA_PAIRS__ 신규 정배열\n" +

            "직전 확정봉 정배열 상태에서 하락 후 재돌파 차단\n" +

            "복수 EMA 조합 중 하나라도 신규 돌파 시 검사\n" +

            "최초 검색 시 기존 정배열 매수 금지\n" +

            "정배열 유지 중 추가 매수 금지\n" +

            "종가 마감 대기 없음\n" +

            "동시 발생 시 거래대금 높은 순서로 매수\n" +

            "유의종목: 자동매수 제외\n" +

            "시장경보: 자동매수 가능\n" +

            "유의 여부 확인 실패: 자동매수 차단\n" +

            "동일 캔들 중복 자동매수 방지\n" +

            "동일 종목의 기존 시장가 매수 기록이 있으면 자동매수 금지\n" +

            "캔들 및 시간봉 변경과 관계없이 중복매수 차단\n" +

            "매수완료 기록 삭제 후 신규 골든크로스 매수 허용\n\n" +

            "ON 상태는 서버 재시작 후에도 유지됩니다.\n" +

            "재시작 또는 ON 전환 후 첫 검색은 상태만 저장합니다.";

        if (!window.confirm(message)) {
            return;
        }
    }

    // OFF는 즉시 실행
    // 이미 전송 중인 주문은 취소하지 않음

    orderProcessing = true;

    const originalText = button.textContent;

    button.disabled = true;
    button.textContent = "처리중";

    try {

        const result = await postOrderAction(
            "/auto_buy_toggle",
            {
                enabled: enabled
            }
        );

        window.alert(
            result.message || "자동매수 설정 완료"
        );

        window.location.reload();

    } catch (error) {

        window.alert(
            error.message || "자동매수 설정 오류"
        );

        button.textContent = originalText;
        button.disabled = false;

        orderProcessing = false;

        window.location.reload();
    }
}


// ========================================================
// 클릭 이벤트
// ========================================================

document.addEventListener(
    "click",
    async function(event) {

        if (orderProcessing) {
            return;
        }

        // 자동매수 ON / OFF

        const autoButton = event.target.closest(
            "[data-auto-buy-toggle]"
        );

        if (autoButton) {

            if (autoButton.disabled) {
                return;
            }

            await toggleAutoBuy(autoButton);

            return;
        }

        // 손절률 숫자 선택

        const stopButton = event.target.closest(
            "button.stop-loss-button"
        );

        if (stopButton) {

            if (stopButton.disabled) {
                return;
            }

            const panel = stopButton.closest(
                ".common-buy-panel"
            );

            const value = Number(
                stopButton.dataset.stopLoss
            );

            if (
                panel
                && Number.isInteger(value)
                && value >= 1
                && value <= 10
            ) {

                selectStopLoss(panel, value);
            }

            return;
        }

        // 수동매수 / 취소 / 기록 삭제

        const button = event.target.closest(
            "button.candle-buy-button"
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

        if (
            action === "delete_market"
            && !button.dataset.requestId
        ) {

            window.alert(
                "매수 기록 식별자가 없습니다."
            );

            return;
        }

        const label = (
            actionLabels[action] || action
        );

        const candleTime = candleStart
            .replace("T", " ")
            .slice(0, 16);

        let stopLoss = null;

        // 시장가 / 예약매수

        if (
            action === "market"
            || action === "reserve"
        ) {

            const panel = button.closest(
                ".common-buy-panel"
            );

            stopLoss = Number(
                panel
                    ? panel.dataset.selectedStop
                    : 0
            );

            if (
                !Number.isInteger(stopLoss)
                || stopLoss < 1
                || stopLoss > 10
            ) {

                window.alert(
                    "손절률 1~10% 중 하나를 선택하세요."
                );

                return;
            }

        } else {

            let message =

                market.replace("KRW-", "")

                + "\n"

                + timeframeLabel(timeframe)

                + "\n"

                + "캔들: "

                + candleTime

                + "\n\n";

            if (action === "cancel") {

                message +=
                    "해당 캔들의 예약매수를 취소하시겠습니까?";

            } else if (action === "delete_market") {

                message +=

                    "시장가 매수 기록을 삭제하시겠습니까?\n\n"

                    + "실제 매수 주문에는 영향을 주지 않습니다.\n"

                    + "다른 미삭제 매수 기록이 없으면 "

                    + "이후 신규 골든크로스에서 자동매수할 수 있습니다.";

            } else if (action === "delete_reservation") {

                message +=

                    "예약매수 기록을 삭제하시겠습니까?\n\n"

                    + "실제 매수 주문에는 영향을 주지 않습니다.";

            } else {
                return;
            }

            if (!window.confirm(message)) {
                return;
            }
        }

        // 주문 처리 시작

        orderProcessing = true;

        const originalText = button.textContent;

        button.disabled = true;
        button.classList.add("processing");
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

            let resultMessage = (
                result.message
                || label + " 완료"
            );

            if (result.stop_loss !== undefined) {

                resultMessage +=

                    "\n손절률: "

                    + Number(result.stop_loss)

                    + "%";
            }

            if (result.candle_end !== undefined) {

                resultMessage +=

                    "\n예약 마감: "

                    + result.candle_end

                        .replace("T", " ")

                        .slice(0, 16);
            }

            if (result.completed_at !== undefined) {

                resultMessage +=

                    "\n처리 시간: "

                    + result.completed_at;
            }

            window.alert(resultMessage);

            window.location.reload();

        } catch (error) {

            window.alert(
                error.message
                || "대시보드 매수 기록을 확인하세요."
            );

            button.textContent = originalText;
            button.classList.remove("processing");
            button.disabled = false;

            orderProcessing = false;

            window.location.reload();
        }
    }
);


// ========================================================
// 60초 자동 새로고침
// ========================================================

setInterval(function() {

    if (!orderProcessing) {
        window.location.reload();
    }

}, 60000);

"""

BUY_SCRIPT = BUY_SCRIPT.replace(
    "__AUTO_BUY_STOP_LOSS__",
    str(AUTO_BUY_STOP_LOSS)
).replace(
    "__AUTO_EMA_PAIRS__",
    get_auto_buy_ema_text()
)


# =========================================================
# 대시보드 상단 HTML
# =========================================================

def dashboard_header_html():
    timeframes = ", ".join(
        get_timeframe_label(tf)
        for tf in get_active_timeframes()
    ) or "미설정"

    exchanges = []

    if USE_UPBIT == "Y":
        exchanges.append("UPBIT")

    if USE_OKX == "Y":
        exchanges.append("OKX")

    exchange_text = " · ".join(exchanges)

    ready = (
        latest_upbit_update_time != "-"
        if USE_UPBIT == "Y"
        else latest_btc_okx_price is not None
    )

    status_text = (
        "UPDATED" if ready else "WAITING"
    )

    status_css = (
        "server-status"
        if ready
        else "server-status waiting"
    )

    return f"""
    <header class="dashboard-header">

        <div class="dashboard-brand">

            <div class="dashboard-logo">↗</div>

            <div>

                <h1 class="dashboard-title">
                    TRADING SIGNAL CENTER
                </h1>

                <div class="dashboard-subtitle">

                    {exchange_text}

                    · {timeframes}

                    · TOP {TOP_N}

                </div>

            </div>

        </div>

        <div class="dashboard-status">

            <span class="{status_css}">
                <span class="status-dot"></span>
                {status_text}
            </span>

            <span class="dashboard-time">
                {html.escape(latest_upbit_update_time)}
            </span>

        </div>

    </header>
    """


# =========================================================
# DASHBOARD
# =========================================================

@app.get(
    "/",
    response_class=HTMLResponse
)
def dashboard(
    credentials: HTTPBasicCredentials = Depends(security)
):
    if ORDER_DASHBOARD_PASSWORD:
        check_order_auth(credentials)

    reservation_states = get_reservation_states()

    market_buy_records = get_market_buy_records()

    # BTC 시황

    content = btc_html()

    if USE_UPBIT == "Y":

        # 자동 시장가 매수 제어판

        content += auto_buy_panel()

        if not ORDER_DASHBOARD_PASSWORD:

            content += """
            <div class="order-config-warning">

                매수 기능 비활성화:

                ORDER_DASHBOARD_PASSWORD 설정 필요

            </div>
            """

        # 자동 / 수동 시장가 매수 기록

        content += market_buy_section(
            market_buy_records
        )

        # 예약매수 기록

        content += reservation_section(
            reservation_states
        )

        # SIGNAL 종목

        content += signal_section(
            reservation_states
        )

        # TOP 거래대금 순위

        if SHOW_TOP_LIST == "Y":

            content += ranking_section(
                reservation_states
            )

    return f"""
    <!doctype html>

    <html lang="ko">

    <head>

        <meta charset="utf-8">

        <meta
            name="viewport"
            content="width=device-width, initial-scale=1"
        >

        <title>TRADING SIGNAL CENTER</title>

        <style>
            {CSS}
        </style>

    </head>

    <body>

        {dashboard_header_html()}

        {content}

        <footer class="dashboard-footer">

            <span>KST · 60초 새로고침</span>

            <span>
                매수완료는 웹훅 전송 시도 기준 · 실제 체결 확인 아님
            </span>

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

        except Exception as e:
            log.exception(
                "scheduler: %s",
                e
            )

        time.sleep(1)


# =========================================================
# STARTUP
# =========================================================

@app.on_event("startup")
def startup():

    init_order_db()

    with auto_buy_state_lock:
        auto_buy_ema_states.clear()

    timeframes = ", ".join(
        get_timeframe_label(x)
        for x in get_active_timeframes()
    )

    conditions = [
        label
        for _, label, use in get_signal_conditions()
        if use == "Y"
    ]

    auto_info = get_auto_buy_info()

    log.info(
        "START | TOP%s | 시간봉=%s | 업데이트=%s분",
        TOP_N,
        timeframes or "설정 없음",
        UPDATE_MINUTES
    )

    log.info(
        "거래소 | UPBIT=%s | OKX=%s",
        USE_UPBIT,
        USE_OKX
    )

    log.info(
        "SIGNAL 조건 | %s",
        " AND ".join(conditions) or "없음"
    )

    log.info(
        "EMA 설정 | %s",
        ", ".join(
            f"EMA{period}={use}"
            for _, period, use in get_ema_settings()
        )
    )

    log.info(
        "EMA 배열 | 정배열=%s | 역배열=%s | 최소=%s봉 | 최대=%s봉",
        USE_EMA_BULLISH_ALIGNMENT,
        USE_EMA_BEARISH_ALIGNMENT,
        ALIGNMENT_SIGNAL_MIN_CANDLES,
        ALIGNMENT_SIGNAL_MAX_CANDLES
    )

    log.info(
        "EMA 크로스 | 조합=%s | 최근 %s봉",
        get_ema_pairs(),
        DISPLAY_CANDLE_COUNT
    )

    log.info(
        "RSI | 기간=%s | 하한=%s | 상한=%s",
        RSI_PERIOD,
        RSI_RANGE_MIN,
        RSI_RANGE_MAX
    )

    log.info(
        "RSI 상승 돌파 | 직전 RSI < %s | 현재 RSI >= %s",
        RSI_RANGE_MAX,
        RSI_RANGE_MAX
    )

    log.info(
        "RSI 하락 돌파 | 직전 RSI > %s | 현재 RSI <= %s",
        RSI_RANGE_MIN,
        RSI_RANGE_MIN
    )

    log.info(
        "RSI SIGNAL | 최근 %s봉 중 상승 또는 하락 돌파 1회 이상",
        DISPLAY_CANDLE_COUNT
    )

    log.info(
        "캔들 조회=%s개 | 화면 표시=%s개",
        CANDLE_HISTORY_COUNT,
        DISPLAY_CANDLE_COUNT
    )

    log.info("일봉 기준: KST 09시")
    log.info("4시간봉 기준: KST 09, 13, 17, 21, 01, 05시")

    log.info("실제 골든크로스 녹색 / 데드크로스 적색")
    log.info("SIGNAL 조건: 골든크로스만 사용")

    log.info("RSI 상한 상승 돌파 캔들 노란색 강조")
    log.info("RSI 하한 하락 돌파 캔들 빨간색 강조")

    log.info("EMA 배열 카운팅은 첫 캔들부터 1로 계산")

    log.info("SIGNAL은 시간봉별 모든 활성 조건 통과 시 선정")
    log.info("활성 시간봉 중 하나라도 통과하면 SIGNAL 표시")

    log.info("거래대금: 24H / -1일 / -2일")
    log.info("SIGNAL 정렬: 업비트 24시간 거래대금 순")
    log.info("BTC 거래대금 단위: USDT")

    log.info("업비트 유의종목 및 시장경보 표시")

    log.info(
        "매수 웹훅 | 사용=%s | volume=%s",
        USE_BUY_WEBHOOK,
        BUY_VOLUME
    )

    log.info(
        "예약매수 확인 주기: %s초",
        RESERVATION_CHECK_SECONDS
    )

    log.info(
        "예약매수 종가 확인 지연: %s초",
        RESERVATION_CLOSE_DELAY
    )

    log.info("수동 매수 손절률 직접 선택: 1~10%")
    log.info("시장가 매수: 선택 손절률로 즉시 웹훅 전송")
    log.info("수동 예약매수: 선택 손절률 저장 후 캔들 마감에 전송")

    log.info("신규 매수: 캔들 변동률 무관")
    log.info("기존 예약: 기존 종가 변동률 방식 유지")
    log.info("예약취소: 동일 종목/시간봉/캔들 기준")

    log.info("웹훅 전송 시 API KEY 제외")
    log.info("시장가 매수 요청을 웹훅 전송 전에 DB 저장")
    log.info("시장가 매수 요청시간 및 캔들 시간 구분")

    log.info("예약매수 완료 기록 유지")
    log.info("예약대기 종목 우선 표시")
    log.info("시장가 매수 기록은 최신 요청 순으로 표시")

    log.info("매수완료 기준: 웹훅 전송 시도 완료")
    log.info("웹훅 응답 및 연결 오류는 로그에만 기록")
    log.info("웹훅 자동 재전송 없음")
    log.info("매수완료는 실제 거래소 체결 확인을 의미하지 않음")

    log.info("매수미전송 기록에 선택 손절률 및 처리시간 저장")
    log.info("시장가 매수완료 및 미전송 기록 개별 삭제 가능")
    log.info("예약매수완료 및 미전송 기록 개별 삭제 가능")

    log.info("삭제한 기록은 재시작 후에도 화면에서 제외")
    log.info("삭제한 내부 주문 이력은 동일 캔들 중복 방지를 위해 유지")
    log.info("자동 초기화 및 자동 삭제 기능 없음")

    # 자동 시장가 매수 설정

    log.info(
        "자동 시장가 매수 | 상태=%s | 손절률=%s%%",
        "ON" if auto_info["enabled"] else "OFF",
        AUTO_BUY_STOP_LOSS
    )

    log.info(
        "SIGNAL / 자동매수 공통 EMA 크로스 | %s",
        get_auto_buy_ema_text()
    )

    log.info("자동매수 | EMA 크로스 설정 공통 사용")
    log.info("자동매수 | 복수 EMA 조합 독립 감시")
    log.info("자동매수 | 복수 EMA 조합 중 하나라도 신규 돌파 시 검사")
    log.info("자동매수 | 마지막 진행 캔들만 검사")

    log.info("자동매수 | 직전 확정 캔들 EMA 미정배열 필수")
    log.info("자동매수 | 직전 확정봉 정배열이면 현재 봉 재돌파 차단")
    log.info("자동매수 | 직전 확정봉 데이터 확인 불가 시 매수 금지")
    log.info("자동매수 | 직전 확정봉과 현재 진행봉 연속성 확인")

    log.info("자동매수 | 미정배열에서 신규 정배열 전환 시 매수")
    log.info("자동매수 | 기존 SIGNAL 조건 동시 충족 필요")
    log.info("자동매수 | 최초 검색 시 상태만 저장")
    log.info("자동매수 | 최초 검색 기존 정배열 매수 금지")
    log.info("자동매수 | TOP 신규 진입 종목 최초 매수 금지")
    log.info("자동매수 | 정배열 유지 중 추가 매수 금지")
    log.info("자동매수 | 이전 캔들에서 발생한 돌파 매수 금지")
    log.info("자동매수 | ON 전환 시 EMA 감시 상태 초기화")
    log.info("자동매수 | 서버 재시작 시 EMA 감시 상태 초기화")

    log.info(
        "자동 시장가 매수 | %s분마다 조건 검사",
        UPDATE_MINUTES
    )

    log.info("자동매수 | 종가 마감 대기 없음")
    log.info("자동매수 | 동시 SIGNAL 발생 시 24시간 거래대금 높은 순서로 매수")
    log.info("자동매수 | 동일 신규 정배열 시그널 중복 방지")
    log.info("자동매수 | 동일 캔들 중복 방지")
    log.info("자동매수 | 복수 EMA 동시 돌파 시 동일 캔들 1회 매수")

    # 신규 종목별 중복 자동매수 방지

    log.info("자동매수 | 동일 종목의 기존 시장가 매수 기록 검사")
    log.info("자동매수 | 수동 및 자동 시장가 매수 기록 공통 검사")
    log.info("자동매수 | 시간봉 및 캔들 변경과 관계없이 중복매수 차단")
    log.info("자동매수 | 매수준비중 / 전송중 / 완료 / 처리중단 기록 차단")
    log.info("자동매수 | 매수미전송 기록은 종목별 중복 차단 제외")
    log.info("자동매수 | 삭제한 시장가 매수 기록은 종목별 중복 검사 제외")
    log.info("자동매수 | 완료 기록 삭제 후 신규 골든크로스 매수 허용")
    log.info("자동매수 | 기록 삭제 후에도 동일 캔들 자동매수 중복 금지")
    log.info("자동매수 | 주문 직전 동일 종목 기존 매수 기록 재확인")
    log.info("자동매수 | 실제 보유자산이 아닌 시장가 매수 DB 기록 기준")

    log.info("자동매수 | ON/OFF DB 저장 및 재시작 후 유지")
    log.info("자동매수 | OFF 시 신규 자동매수 중단")
    log.info("자동매수 | 전송 중인 주문은 취소하지 않음")
    log.info("자동매수 | 수동 예약은 영향 없음")
    log.info("자동매수 | 기존 자동 예약대기 취소")
    log.info("자동매수 | 기존 중복매수 방지 기록 유지")
    log.info("자동매수 | 시장가 매수 기록에 자동 표시")

    # 유의종목 자동매수 차단

    log.info("자동매수 | 유의종목 제외")
    log.info("자동매수 | 시장경보 종목 매수 허용")
    log.info("자동매수 | 웹훅 전송 직전 유의종목 재확인")
    log.info("자동매수 | 유의종목 여부 확인 실패 시 미전송")
    log.info("수동매수 | 유의종목 및 시장경보 제한 변경 없음")
    log.info("대시보드 | 컴팩트 모바일 디자인 적용")

    if not ORDER_DASHBOARD_PASSWORD:

        log.warning(
            "ORDER_DASHBOARD_PASSWORD 미설정: "
            "매수 및 예약 실행 비활성화"
        )

    # 최초 데이터 업데이트

    threading.Thread(
        target=update_dashboard,
        daemon=True
    ).start()

    # 주기적 데이터 업데이트

    schedule.every(
        UPDATE_MINUTES
    ).minutes.do(
        update_dashboard
    )

    # 스케줄러 실행

    threading.Thread(
        target=scheduler,
        daemon=True
    ).start()

    # 수동 예약매수 감시 실행

    threading.Thread(
        target=reservation_worker,
        daemon=True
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
