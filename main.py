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

TOP_N = 20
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

# 일반 상승 다이버전스 자동매수
AUTO_BUY_BULLISH_DIVERGENCE = "Y"

# 히든 상승 다이버전스 자동매수
AUTO_BUY_HIDDEN_BULLISH_DIVERGENCE = "Y"

# 일반 하락 / 히든 하락은 표시만 사용
# 확정 캔들만 사용
# 최초 검색 시 기존 신호 매수 금지
# TOP 신규 진입 시 기존 신호 매수 금지
# 동일 다이버전스 중복매수 금지
# 동일 캔들 중복매수 금지
# 동일 종목 기존 시장가 매수 기록 중복 차단
# 유의종목 자동매수 제외
# 시장경보 자동매수 허용
# 동시 발생 시 24시간 거래대금 높은 순서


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

# 기존 RSI 색상 및 돌파 표시용
RSI_RANGE_MIN = 30
RSI_RANGE_MAX = 70

# 다이버전스 판정에는 RSI 수치 제한 없음


# =========================================================
# RSI 다이버전스 설정
# =========================================================

DIVERGENCE_LOOKBACK = 50

DIVERGENCE_LEFT = 3
DIVERGENCE_RIGHT = 3

# 일반 상승
USE_BULLISH_DIVERGENCE = "Y"

# 일반 하락
USE_BEARISH_DIVERGENCE = "Y"

# 히든 상승
USE_HIDDEN_BULLISH_DIVERGENCE = "Y"

# 히든 하락
USE_HIDDEN_BEARISH_DIVERGENCE = "Y"

# 다이버전스 SIGNAL 사용
USE_SIGNAL_DIVERGENCE = "Y"

# 최근 화면 표시 캔들
DISPLAY_CANDLE_COUNT = 6

# 최근 확정 신호 표시 범위
DIVERGENCE_SIGNAL_CANDLES = 6

DIVERGENCE_LABELS = {
    "bullish": "일반 상승",
    "bearish": "일반 하락",
    "hidden_bullish": "히든 상승",
    "hidden_bearish": "히든 하락"
}

DIVERGENCE_SHORT_LABELS = {
    "bullish": "일반↑",
    "bearish": "일반↓",
    "hidden_bullish": "히든↑",
    "hidden_bearish": "히든↓"
}


# =========================================================
# EMA 배열 설정
# 기존 EMA 배열 카운팅 유지
# EMA 크로스 매수 조건 제거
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

ALIGNMENT_SIGNAL_MIN_CANDLES = 1
ALIGNMENT_SIGNAL_MAX_CANDLES = 200


# =========================================================
# 캔들 조회 개수
# =========================================================

CANDLE_HISTORY_COUNT = 400
VOLUME_CANDLE_COUNT = 73


# =========================================================
# SIGNAL 조건 설정
# =========================================================

# 당일 변동률은 화면에 표시
# 직접 판단할 경우 N 유지
USE_SIGNAL_DAILY_CHANGE = "N"

USE_SIGNAL_RSI_RANGE = "N"
USE_SIGNAL_EMA_ALIGNMENT = "N"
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
# 자동매수 다이버전스 감시 상태
# =========================================================

auto_buy_divergence_states = {}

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
                key,
                df.copy(deep=True)
            )

    return df.copy(deep=True)


# =========================================================
# 공통 설정 함수
# =========================================================

def kst():
    return datetime.now(KST).strftime(
        "%Y-%m-%d %H:%M:%S"
    )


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


def get_ema_condition_text():
    enabled = [
        f"EMA{period}"
        for _, period, use in get_ema_settings()
        if use == "Y"
    ]

    if len(enabled) < 2:
        return "EMA 배열 조건 사용 안 함"

    conditions = []

    if USE_EMA_BULLISH_ALIGNMENT == "Y":
        conditions.append(
            " > ".join(enabled) + " 정배열"
        )

    if USE_EMA_BEARISH_ALIGNMENT == "Y":
        conditions.append(
            " < ".join(enabled) + " 역배열"
        )

    return " 또는 ".join(conditions)


def get_enabled_divergences():
    settings = {
        "bullish": USE_BULLISH_DIVERGENCE,
        "bearish": USE_BEARISH_DIVERGENCE,
        "hidden_bullish": USE_HIDDEN_BULLISH_DIVERGENCE,
        "hidden_bearish": USE_HIDDEN_BEARISH_DIVERGENCE
    }

    return [
        key for key, value in settings.items()
        if value == "Y"
    ]


def get_auto_buy_divergences():
    result = []

    if (
        USE_BULLISH_DIVERGENCE == "Y"
        and AUTO_BUY_BULLISH_DIVERGENCE == "Y"
    ):
        result.append("bullish")

    if (
        USE_HIDDEN_BULLISH_DIVERGENCE == "Y"
        and AUTO_BUY_HIDDEN_BULLISH_DIVERGENCE == "Y"
    ):
        result.append("hidden_bullish")

    return result


def get_auto_buy_divergence_text():
    return " / ".join(
        DIVERGENCE_LABELS[key]
        for key in get_auto_buy_divergences()
    ) or "자동매수 조건 미설정"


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


def candle_time_key(value):
    if isinstance(value, str):
        value = datetime.fromisoformat(value)

    if value.tzinfo is None:
        raise ValueError("시간대 정보가 필요합니다.")

    return value.astimezone(KST).isoformat(
        timespec="seconds"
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

            response = func(*args, **kwargs)

            if (
                not hasattr(response, "status_code")
                or response.status_code == 200
            ):
                return response

            if response.status_code == 429:
                time.sleep(
                    min(RATE_LIMIT_WAIT * (n + 1), 60)
                )

            elif response.status_code >= 500:
                time.sleep(min(2 * (n + 1), 30))

            else:
                return response

        except Exception as e:
            log.warning(
                "API 오류 %s/%s: %s",
                n + 1,
                MAX_RETRIES,
                e
            )

            if n < MAX_RETRIES - 1:
                time.sleep(min(2 * (n + 1), 20))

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
        if pd.isna(value):
            return None

        value = float(value)

        if not math.isfinite(value):
            return None

        return value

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
                stop_loss_mode TEXT NOT NULL DEFAULT 'candle',
                signal_type TEXT,
                pivot_start TEXT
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

        # 다이버전스 중복매수 방지 전용 기록

        conn.execute("""
            CREATE TABLE IF NOT EXISTS divergence_buy_signals (
                market TEXT NOT NULL,
                timeframe TEXT NOT NULL,
                signal_type TEXT NOT NULL,
                pivot_start TEXT NOT NULL,
                confirmed_at TEXT NOT NULL,
                created_at TEXT NOT NULL,
                PRIMARY KEY (
                    market,
                    timeframe,
                    signal_type,
                    pivot_start
                )
            )
        """)

        # 기존 DB 호환

        migrations = {
            "buy_reservations": {
                "hidden": "INTEGER NOT NULL DEFAULT 0",
                "hidden_at": "TEXT",
                "stop_loss": "REAL",
                "source": "TEXT NOT NULL DEFAULT 'manual'"
            },

            "market_buy_requests": {
                "hidden": "INTEGER NOT NULL DEFAULT 0",
                "hidden_at": "TEXT",
                "stop_loss_ready": "INTEGER NOT NULL DEFAULT 1",
                "stop_loss_mode": "TEXT NOT NULL DEFAULT 'candle'",
                "signal_type": "TEXT",
                "pivot_start": "TEXT"
            }
        }

        for table, columns in migrations.items():

            existing = {
                row["name"]
                for row in conn.execute(
                    f"PRAGMA table_info({table})"
                ).fetchall()
            }

            for column, definition in columns.items():

                if column not in existing:
                    conn.execute(
                        f"ALTER TABLE {table} "
                        f"ADD COLUMN {column} {definition}"
                    )

        conn.execute("""
            CREATE INDEX IF NOT EXISTS
            idx_buy_reservation_status
            ON buy_reservations (status, candle_end)
        """)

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

        conn.execute("""
            CREATE INDEX IF NOT EXISTS
            idx_market_buy_duplicate
            ON market_buy_requests (
                market,
                hidden,
                status
            )
        """)

        # 기존 웹훅 전송 기록 호환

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
            "서버 재시작: 매수 준비 중 종료, 매수 미전송"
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
            """, (kst(),))

            conn.execute(f"""
                UPDATE {table}
                SET status = 'interrupted',
                    error_message = NULL
                WHERE status = 'unknown'
                  AND error_message LIKE '서버 재시작:%'
            """)

        # 기존 자동 예약매수 대기 취소

        conn.execute("""
            UPDATE buy_reservations
            SET status = 'cancelled',
                updated_at = ?,
                error_message = NULL
            WHERE source = 'auto'
              AND status = 'pending'
        """, (kst(),))

    log.info("매수 DB 초기화 완료: %s", ORDER_DB_FILE)


# =========================================================
# 동일 종목 기존 시장가 매수 기록 검사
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


# =========================================================
# 캔들 및 손절률 검증
# =========================================================

def validate_candle_time(timeframe, candle_start):
    if timeframe not in TIMEFRAME_MINUTES:
        raise HTTPException(
            status_code=400,
            detail="지원하지 않는 시간봉입니다."
        )

    try:
        start = datetime.fromisoformat(candle_start)

        if start.tzinfo is None:
            raise ValueError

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
        ).get(timeframe, {})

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

        if row.get("market") != market:
            continue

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
# 예약매수용 캔들 조회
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

        params = {
            "market": market,
            "count": 1
        }

        if datetime.now(KST) >= end:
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

            raise ValueError("선택한 캔들과 조회 시간이 다릅니다.")

        open_price = number(item["opening_price"])
        close_price = number(item["trade_price"])

        if (
            open_price is None
            or close_price is None
            or open_price <= 0
            or close_price <= 0
        ):
            raise ValueError("캔들 가격 오류")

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

    raise ValueError("캔들 조회 실패")


# =========================================================
# 유의종목 실시간 확인
# =========================================================

def get_upbit_warning_for_auto_buy(market):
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
            "유의종목 확인 실패 | %s | %s",
            market,
            e
        )

    return None


# =========================================================
# 웹훅 매수 신호 전송
# 기존 전송 시도 기준 유지
# =========================================================

def send_buy_webhook(market, stop_loss):

    if USE_BUY_WEBHOOK != "Y":
        return "failed", "웹훅 매수 기능 비활성화"

    stop_loss = number(stop_loss)

    if stop_loss is None:
        return "failed", "손절률 계산 오류"

    if stop_loss <= 0:
        return "failed", "손절률 0% 이하 매수 미전송"

    payload = {
        "Action": "Buy",
        "coin": market,
        "volume": BUY_VOLUME,
        "stop_loss": stop_loss
    }

    log.info(
        "BUY WEBHOOK | %s | volume=%s | stop_loss=%s",
        market,
        BUY_VOLUME,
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
                "BUY WEBHOOK | %s | HTTP %s",
                market,
                response.status_code
            )

            if not 200 <= response.status_code < 300:
                log.warning(
                    "웹훅 응답 오류 | %s | HTTP %s",
                    market,
                    response.status_code
                )

    except requests.RequestException as e:
        log.warning(
            "웹훅 연결 오류 | %s | %s",
            market,
            e
        )

    return "sent", None


# =========================================================
# 자동매수 상태 조회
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
# 자동매수 ON / OFF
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

            auto_buy_divergence_states.clear()

            auto_buy_generation += 1

            log.info("다이버전스 감시 상태 초기화")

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
# 신규 확정 다이버전스 감시
# =========================================================

def get_new_divergence_signals(rows):

    with auto_buy_state_lock:

        generation = auto_buy_generation

        if not get_auto_buy_info()["enabled"]:

            auto_buy_divergence_states.clear()

            return {}, generation

        previous_states = dict(
            auto_buy_divergence_states
        )

        current_states = {}
        new_signals = {}

        allowed_types = set(
            get_auto_buy_divergences()
        )

        now = datetime.now(KST)

        for row in rows:

            market = row["market"]

            for timeframe in get_active_timeframes():

                analysis = row.get(
                    "timeframe_analyses", {}
                ).get(timeframe, {})

                closed_start = analysis.get(
                    "last_closed_start"
                )

                if closed_start is None:
                    continue

                current_start = get_candle_start(
                    now,
                    timeframe
                )

                duration = timedelta(
                    minutes=TIMEFRAME_MINUTES[timeframe]
                )

                # 마지막 확정봉이 현재 진행봉 바로 직전이어야 함

                if closed_start + duration != current_start:
                    continue

                key = (market, timeframe)

                previous = previous_states.get(key)

                current_states[key] = closed_start

                # 최초 검색 기존 신호 매수 금지

                if previous is None:

                    log.info(
                        "다이버전스 최초 감시 | %s | %s",
                        market,
                        timeframe
                    )

                    continue

                # 동일 확정봉 반복 검사 방지

                if closed_start <= previous:
                    continue

                # 조회 누락 후 오래된 신호 매수 금지

                if previous + duration != closed_start:
                    continue

                signals = analysis.get(
                    "latest_confirmed_divergences", []
                )

                valid_signals = []

                for signal in signals:

                    if signal["type"] not in allowed_types:
                        continue

                    if signal["confirmed_at"] != current_start:
                        continue

                    if signal["confirmation_start"] != closed_start:
                        continue

                    valid_signals.append(signal)

                if valid_signals:

                    new_signals[
                        (
                            market,
                            timeframe,
                            candle_time_key(current_start)
                        )
                    ] = valid_signals

                    log.info(
                        "신규 다이버전스 확정 | %s | %s | %s",
                        market,
                        timeframe,
                        ", ".join(
                            DIVERGENCE_LABELS[s["type"]]
                            for s in valid_signals
                        )
                    )

        auto_buy_divergence_states.clear()

        auto_buy_divergence_states.update(
            current_states
        )

        return new_signals, generation


# =========================================================
# 동일 캔들 / 동일 다이버전스 중복 검사
# =========================================================

def has_duplicate_auto_signal(
    conn,
    market,
    timeframe,
    start_key,
    signal_type,
    pivot_key
):

    exists = conn.execute("""
        SELECT 1
        FROM auto_buy_signals
        WHERE market = ?
          AND timeframe = ?
          AND signal_start = ?
    """, (
        market,
        timeframe,
        start_key
    )).fetchone()

    if exists:
        return True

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
        return True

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
        return True

    exists = conn.execute("""
        SELECT 1
        FROM divergence_buy_signals
        WHERE market = ?
          AND timeframe = ?
          AND signal_type = ?
          AND pivot_start = ?
    """, (
        market,
        timeframe,
        signal_type,
        pivot_key
    )).fetchone()

    return exists is not None


# =========================================================
# RSI 다이버전스 자동 시장가 매수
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

    new_signals, generation = (
        get_new_divergence_signals(rows)
    )

    if not new_signals:
        return

    sorted_rows = sorted(
        rows,
        key=lambda x: x["volume_24h"],
        reverse=True
    )

    for row in sorted_rows:

        if not row.get("signal_pass"):
            continue

        market = row["market"]

        if "유의" in (row.get("market_status") or []):
            continue

        with order_db() as conn:

            if has_existing_market_buy(conn, market):

                log.info(
                    "기존 매수 기록 중복 차단 | %s",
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

            start = get_candle_start(
                datetime.now(KST),
                timeframe
            )

            start_key = candle_time_key(start)

            signals = new_signals.get(
                (market, timeframe, start_key)
            )

            if not signals:
                continue

            signal = signals[0]

            signal_type = signal["type"]

            if signal_type not in get_auto_buy_divergences():
                continue

            pivot_key = candle_time_key(
                signal["pivot_start"]
            )

            with order_db() as conn:

                if has_duplicate_auto_signal(
                    conn,
                    market,
                    timeframe,
                    start_key,
                    signal_type,
                    pivot_key
                ):
                    continue

            # 주문 직전 유의종목 확인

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

                continue

            request_id = (
                f"div:{market}:{timeframe}:"
                f"{signal_type}:{pivot_key}"
            )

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

                if get_candle_start(
                    datetime.now(KST),
                    timeframe
                ) != start:
                    continue

                if has_existing_market_buy(conn, market):
                    continue

                if has_duplicate_auto_signal(
                    conn,
                    market,
                    timeframe,
                    start_key,
                    signal_type,
                    pivot_key
                ):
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
                        stop_loss_mode,
                        signal_type,
                        pivot_start
                    )
                    VALUES (
                        ?, ?, ?, ?, ?,
                        'sending', ?, ?, NULL,
                        1, 'auto', ?, ?
                    )
                """, (
                    request_id,
                    market,
                    timeframe,
                    start_key,
                    AUTO_BUY_STOP_LOSS,
                    request_time,
                    request_time,
                    signal_type,
                    pivot_key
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
                    start_key
                ))

                conn.execute("""
                    INSERT INTO divergence_buy_signals (
                        market,
                        timeframe,
                        signal_type,
                        pivot_start,
                        confirmed_at,
                        created_at
                    )
                    VALUES (?, ?, ?, ?, ?, ?)
                """, (
                    market,
                    timeframe,
                    signal_type,
                    pivot_key,
                    start_key,
                    request_time
                ))

            log.info(
                "자동 시장가 매수 | %s | %s | %s | "
                "가격=%s→%s | RSI=%.2f→%.2f | 손절=%s%%",
                market,
                timeframe,
                DIVERGENCE_LABELS[signal_type],
                signal["previous_price"],
                signal["pivot_price"],
                signal["previous_rsi"],
                signal["pivot_rsi"],
                AUTO_BUY_STOP_LOSS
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
            detail="이미 종료된 캔들입니다."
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
            detail="현재 진행 캔들을 찾을 수 없습니다."
        )

    open_price = number(candle.get("open"))

    if open_price is None or open_price <= 0:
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
                status_code=409,
                detail="취소 가능한 예약이 없습니다."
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
                status_code=409,
                detail="삭제 가능한 시장가 매수 기록이 없습니다."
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
                status_code=409,
                detail="삭제 가능한 예약매수 기록이 없습니다."
            )

    return {
        "success": True,
        "message": "예약매수 기록을 삭제했습니다."
    }


# =========================================================
# 예약 및 시장가 매수 기록 조회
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

    if source != "manual":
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

            final_change = round(
                candle["change"],
                2
            )

        except Exception as e:

            log.warning(
                "예약매수 캔들 조회 실패 | %s | %s",
                market,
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

    if selected_stop_loss is not None and (
        stop_loss is None
        or stop_loss not in STOP_LOSS_OPTIONS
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


# =========================================================
# 예약매수 감시 스레드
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

                for reservation in get_pending_reservations():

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
# 수동 시장가 매수 기록 생성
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
                detail="이미 처리된 매수 요청입니다."
            )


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
                detail="매수 요청 상태가 변경되었습니다."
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
# 매수 API 요청 모델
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
            detail="자동매수 설정 오류"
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
# 업비트 마켓 전체 조회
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
                continue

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
                continue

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

    for key, hours in periods.items():

        start_hours, end_hours = hours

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
# RSI 계산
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


# =========================================================
# EMA 계산
# =========================================================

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
# RSI 상승 / 하락 돌파 표시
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
# EMA 정배열 / 역배열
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
        ema_map[period].tolist()
        for _, period, use in get_ema_settings()
        if use == "Y"
    ]

    previous_direction = None
    count = 0

    for i, candle in enumerate(periods):

        direction = get_alignment_direction([
            series[i]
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
# RSI 다이버전스 핵심 계산
# =========================================================

def is_confirmed_pivot_low(
    candles,
    index,
    left,
    right
):

    if index < left:
        return False

    if index + right >= len(candles):
        return False

    center = candles[index]["low"]

    left_values = [
        candles[i]["low"]
        for i in range(index - left, index)
    ]

    right_values = [
        candles[i]["low"]
        for i in range(index + 1, index + right + 1)
    ]

    return (
        all(center < value for value in left_values)
        and all(center < value for value in right_values)
    )


def is_confirmed_pivot_high(
    candles,
    index,
    left,
    right
):

    if index < left:
        return False

    if index + right >= len(candles):
        return False

    center = candles[index]["high"]

    left_values = [
        candles[i]["high"]
        for i in range(index - left, index)
    ]

    right_values = [
        candles[i]["high"]
        for i in range(index + 1, index + right + 1)
    ]

    return (
        all(center > value for value in left_values)
        and all(center > value for value in right_values)
    )


# =========================================================
# 캔들 연속성 확인
# =========================================================

def are_candles_continuous(
    candles,
    start_index,
    end_index
):

    for i in range(start_index + 1, end_index + 1):

        if candles[i - 1]["end"] != candles[i]["start"]:
            return False

    return True


# =========================================================
# 다이버전스 생성
# =========================================================

def create_divergence_signal(
    signal_type,
    previous,
    current,
    confirmation,
    price_key
):

    return {
        "type": signal_type,

        "label": DIVERGENCE_LABELS[signal_type],

        "previous_start": previous["start"],

        "pivot_start": current["start"],

        "confirmation_start": confirmation["start"],

        "confirmed_at": confirmation["end"],

        "previous_price": previous[price_key],

        "pivot_price": current[price_key],

        "previous_rsi": previous["rsi"],

        "pivot_rsi": current["rsi"]
    }


# =========================================================
# 일반 / 히든 다이버전스 확정 판정
# 진행 중인 봉 제외
# =========================================================

def apply_rsi_divergence_signals(
    periods,
    timeframe,
    now=None
):

    if now is None:
        now = datetime.now(KST)

    left = DIVERGENCE_LEFT
    right = DIVERGENCE_RIGHT

    enabled = set(
        get_enabled_divergences()
    )

    for candle in periods:

        candle["divergences"] = []
        candle["pivot_divergences"] = []

        candle["pivot_low"] = False
        candle["pivot_high"] = False

    # 마감된 캔들만 사용

    closed = [
        candle
        for candle in periods
        if candle["end"] <= now
    ]

    result = {
        "last_closed_start": (
            closed[-1]["start"] if closed else None
        ),

        "recent_divergences": [],

        "latest_confirmed_divergences": [],

        "all_divergences": []
    }

    if (
        left < 1
        or right < 1
        or DIVERGENCE_LOOKBACK < left + right + 1
    ):
        return result

    if len(closed) < left + right + 1:
        return result

    previous_low_index = None
    previous_high_index = None

    all_signals = []

    # 50봉 탐색 범위와 최근 신호 표시 범위를 함께 확보

    scan_start = max(
        left,
        len(closed)
        - DIVERGENCE_LOOKBACK
        - DIVERGENCE_SIGNAL_CANDLES
        - right
    )

    for i in range(
        scan_start,
        len(closed) - right
    ):

        current = closed[i]

        confirmation_index = i + right

        confirmation = closed[confirmation_index]

        current_rsi = number(
            current.get("rsi")
        )

        if current_rsi is None:
            continue

        # 좌측 및 우측 캔들 연속성 확인

        if not are_candles_continuous(
            closed,
            i - left,
            i + right
        ):
            continue

        # ================================================
        # 저점 다이버전스
        # ================================================

        if is_confirmed_pivot_low(
            closed,
            i,
            left,
            right
        ):

            current["pivot_low"] = True

            if previous_low_index is not None:

                previous = closed[previous_low_index]

                previous_rsi = number(
                    previous.get("rsi")
                )

                within_lookback = (
                    confirmation_index
                    - previous_low_index
                    < DIVERGENCE_LOOKBACK
                )

                continuous = are_candles_continuous(
                    closed,
                    previous_low_index,
                    confirmation_index
                )

                signal_type = None

                if (
                    previous_rsi is not None
                    and within_lookback
                    and continuous
                ):

                    # 일반 상승
                    # 가격 저점 하락 + RSI 저점 상승

                    if (
                        current["low"] < previous["low"]
                        and current_rsi > previous_rsi
                    ):
                        signal_type = "bullish"

                    # 히든 상승
                    # 가격 저점 상승 + RSI 저점 하락

                    elif (
                        current["low"] > previous["low"]
                        and current_rsi < previous_rsi
                    ):
                        signal_type = "hidden_bullish"

                if signal_type in enabled:

                    signal = create_divergence_signal(
                        signal_type,
                        previous,
                        current,
                        confirmation,
                        "low"
                    )

                    # 실제 신호가 확정된 캔들에 표시

                    confirmation["divergences"].append(
                        signal
                    )

                    current["pivot_divergences"].append(
                        signal
                    )

                    all_signals.append(signal)

            previous_low_index = i

        # ================================================
        # 고점 다이버전스
        # ================================================

        if is_confirmed_pivot_high(
            closed,
            i,
            left,
            right
        ):

            current["pivot_high"] = True

            if previous_high_index is not None:

                previous = closed[previous_high_index]

                previous_rsi = number(
                    previous.get("rsi")
                )

                within_lookback = (
                    confirmation_index
                    - previous_high_index
                    < DIVERGENCE_LOOKBACK
                )

                continuous = are_candles_continuous(
                    closed,
                    previous_high_index,
                    confirmation_index
                )

                signal_type = None

                if (
                    previous_rsi is not None
                    and within_lookback
                    and continuous
                ):

                    # 일반 하락
                    # 가격 고점 상승 + RSI 고점 하락

                    if (
                        current["high"] > previous["high"]
                        and current_rsi < previous_rsi
                    ):
                        signal_type = "bearish"

                    # 히든 하락
                    # 가격 고점 하락 + RSI 고점 상승

                    elif (
                        current["high"] < previous["high"]
                        and current_rsi > previous_rsi
                    ):
                        signal_type = "hidden_bearish"

                if signal_type in enabled:

                    signal = create_divergence_signal(
                        signal_type,
                        previous,
                        current,
                        confirmation,
                        "high"
                    )

                    confirmation["divergences"].append(
                        signal
                    )

                    current["pivot_divergences"].append(
                        signal
                    )

                    all_signals.append(signal)

            previous_high_index = i

    result["all_divergences"] = all_signals

    # 최근 6개 확정봉 기준 SIGNAL 표시

    recent_closed = closed[
        -DIVERGENCE_SIGNAL_CANDLES:
    ]

    result["recent_divergences"] = [
        signal
        for candle in recent_closed
        for signal in candle["divergences"]
    ]

    # 자동매수는 가장 최근 확정봉의 신호만 사용

    result["latest_confirmed_divergences"] = list(
        closed[-1]["divergences"]
    )

    return result


# =========================================================
# 개별 캔들 모양
# =========================================================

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
    current_price=None,
    now=None
):

    if df is None or df.empty:
        return []

    if now is None:
        now = datetime.now(KST)

    df = sort_dataframe(df)

    current_start = get_candle_start(
        now,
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

        "previous_pattern": [],
        "current_pattern": [],

        "consecutive_bullish": 0,
        "consecutive_bearish": 0,
        "consecutive_bullish_candles": 0,

        "last_closed_start": None,

        "recent_divergences": [],

        "latest_confirmed_divergences": [],

        "all_divergences": [],

        "divergence_pass": False,

        "bullish_divergence": False,

        "bearish_divergence": False,

        "hidden_bullish_divergence": False,

        "hidden_bearish_divergence": False
    }


# =========================================================
# 업비트 / OKX 공통 캔들 분석
# =========================================================

def analyze_candles(df, timeframe, price=None):

    result = empty_analysis(timeframe)

    if df is None or df.empty:
        return result

    now = datetime.now(KST)

    df = sort_dataframe(df)

    current_start = get_candle_start(
        now,
        timeframe
    )

    df = update_current_candle(
        df,
        current_start,
        price
    )

    periods = build_timeframe_periods(
        df,
        timeframe,
        price,
        now
    )

    if not periods:
        return result

    close = df["close"]

    ema_periods = {
        period
        for _, period, _ in get_ema_settings()
    }

    ema_map = {
        period: calculate_ema(close, period)
        for period in ema_periods
    }

    rsi = calculate_rsi(
        close,
        RSI_PERIOD
    )

    rsi_list = rsi.tolist()

    for i, candle in enumerate(periods):

        candle["rsi"] = number(
            rsi_list[i]
        )

        candle["patterns"] = get_candle_patterns(
            periods[i - 1] if i else None,
            candle
        )

    apply_rsi_breakout_signals(
        periods,
        rsi
    )

    apply_ema_alignment_counters(
        periods,
        ema_map
    )

    # RSI 다이버전스 확정 판정

    divergence_result = apply_rsi_divergence_signals(
        periods,
        timeframe,
        now
    )

    result.update(divergence_result)

    recent_divergences = (
        divergence_result["recent_divergences"]
    )

    recent_types = {
        signal["type"]
        for signal in recent_divergences
    }

    result.update({

        "divergence_pass": bool(
            recent_divergences
        ),

        "bullish_divergence": (
            "bullish" in recent_types
        ),

        "bearish_divergence": (
            "bearish" in recent_types
        ),

        "hidden_bullish_divergence": (
            "hidden_bullish" in recent_types
        ),

        "hidden_bearish_divergence": (
            "hidden_bearish" in recent_types
        )
    })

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
# SIGNAL 조건 설정
# =========================================================

def get_signal_conditions():

    divergence_text = " / ".join(
        DIVERGENCE_LABELS[key]
        for key in get_enabled_divergences()
    )

    return [

        (
            "daily_change",
            f"당일 변동률 > {DAILY_CHANGE_MIN:.2f}%",
            USE_SIGNAL_DAILY_CHANGE
        ),

        (
            "rsi_range",
            f"RSI {RSI_RANGE_MAX} 상승 또는 "
            f"{RSI_RANGE_MIN} 하락 돌파",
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
            "divergence",
            f"최근 {DIVERGENCE_SIGNAL_CANDLES}개 확정봉 "
            f"RSI 다이버전스 ({divergence_text})",
            USE_SIGNAL_DIVERGENCE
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
            for candle in candles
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

    divergence_types = set(
        get_enabled_divergences()
    )

    divergence_pass = any(
        signal["type"] in divergence_types
        for signal in analysis.get(
            "recent_divergences", []
        )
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
        ),

        "divergence": bool(divergence_pass)
    }

    for signal_type in DIVERGENCE_LABELS:

        checks[signal_type] = any(
            signal["type"] == signal_type
            for signal in analysis.get(
                "recent_divergences", []
            )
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

        passed = bool(
            keys
            and all(
                checks.get(key) is True
                for key in keys
            )
        )

        analysis["signal_pass"] = passed

        if passed:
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
            auto_buy_divergence_states.clear()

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

                log.exception(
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

            "volume_today": daily.get("volume_today"),

            "volume_prev_day": daily.get("volume_prev_day"),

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
        "UPBIT | TOP%s | 시간봉=%s | RSI DIV SIGNAL=%s",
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
            continue

    return sort_dataframe(
        pd.DataFrame(rows)
    )


# =========================================================
# OKX BTC 현재가 및 거래대금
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
# OKX 캔들 KST 변환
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

        except Exception as e:

            log.warning(
                "BTC %s 분석 오류: %s",
                timeframe,
                e
            )

            analyses[timeframe] = empty_analysis(
                timeframe
            )

    latest_btc_timeframe_data = analyses

    latest_btc_daily_change = calculate_btc_daily_change(
        price,
        daily_df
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

            try:
                update_okx_btc()

            except Exception as e:
                log.exception("OKX 업데이트 오류: %s", e)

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

    count = int(
        row.get("ema_alignment_count", 0) or 0
    )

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
        "alignment-small"
        if candle
        else "alignment-badge"
    )

    return (
        f'<span class="{css} alignment-{direction}">'
        f'{label} {count}/{ALIGNMENT_SIGNAL_MAX_CANDLES}'
        f'</span>'
    )


# =========================================================
# 다이버전스 배지
# =========================================================

def divergence_badge(signal_type, short=False):

    labels = (
        DIVERGENCE_SHORT_LABELS
        if short else DIVERGENCE_LABELS
    )

    label = labels.get(signal_type)

    if not label:
        return ""

    css = signal_type.replace("_", "-")

    size = "div-small" if short else ""

    return (
        f'<span class="div-badge div-{css} {size}">'
        f'{label}</span>'
    )


def divergence_summary_html(analysis):

    signals = analysis.get(
        "recent_divergences", []
    )

    if not signals:
        return ""

    boxes = []

    for signal in reversed(signals):

        confirmed = signal["confirmed_at"].strftime(
            "%m/%d %H:%M"
        )

        pivot = signal["pivot_start"].strftime(
            "%m/%d %H:%M"
        )

        previous_price = fmt_price(
            signal["previous_price"]
        )

        current_price = fmt_price(
            signal["pivot_price"]
        )

        previous_rsi = signal["previous_rsi"]

        current_rsi = signal["pivot_rsi"]

        boxes.append(f"""
        <div class="div-detail">

            <div class="div-detail-head">

                {divergence_badge(signal["type"])}

                <span>확정 {confirmed}</span>

                <span>피벗 {pivot}</span>

            </div>

            <div class="div-detail-values">

                <span>
                    가격 {previous_price} → {current_price}
                </span>

                <strong>
                    RSI {previous_rsi:.1f} → {current_rsi:.1f}
                </strong>

            </div>

        </div>
        """)

    return (
        '<div class="div-summary">'
        + "".join(boxes)
        + "</div>"
    )


# =========================================================
# 코인 현재가 / 시장경보
# =========================================================

def coin_subline_html(row):

    statuses = []

    for status in row.get("market_status", []):

        if status == "유의":
            statuses.append(
                '<span class="warning-badge">유의 종목</span>'
            )

        elif status == "시장경보":
            statuses.append(
                '<span class="caution-badge">시장경보</span>'
            )

    if "4h" in row.get("signal_timeframes", []):

        statuses.append(
            '<span class="pass">4시간 통과</span>'
        )

    return f"""
    <div class="coin-subline">

        <span>
            현재가
            <strong>{fmt_price(row.get("current_price"))}</strong>
        </span>

        <span>
            {fmt_change(row.get("daily_change"))}
        </span>

        {''.join(statuses)}

    </div>
    """


# =========================================================
# 캔들 모양 HTML
# =========================================================

def candle_icon_html(candle):

    try:

        o, h, l, c = [
            float(candle[key])
            for key in ("open", "high", "low", "close")
        ]

    except Exception:
        return "—"

    if any(not math.isfinite(v) for v in (o, h, l, c)):
        return "—"

    if h < l or h < max(o, c) or l > min(o, c):
        return "—"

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

    top = max(0, min(26, top))

    height = max(1, min(27 - top, height))

    return f"""
    <div class="candle-visual">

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
        css, text = "zero", "-"

    elif v > 0:
        css, text = "up", f"+{v:.2f}%"

    elif v < 0:
        css, text = "down", f"{v:.2f}%"

    else:
        css, text = "zero", "0.00%"

    return (
        f'<div class="candle-change {css}">'
        f'{text}</div>'
    )


def rsi_html(v):

    v = number(v)

    if v is None:
        return '<div class="rsi-value">RSI -</div>'

    css = (
        "low"
        if v <= 50
        else "middle"
        if v < 70
        else "high"
    )

    return (
        f'<div class="rsi-value rsi-{css}">'
        f'RSI {v:.1f}</div>'
    )


def candle_trade_value_html(v, currency="원"):

    text = (
        "-"
        if number(v) is None
        else f"{fmt_vol(v)} {currency}"
    )

    return f'<div class="candle-volume">{text}</div>'


# =========================================================
# 최근 6개 캔들 HTML
# =========================================================

def last_three_pattern_html(
    row,
    trade_currency="원"
):

    candles = (
        row.get("last_three_patterns") or []
    )[-DISPLAY_CANDLE_COUNT:]

    boxes = []

    for candle in candles:

        parts = candle.get(
            "label", "-"
        ).split(" ", 1)

        date = html.escape(parts[0])

        clock = (
            html.escape(parts[1])
            if len(parts) > 1
            else ""
        )

        live = (
            '<span class="live">진행</span>'
            if candle.get("active")
            else ""
        )

        signals = candle.get("divergences", [])

        classes = []

        if signals:

            signal_type = signals[0]["type"].replace(
                "_", "-"
            )

            classes.append(
                f"card-{signal_type}"
            )

        elif candle.get("rsi_bullish_breakout"):

            classes.append("rsi-break-high")

        elif candle.get("rsi_bearish_breakout"):

            classes.append("rsi-break-low")

        signal_badges = "".join(
            divergence_badge(
                signal["type"],
                short=True
            )
            for signal in signals
        )

        boxes.append(f"""
        <div class="candle-item {' '.join(classes)}">

            <div class="candle-label">

                <div>{date}</div>

                <div>{clock} {live}</div>

                {alignment_badge(candle, candle=True)}

            </div>

            <div class="candle-div">
                {signal_badges}
            </div>

            {candle_icon_html(candle)}

            {candle_change_html(candle.get("change"))}

            {rsi_html(candle.get("rsi"))}

            {candle_trade_value_html(
                candle.get("trade_value"),
                trade_currency
            )}

        </div>
        """)

    count = max(1, len(candles))

    return (
        '<div class="candle-list" '
        f'style="grid-template-columns:'
        f'repeat({count},minmax(0,1fr));">'
        + "".join(boxes)
        + "</div>"
    )


# =========================================================
# 매수 버튼 데이터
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
# 자동매수 제어판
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

    css = "active" if enabled else "inactive"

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

    description = (
        get_auto_buy_divergence_text()
        if enabled and available
        else "자동 시장가 매수 중지"
        if not enabled
        else "매수 기능 비활성화"
    )

    return f"""
    <section class="panel auto-panel {css}">

        <div class="auto-header">

            <strong>
                자동 시장가 매수
                <small>{active}봉</small>
            </strong>

            <span class="auto-state {css}">
                ● {status}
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
                    {info["sending"]}건
                </strong>
            </div>

            <div>
                <span>매수완료</span>
                <strong class="up">
                    {info["completed"]}건
                </strong>
            </div>

        </div>

        <div class="auto-buttons">

            <button
                type="button"
                class="auto-control enable"
                data-auto-buy-toggle="1"
                {on_disabled}
            >
                자동매수 ON
            </button>

            <button
                type="button"
                class="auto-control disable"
                data-auto-buy-toggle="0"
                {off_disabled}
            >
                자동매수 OFF
            </button>

        </div>

        <div class="auto-description">

            <span>{description}</span>

            <span>
                {UPDATE_MINUTES}분 감시 · 미전송 {info["failed"]}건
            </span>

        </div>

        <div class="auto-description">

            <span>
                RSI {RSI_PERIOD} · 좌 {DIVERGENCE_LEFT}봉
                · 우 {DIVERGENCE_RIGHT}봉 확정
            </span>

            <span>중복매수 차단</span>

        </div>

    </section>
    """


# =========================================================
# 수동 시장가 및 예약매수 버튼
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

    reservation_states = reservation_states or {}

    start = get_candle_start(
        datetime.now(KST),
        timeframe
    )

    start_key = candle_time_key(start)

    end = start + timedelta(
        minutes=TIMEFRAME_MINUTES[timeframe]
    )

    reservation = reservation_states.get(
        (market, timeframe, start_key),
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

    attributes = buy_button_attributes(
        market,
        timeframe,
        start
    )

    reserve_text = {

        "pending": "예약완료",
        "sending": "전송중",
        "sent": "매수완료",
        "unknown": "처리중단",
        "interrupted": "처리중단",
        "failed": "매수미전송"

    }.get(status, "예약매수")

    reserve_css = (
        "reserve-complete"
        if status == "pending"
        else "reserve-sent"
        if status == "sent"
        else "reserve-error"
        if status in ("failed", "unknown", "interrupted")
        else "reserve-buy"
    )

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

    note = (
        f'예약마감 {end.strftime("%m/%d %H:%M")} · KST'
    )

    if current_candle is None:

        note = "현재 진행 캔들 조회 대기 · 예약매수 불가"

    elif status == "pending":

        saved = reservation.get("stop_loss")

        saved_text = (
            fmt_stop_loss(saved)
            if saved is not None
            else "기존 종가 변동률 방식"
        )

        note = (
            f"수동예약 대기 · 손절 {saved_text} · "
            f'{end.strftime("%m/%d %H:%M")} 마감'
        )

    return f"""
    <div class="common-buy-panel" data-selected-stop="">

        <div class="stop-heading">

            <strong>손절률 %</strong>

            <span class="stop-loss-selected">
                미선택
            </span>

        </div>

        <div class="stop-grid">
            {numbers}
        </div>

        <div class="common-buy-actions">

            <button
                type="button"
                class="candle-buy-button market-buy"
                data-action="market"
                data-available="{int(enabled)}"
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

        <div class="buy-note">
            {html.escape(note)}
        </div>

    </div>
    """


# =========================================================
# 시장가 매수 기록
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

    completed_count = sum(
        row["status"] == "sent"
        for row in market_buy_records
    )

    auto_count = sum(
        row.get("stop_loss_mode") == "auto"
        for row in market_buy_records
    )

    boxes = []

    for row in market_buy_records:

        market = row["market"]

        timeframe = row["timeframe"]

        status = row["status"]

        start = datetime.fromisoformat(
            row["candle_start"]
        )

        automatic = row.get("stop_loss_mode") == "auto"

        source = "자동" if automatic else "수동"

        source_css = "auto" if automatic else "manual"

        request_id = html.escape(
            str(row["request_id"]),
            quote=True
        )

        attributes = buy_button_attributes(
            market,
            timeframe,
            start
        )

        signal_badge = divergence_badge(
            row.get("signal_type")
        )

        status_text = html.escape(
            status_labels.get(status, status)
        )

        status_css = (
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
                type="button"
                class="candle-buy-button delete-button"
                data-action="delete_market"
                data-request-id="{request_id}"
                {attributes}
                {"" if ORDER_DASHBOARD_PASSWORD else "disabled"}
            >
                삭제
            </button>
            """

        error_html = ""

        if status == "failed" and row.get("error_message"):

            error_html = (
                '<div class="down">'
                + html.escape(str(row["error_message"]))
                + "</div>"
            )

        stop_loss = (
            row.get("stop_loss")
            if row.get("stop_loss_ready", 1)
            else None
        )

        stop_label = (
            "손절"
            if row.get("stop_loss_mode") in ("auto", "manual")
            else "변동률"
        )

        boxes.append(f"""
        <div class="history-item">

            <div class="history-info">

                <div class="history-title">

                    <strong>
                        {html.escape(market.replace("KRW-", ""))}
                    </strong>

                    <span class="source {source_css}">
                        {source}
                    </span>

                    <span>
                        {get_timeframe_label(timeframe)}
                    </span>

                    <span class="yellow">
                        {stop_label} {fmt_stop_loss(stop_loss)}
                    </span>

                    {signal_badge}

                </div>

                <div class="history-time">
                    요청 캔들 {start.strftime("%m/%d %H:%M")}
                </div>

                <div class="history-time">
                    요청 {html.escape(str(row["created_at"]))}
                </div>

                <div class="history-time">
                    처리 {html.escape(str(row["updated_at"]))}
                </div>

                {error_html}

            </div>

            <div class="history-actions">

                <span class="history-status {status_css}">
                    {status_text}
                </span>

                {delete_html}

            </div>

        </div>
        """)

    return f"""
    <section class="panel">

        <div class="panel-heading">

            <strong>
                시장가 매수
                <span class="count">
                    전체 {len(market_buy_records)}
                </span>
                <span class="count">
                    자동 {auto_count}
                </span>
                <span class="count">
                    완료 {completed_count}
                </span>
            </strong>

            <small>전송 시도 기준</small>

        </div>

        {''.join(boxes)}

    </section>
    """


# =========================================================
# 예약매수 관리
# =========================================================

def reservation_section(reservation_states):

    reservations = [

        row for row in reservation_states.values()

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

    active = sorted(
        [
            row for row in reservations
            if row["status"] != "sent"
        ],
        key=lambda x: x["candle_end"]
    )

    completed = sorted(
        [
            row for row in reservations
            if row["status"] == "sent"
        ],
        key=lambda x: x["updated_at"],
        reverse=True
    )

    reservations = active + completed

    pending_count = sum(
        row["status"] == "pending"
        for row in reservations
    )

    auto_pending_count = sum(
        row["status"] == "pending"
        and row.get("source") == "auto"
        for row in reservations
    )

    labels = {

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

        attributes = buy_button_attributes(
            market,
            timeframe,
            start
        )

        source = (
            "자동"
            if row.get("source") == "auto"
            else "수동"
        )

        stop = row.get("stop_loss")

        stop_text = (
            f"손절 {fmt_stop_loss(stop)}"
            if stop is not None
            else "기존 종가 변동률 방식"
        )

        action_html = ""

        if status in ("sent", "failed"):

            action_html = f"""
            <button
                type="button"
                class="candle-buy-button delete-button"
                data-action="delete_reservation"
                {attributes}
                {"" if ORDER_DASHBOARD_PASSWORD else "disabled"}
            >
                삭제
            </button>
            """

        elif status == "pending":

            action_html = f"""
            <button
                type="button"
                class="candle-buy-button cancel-button"
                data-action="cancel"
                {attributes}
                {"" if ORDER_DASHBOARD_PASSWORD else "disabled"}
            >
                예약취소
            </button>
            """

        status_css = (
            "up" if status == "sent"
            else "down" if status == "failed"
            else "yellow"
        )

        error_html = ""

        if row.get("error_message"):

            error_html = (
                '<div class="down">'
                + html.escape(str(row["error_message"]))
                + "</div>"
            )

        legacy_html = ""

        if stop is None and row.get("final_change") is not None:

            legacy_html = (
                "<div>종가 변동률 "
                + fmt_change(row.get("final_change"))
                + "</div>"
            )

        boxes.append(f"""
        <div class="history-item">

            <div class="history-info">

                <div class="history-title">

                    <strong>
                        {html.escape(market.replace("KRW-", ""))}
                    </strong>

                    <span>{source}</span>

                    <span>{get_timeframe_label(timeframe)}</span>

                    <span class="yellow">{stop_text}</span>

                </div>

                <div class="history-time">
                    {start.strftime("%m/%d %H:%M")}
                    ~
                    {end.strftime("%m/%d %H:%M")}
                </div>

                <div class="history-time">
                    처리 {html.escape(str(row["updated_at"]))}
                </div>

                {legacy_html}

                {error_html}

            </div>

            <div class="history-actions">

                <span class="history-status {status_css}">
                    {html.escape(labels.get(status, status))}
                </span>

                {action_html}

            </div>

        </div>
        """)

    return f"""
    <section class="panel">

        <div class="panel-heading">

            <strong>
                예약매수
                <span class="count">대기 {pending_count}</span>
                <span class="count">자동 {auto_pending_count}</span>
                <span class="count">완료 {len(completed)}</span>
            </strong>

            <small>종가 실행</small>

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
        f'<span class="{css}">'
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

            symbol = "✓"
            css = "up"
            text = "통과"

        elif value is False:

            symbol = "✕"
            css = "down"
            text = "미통과"

        else:

            symbol = "-"
            css = "zero"
            text = "확인불가"

        boxes.append(f"""
        <div class="check-item">

            <span class="{css}">{symbol}</span>

            <span>{html.escape(label)}</span>

            <strong class="{css}">{text}</strong>

        </div>
        """)

    if USE_SIGNAL_DIVERGENCE == "Y":

        for signal_type in get_enabled_divergences():

            detected = checks.get(signal_type)

            text = "발생" if detected else "없음"

            boxes.append(f"""
            <div class="check-item">

                {divergence_badge(signal_type)}

                <span>{text}</span>

            </div>
            """)

    return f"""
    <div class="checklist">

        <strong>
            {get_timeframe_label(timeframe)} 체크리스트
        </strong>

        {''.join(boxes)}

    </div>
    """


# =========================================================
# 거래대금 HTML
# =========================================================

def volume_grid_html(row, css="", btc=False):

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
    <div class="volume-grid {css}">
        {''.join(boxes)}
    </div>
    """


# =========================================================
# 시간봉별 캔들 영역
# =========================================================

def timeframe_candle_section(
    row,
    timeframe,
    analysis,
    reservation_states=None
):

    label = get_timeframe_label(timeframe)

    passed = timeframe in row.get(
        "signal_timeframes", []
    )

    heading = (
        label
        if timeframe == "1d"
        else label + "봉"
    )

    return f"""
    <div class="timeframe-analysis">

        <div class="timeframe-heading">

            <strong>{heading}</strong>

            {pass_badge(passed)}

            {alignment_badge(analysis)}

            <small>
                최근 {DISPLAY_CANDLE_COUNT}봉 · RSI({RSI_PERIOD})
            </small>

        </div>

        {signal_checklist_html(row, timeframe, analysis)}

        {divergence_summary_html(analysis)}

        <div class="candle-section">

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

        label = get_timeframe_label(timeframe)

        heading = (
            label
            if timeframe == "1d"
            else label + "봉"
        )

        sections.append(f"""
        <div class="btc-candle-section">

            <div class="timeframe-heading">

                <strong>{heading}</strong>

                {alignment_badge(analysis)}

                <small>
                    최근 {DISPLAY_CANDLE_COUNT}봉 · RSI({RSI_PERIOD})
                </small>

            </div>

            {divergence_summary_html(analysis)}

            {last_three_pattern_html(analysis, "💲")}

        </div>
        """)

    if not active:

        sections.append("""
        <div class="empty">
            BTC 표시 시간봉이 설정되지 않았습니다.
        </div>
        """)

    return f"""
    <section class="panel btc-panel">

        <div class="btc-header">

            <strong>
                <span class="btc-logo">₿</span>
                BTC / USDT
                <small>OKX</small>
            </strong>

            <small>KST</small>

        </div>

        <div class="btc-main">

            <strong class="btc-price">
                {fmt_price(latest_btc_okx_price)}
            </strong>

            <strong class="btc-change">
                {fmt_change(latest_btc_daily_change)}
            </strong>

        </div>

        {volume_grid_html(
            latest_btc_volume_data,
            "btc-volume",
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

    rank = row.get(
        "volume_rank" if signal else "rank",
        "-"
    )

    css = "signal-card" if signal else "coin-card"

    return f"""
    <article class="{css}">

        <div class="coin-head">

            <span class="rank">#{rank}</span>

            <div class="coin-name-block">

                <strong class="coin-name">
                    {html.escape(row["name"])}
                </strong>

                {coin_subline_html(row)}

            </div>

        </div>

        {volume_grid_html(row)}

        {''.join(sections)}

    </article>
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
        <div class="empty">
            SIGNAL 시간봉 설정이 없습니다.
        </div>
        """

    elif not conditions:

        body = """
        <div class="empty">
            활성화된 SIGNAL 조건이 없습니다.
        </div>
        """

    elif not latest_signal_data:

        body = """
        <div class="empty">
            현재 RSI 다이버전스 SIGNAL 종목 없음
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

    condition_html = "".join(
        f"<span>{html.escape(text)}</span>"
        for text in conditions
    )

    legend = "".join(
        divergence_badge(signal_type)
        for signal_type in get_enabled_divergences()
    )

    return f"""
    <section class="panel signal-panel">

        <div class="panel-heading">

            <strong>
                RSI DIVERGENCE SIGNAL

                <span class="count">
                    {len(latest_signal_data)}
                </span>
            </strong>

            <small>
                {timeframe_text} · TOP {TOP_N}
            </small>

        </div>

        <div class="signal-legend">
            {legend}
        </div>

        <div class="signal-condition">

            <span>
                RSI {RSI_PERIOD}
            </span>

            <span>
                탐색 {DIVERGENCE_LOOKBACK}봉
            </span>

            <span>
                좌 {DIVERGENCE_LEFT} / 우 {DIVERGENCE_RIGHT}
            </span>

            <span>
                확정봉 기준
            </span>

            {condition_html}

        </div>

        <div class="signal-list">
            {body}
        </div>

    </section>
    """


# =========================================================
# 거래대금 TOP 영역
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
        <div class="empty">
            현재 거래대금 TOP{TOP_N} 데이터 없음
        </div>
        """

    return f"""
    <section class="panel">

        <div class="panel-heading">

            <strong>
                RANKING TOP {TOP_N}
            </strong>

            <small>
                업비트 24시간 거래대금 순
            </small>

        </div>

        {cards}

    </section>
    """


# =========================================================
# 컴팩트 모바일 대시보드 CSS
# =========================================================

CSS = """

:root {
    color-scheme:dark;
    --bg:#080e17;
    --panel:#111c28;
    --panel2:#182536;
    --panel3:#0b1420;
    --line:#29394b;
    --soft:#213043;
    --text:#edf2f7;
    --muted:#94a3b8;
    --green:#35d6a0;
    --red:#ff7485;
    --yellow:#e8c56e;
    --blue:#60a5fa;
    --orange:#ffab51;
}

* {
    box-sizing:border-box;
}

html {
    min-height:100%;
    background:var(--bg);
    -webkit-text-size-adjust:100%;
}

body {
    width:100%;
    max-width:1000px;
    margin:0 auto;
    padding:7px;
    background:var(--bg);
    color:var(--text);
    font-family:-apple-system,BlinkMacSystemFont,
        "Noto Sans KR","Malgun Gothic",Arial,sans-serif;
    font-size:11px;
    line-height:1.25;
    letter-spacing:-.2px;
}

button {
    appearance:none;
    -webkit-appearance:none;
    font-family:inherit;
    font-weight:900;
    cursor:pointer;
    touch-action:manipulation;
}

button:active:not(:disabled) {
    filter:brightness(1.25);
}

button:disabled {
    opacity:.45;
    cursor:default;
}

button:focus-visible {
    outline:2px solid white;
    outline-offset:1px;
}

small {
    color:var(--muted);
    font-size:9px;
    font-weight:700;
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
}

.zero {
    color:var(--muted);
}

section {
    margin-bottom:6px;
}

.panel {
    overflow:hidden;
    border:1px solid var(--line);
    border-radius:6px;
    background:var(--panel);
}

.panel-heading {
    display:flex;
    align-items:center;
    justify-content:space-between;
    gap:5px;
    min-height:30px;
    padding:5px 7px;
    background:var(--panel2);
    border-bottom:1px solid var(--line);
    font-size:12px;
}

.count {
    display:inline-flex;
    padding:2px 5px;
    border-radius:3px;
    color:var(--green);
    background:rgba(53,214,160,.12);
    font-size:9px;
    font-weight:900;
}

.empty {
    padding:16px 5px;
    color:var(--muted);
    text-align:center;
}


/* 상단 */

.dashboard-header {
    display:flex;
    align-items:center;
    justify-content:space-between;
    gap:5px;
    padding:4px 1px 7px;
    margin-bottom:6px;
    border-bottom:1px solid var(--line);
}

.dashboard-brand {
    display:flex;
    align-items:center;
    gap:6px;
}

.dashboard-logo {
    display:flex;
    justify-content:center;
    align-items:center;
    width:26px;
    height:26px;
    color:var(--green);
    background:#11342c;
    border:1px solid #24674f;
    border-radius:5px;
    font-size:16px;
    font-weight:900;
}

.dashboard-title {
    margin:0;
    font-size:15px;
    font-weight:900;
}

.dashboard-subtitle {
    margin-top:3px;
    color:var(--muted);
    font-size:9px;
}

.dashboard-status {
    display:flex;
    flex-direction:column;
    align-items:flex-end;
    gap:3px;
}

.server-status {
    color:var(--green);
    background:#142e28;
    padding:2px 5px;
    border-radius:3px;
    font-size:8px;
    font-weight:900;
}

.server-status.waiting {
    color:var(--yellow);
    background:#31291b;
}


/* BTC */

.btc-panel {
    padding:7px;
    background:linear-gradient(135deg,#182738,#101a27);
    border-color:#304458;
}

.btc-header,
.btc-main {
    display:flex;
    align-items:center;
    justify-content:space-between;
    gap:5px;
}

.btc-header strong {
    display:flex;
    align-items:center;
    gap:5px;
    font-size:12px;
}

.btc-logo {
    display:inline-flex;
    align-items:center;
    justify-content:center;
    width:22px;
    height:22px;
    border-radius:50%;
    background:#f5a623;
    color:white;
    font-size:16px;
}

.btc-main {
    margin:5px 0;
}

.btc-price {
    font-size:23px;
    font-weight:900;
    letter-spacing:-.6px;
}

.btc-change {
    font-size:13px;
}

.btc-candle-section {
    margin-top:6px;
    padding-top:4px;
    border-top:1px solid var(--line);
}


/* 자동매수 */

.auto-panel {
    padding:7px;
}

.auto-panel.active {
    background:linear-gradient(145deg,#132b29,#131e2d 65%);
    border-color:#28765b;
}

.auto-header {
    display:flex;
    align-items:center;
    justify-content:space-between;
    margin-bottom:5px;
    font-size:12px;
}

.auto-state {
    min-width:45px;
    text-align:center;
    padding:3px 6px;
    border-radius:4px;
    font-size:10px;
    font-weight:900;
}

.auto-state.active {
    color:#66edb8;
    background:#174a39;
    border:1px solid var(--green);
}

.auto-state.inactive {
    color:#ff8794;
    background:#382630;
    border:1px solid #744553;
}

.auto-grid {
    display:grid;
    grid-template-columns:repeat(3,minmax(0,1fr));
    gap:4px;
}

.auto-grid > div {
    display:flex;
    flex-direction:column;
    align-items:center;
    justify-content:center;
    gap:3px;
    min-height:42px;
    background:var(--panel3);
    border:1px solid var(--line);
    border-radius:4px;
}

.auto-grid span {
    color:var(--muted);
    font-size:9px;
}

.auto-grid strong {
    font-size:15px;
}

.auto-buttons {
    display:grid;
    grid-template-columns:1fr 1fr;
    gap:4px;
    margin-top:5px;
}

.auto-control {
    min-height:33px;
    padding:3px;
    border-radius:4px;
    color:white;
    font-size:11px;
}

.enable {
    background:#168653;
    border:1px solid var(--green);
}

.disable {
    background:#a83242;
    border:1px solid var(--red);
}

.auto-control:disabled {
    background:#263344;
    border:1px solid #3b4c5e;
    color:#a1b2c5;
    opacity:.7;
}

.auto-description {
    display:flex;
    align-items:center;
    justify-content:space-between;
    flex-wrap:wrap;
    gap:3px 6px;
    margin-top:5px;
    color:var(--muted);
    font-size:9px;
    font-weight:700;
}

.auto-panel.active .auto-description span:first-child {
    color:var(--green);
}


/* 거래대금 */

.volume-grid {
    display:grid;
    grid-template-columns:repeat(3,minmax(0,1fr));
    background:var(--panel3);
    border-top:1px solid var(--soft);
    border-bottom:1px solid var(--soft);
}

.volume-grid > div {
    min-width:0;
    min-height:34px;
    display:flex;
    flex-direction:column;
    align-items:center;
    justify-content:center;
    padding:3px 2px;
    gap:3px;
    text-align:center;
}

.volume-grid > div + div {
    border-left:1px solid var(--line);
}

.volume-grid span {
    color:var(--muted);
    font-size:9px;
    font-weight:700;
}

.volume-grid strong {
    font-size:12px;
    font-weight:900;
    white-space:nowrap;
}

.btc-volume {
    border:1px solid var(--line);
    border-radius:4px;
}

.btc-volume strong {
    color:var(--yellow);
}


/* SIGNAL */

.signal-list {
    padding:3px;
}

.signal-condition,
.signal-legend {
    display:flex;
    align-items:center;
    gap:4px;
    padding:5px;
    background:#101a27;
    border-bottom:1px solid var(--line);
    overflow-x:auto;
    scrollbar-width:none;
    white-space:nowrap;
}

.signal-condition::-webkit-scrollbar,
.signal-legend::-webkit-scrollbar {
    display:none;
}

.signal-condition span {
    flex:0 0 auto;
    padding:2px 4px;
    color:#a9bacc;
    background:#1c2a39;
    border:1px solid #2b3c50;
    border-radius:3px;
    font-size:9px;
}

.signal-card,
.coin-card {
    overflow:hidden;
    background:var(--panel);
    border:1px solid #344557;
    border-radius:5px;
}

.signal-card {
    margin-bottom:4px;
}

.signal-card:last-child {
    margin-bottom:0;
}

.coin-card {
    margin:4px;
}

.coin-head {
    display:flex;
    align-items:center;
    gap:6px;
    min-height:34px;
    padding:5px 6px;
    background:var(--panel2);
}

.rank {
    display:inline-flex;
    align-items:center;
    justify-content:center;
    min-width:23px;
    min-height:20px;
    padding:2px 4px;
    color:var(--yellow);
    background:#302c25;
    border:1px solid #544a33;
    border-radius:3px;
    font-size:10px;
    font-weight:900;
}

.coin-name-block {
    display:flex;
    align-items:center;
    flex-wrap:wrap;
    min-width:0;
    gap:3px 8px;
}

.coin-name {
    font-size:14px;
    font-weight:900;
}

.coin-subline {
    display:flex;
    align-items:center;
    flex-wrap:wrap;
    gap:3px 6px;
    color:#a8b6c7;
    font-size:9px;
}

.coin-subline strong,
.coin-subline .up,
.coin-subline .down,
.coin-subline .zero {
    font-size:12px;
    font-weight:900;
}

.coin-subline strong {
    color:var(--text);
}

.warning-badge,
.caution-badge {
    padding:2px 4px;
    border-radius:3px;
    font-size:9px;
    font-weight:900;
}

.warning-badge {
    background:#b82f45;
    color:white;
}

.caution-badge {
    color:#17130a;
    background:var(--yellow);
}


/* 시간봉 */

.timeframe-analysis {
    border-bottom:1px solid var(--line);
}

.timeframe-heading {
    min-height:25px;
    display:flex;
    align-items:center;
    flex-wrap:wrap;
    gap:4px;
    padding:3px 5px;
    background:#172332;
    font-size:10px;
}

.timeframe-heading small {
    margin-left:auto;
}

.pass,
.fail,
.alignment-small,
.alignment-badge {
    display:inline-flex;
    align-items:center;
    justify-content:center;
    padding:2px 4px;
    border-radius:3px;
    font-size:9px;
    font-weight:900;
    line-height:1.1;
    white-space:nowrap;
}

.pass,
.alignment-bullish {
    color:var(--green);
    background:rgba(53,214,160,.12);
    border:1px solid rgba(53,214,160,.4);
}

.alignment-bearish {
    color:var(--red);
    background:rgba(255,116,133,.12);
    border:1px solid rgba(255,116,133,.4);
}

.fail {
    color:var(--muted);
    background:rgba(148,163,184,.1);
    border:1px solid rgba(148,163,184,.25);
}

.alignment-small {
    max-width:100%;
    margin-top:1px;
    padding:1px 2px;
    font-size:7px;
}


/* 다이버전스 배지 */

.div-badge {
    display:inline-flex;
    align-items:center;
    justify-content:center;
    flex:0 0 auto;
    padding:3px 5px;
    border-radius:3px;
    white-space:nowrap;
    font-size:9px;
    font-weight:900;
    line-height:1.1;
}

.div-bullish {
    color:#65f6bb;
    background:#124633;
    border:1px solid #35d6a0;
}

.div-bearish {
    color:#ff9aa8;
    background:#522333;
    border:1px solid #ff7485;
}

.div-hidden-bullish {
    color:#9acbff;
    background:#163e69;
    border:1px solid #60a5fa;
}

.div-hidden-bearish {
    color:#ffc083;
    background:#583817;
    border:1px solid #ffab51;
}

.div-small {
    padding:1px 3px;
    font-size:7px;
}

.div-summary {
    padding:3px 5px;
    background:#101a27;
    border-bottom:1px solid var(--line);
}

.div-detail {
    padding:4px 0;
}

.div-detail + .div-detail {
    border-top:1px solid var(--line);
}

.div-detail-head,
.div-detail-values {
    display:flex;
    align-items:center;
    flex-wrap:wrap;
    gap:3px 7px;
    color:#a9bbcd;
    font-size:9px;
}

.div-detail-values {
    margin-top:4px;
    justify-content:space-between;
    color:#c5d4e4;
}

.div-detail-values strong {
    color:var(--yellow);
}


/* 캔들 */

.candle-section {
    padding:5px 4px;
    background:var(--panel3);
}

.candle-list {
    display:grid;
    width:100%;
    gap:3px;
}

.candle-item {
    min-width:0;
    height:122px;
    display:grid;
    grid-template-rows:29px 12px minmax(0,1fr) 13px 14px 12px;
    row-gap:2px;
    align-items:center;
    padding:3px 1px;
    background:#142131;
    border:1px solid #304052;
    border-radius:4px;
    overflow:hidden;
    text-align:center;
}

.candle-label {
    display:flex;
    flex-direction:column;
    align-items:center;
    justify-content:center;
    min-width:0;
    line-height:1.1;
    color:#cbd5e1;
    font-size:8px;
    font-weight:800;
    white-space:nowrap;
    overflow:hidden;
}

.live {
    color:var(--yellow);
    font-size:6px;
    font-weight:900;
}

.candle-div {
    display:flex;
    align-items:center;
    justify-content:center;
    height:12px;
    gap:1px;
    overflow:hidden;
}

.candle-visual {
    display:flex;
    align-items:center;
    justify-content:center;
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
}

.mini-candle .body {
    position:absolute;
    left:1px;
    width:8px;
    min-height:1px;
    border-radius:1px;
    z-index:2;
}

.mini-candle.bullish .body {
    background:var(--green);
}

.mini-candle.bearish .body {
    background:var(--red);
}

.mini-candle.neutral .body {
    background:#aab6c1;
}

.candle-change,
.candle-volume {
    font-weight:900;
    white-space:nowrap;
    overflow:hidden;
    line-height:1;
}

.candle-change {
    font-size:9px;
}

.candle-volume {
    color:var(--yellow);
    font-size:8px;
}

.rsi-value {
    display:flex;
    align-items:center;
    justify-content:center;
    width:100%;
    height:14px;
    min-width:0;
    padding:1px;
    color:#aab9c6;
    background:#1b2935;
    border:1px solid #344451;
    border-radius:3px;
    font-size:8px;
    font-weight:800;
    white-space:nowrap;
    overflow:hidden;
}

.rsi-low {
    color:var(--red);
    background:rgba(255,116,133,.14);
    border-color:#a75365;
}

.rsi-middle {
    color:var(--green);
    background:rgba(53,214,160,.14);
    border-color:#297b60;
}

.rsi-high {
    color:var(--yellow);
    background:rgba(232,197,110,.14);
    border-color:#8f7849;
}


/* 기존 RSI 돌파 강조 */

.rsi-break-high {
    background:rgba(255,215,0,.23);
    border-color:#ffd700;
}

.rsi-break-low {
    background:rgba(255,45,65,.23);
    border-color:#ff4055;
}


/* 일반 상승 다이버전스 */

.candle-item.card-bullish {
    background:#154936;
    border:1px solid #35d6a0;
    box-shadow:inset 0 0 0 1px rgba(53,214,160,.2);
}

.card-bullish .candle-label {
    color:#80ffd0;
}


/* 일반 하락 다이버전스 */

.candle-item.card-bearish {
    background:#502333;
    border:1px solid #ff7485;
    box-shadow:inset 0 0 0 1px rgba(255,116,133,.2);
}

.card-bearish .candle-label {
    color:#ffa6b1;
}


/* 히든 상승 다이버전스 */

.candle-item.card-hidden-bullish {
    background:#153c65;
    border:1px solid #60a5fa;
    box-shadow:inset 0 0 0 1px rgba(96,165,250,.2);
}

.card-hidden-bullish .candle-label {
    color:#a9d4ff;
}


/* 히든 하락 다이버전스 */

.candle-item.card-hidden-bearish {
    background:#503416;
    border:1px solid #ffab51;
    box-shadow:inset 0 0 0 1px rgba(255,171,81,.2);
}

.card-hidden-bearish .candle-label {
    color:#ffd09e;
}


/* 체크리스트 */

.checklist {
    background:#101b28;
    padding:5px;
    font-size:9px;
}

.check-item {
    display:flex;
    align-items:center;
    justify-content:space-between;
    gap:5px;
    padding:4px;
    margin-top:3px;
    background:var(--panel2);
    border:1px solid var(--line);
    border-radius:3px;
}


/* 손절률 선택 */

.common-buy-panel {
    display:grid;
    gap:4px;
    margin-top:5px;
    padding-top:5px;
    border-top:1px solid var(--line);
}

.stop-heading {
    display:flex;
    align-items:center;
    justify-content:space-between;
    color:#dce6ee;
    font-size:10px;
}

.stop-loss-selected {
    color:var(--yellow);
    font-size:9px;
    font-weight:900;
}

.stop-grid {
    display:grid;
    grid-template-columns:repeat(10,minmax(0,1fr));
    gap:3px;
}

.stop-loss-button {
    min-width:0;
    min-height:31px;
    padding:0;
    color:#d9e5ef;
    background:#253447;
    border:1px solid #3c4e62;
    border-radius:4px;
    font-size:12px;
}

.stop-loss-button.selected {
    color:#17130a;
    background:var(--yellow);
    border-color:#ffdf8a;
}

.common-buy-actions {
    display:grid;
    grid-template-columns:1fr 1fr;
    gap:4px;
}

.candle-buy-button {
    display:flex;
    align-items:center;
    justify-content:center;
    min-width:0;
    height:34px;
    padding:2px;
    border-radius:4px;
    color:white;
    font-size:11px;
    white-space:nowrap;
    overflow:hidden;
}

.market-buy,
.reserve-sent {
    background:#168653;
    border:1px solid var(--green);
}

.reserve-buy {
    background:#215da4;
    border:1px solid var(--blue);
}

.reserve-complete {
    color:#17130a;
    background:var(--yellow);
    border:1px solid #ffdf8a;
}

.reserve-complete:disabled,
.reserve-sent:disabled,
.reserve-error:disabled {
    opacity:1;
}

.reserve-error,
.cancel-button,
.delete-button {
    background:#8d3041;
    border:1px solid var(--red);
}

.buy-note {
    text-align:right;
    color:var(--muted);
    font-size:9px;
}


/* 시장가 및 예약매수 기록 */

.history-item {
    display:flex;
    align-items:center;
    justify-content:space-between;
    gap:5px;
    padding:6px;
    border-bottom:1px solid var(--line);
}

.history-item:last-child {
    border-bottom:0;
}

.history-info {
    flex:1;
    min-width:0;
}

.history-title {
    display:flex;
    align-items:center;
    flex-wrap:wrap;
    gap:3px 5px;
    color:#aab9c8;
    font-size:10px;
}

.history-title strong {
    color:var(--text);
    font-size:14px;
}

.history-time {
    font-size:9px;
    color:#aab8c4;
    margin-top:3px;
}

.source {
    padding:2px 4px;
    border-radius:3px;
    font-weight:900;
    font-size:8px;
}

.source.auto {
    color:#72e8b7;
    background:#174a39;
}

.source.manual {
    color:#a9c5e5;
    background:#263c52;
}

.history-actions {
    display:flex;
    align-items:center;
    gap:4px;
    flex:0 0 auto;
}

.history-status {
    padding:5px 4px;
    border:1px solid var(--line);
    border-radius:3px;
    font-size:9px;
    white-space:nowrap;
}

.delete-button {
    width:32px;
    height:26px;
    font-size:9px;
}

.cancel-button {
    width:60px;
    height:27px;
    font-size:9px;
}

.order-warning {
    margin-bottom:6px;
    padding:6px;
    background:#30291b;
    color:var(--yellow);
    border:1px solid #6d603b;
    border-radius:4px;
}

.dashboard-footer {
    display:flex;
    justify-content:center;
    flex-wrap:wrap;
    gap:4px 8px;
    padding:6px;
    color:var(--muted);
    font-size:9px;
    text-align:center;
}


/* PC */

@media (min-width:900px) {

    body {
        padding:10px;
    }

    .btc-price {
        font-size:25px;
    }

    .candle-item {
        height:128px;
    }

    .div-badge {
        font-size:10px;
    }

    .div-small {
        font-size:8px;
    }
}


/* 모바일 */

@media (max-width:600px) {

    body {
        padding:5px;
        font-size:10px;
    }

    section {
        margin-bottom:5px;
    }

    .dashboard-title {
        font-size:14px;
    }

    .dashboard-subtitle,
    small {
        font-size:8px;
    }

    .btc-panel,
    .auto-panel {
        padding:6px;
    }

    .btc-price {
        font-size:20px;
    }

    .btc-change {
        font-size:12px;
    }

    .auto-grid strong {
        font-size:14px;
    }

    .auto-control {
        min-height:32px;
        font-size:10px;
    }

    .panel-heading {
        min-height:28px;
        padding:4px 5px;
        font-size:11px;
    }

    .coin-head {
        min-height:32px;
        padding:4px 5px;
    }

    .coin-name {
        font-size:13px;
    }

    .coin-subline strong,
    .coin-subline .up,
    .coin-subline .down,
    .coin-subline .zero {
        font-size:11px;
    }

    .volume-grid > div {
        min-height:32px;
    }

    .volume-grid strong {
        font-size:11px;
    }

    .candle-section {
        padding:4px 3px;
    }

    .candle-list {
        gap:2px;
    }

    .candle-item {
        height:118px;
        grid-template-rows:
            28px 12px minmax(0,1fr) 13px 14px 12px;
        row-gap:2px;
        padding:3px 1px;
    }

    .alignment-small {
        font-size:6px;
    }

    .candle-visual {
        transform:scale(.75);
    }

    .rsi-value {
        font-size:7px;
    }

    .candle-change {
        font-size:8px;
    }

    .candle-volume {
        font-size:7px;
    }

    .div-badge {
        font-size:8px;
    }

    .div-small {
        font-size:7px;
        padding:1px 2px;
    }

    .div-detail-head,
    .div-detail-values {
        font-size:8px;
    }

    .stop-loss-button {
        min-height:30px;
        font-size:11px;
    }

    .history-item {
        padding:5px;
    }

    .history-status {
        font-size:8px;
    }
}


/* 소형 모바일 */

@media (max-width:380px) {

    body {
        padding:4px;
    }

    .dashboard-logo {
        display:none;
    }

    .dashboard-title {
        font-size:13px;
    }

    .btc-price {
        font-size:19px;
    }

    .coin-name {
        font-size:12px;
    }

    .volume-grid strong {
        font-size:10px;
    }

    .candle-item {
        height:115px;
        grid-template-rows:
            27px 12px minmax(0,1fr) 13px 13px 12px;
    }

    .candle-label {
        font-size:7px;
    }

    .candle-volume {
        font-size:6px;
    }

    .div-small {
        font-size:6px;
    }

    .stop-grid {
        gap:2px;
    }

    .coin-subline strong,
    .coin-subline .up,
    .coin-subline .down,
    .coin-subline .zero {
        font-size:10px;
    }

    .history-status {
        font-size:7px;
    }

    .history-time {
        font-size:8px;
    }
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
// 손절률 선택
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
            "처리 결과를 읽지 못했습니다. 매수 기록을 확인하세요."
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

            "RSI 다이버전스 자동매수를 시작하시겠습니까?\n\n" +

            "손절률: __AUTO_BUY_STOP_LOSS__%\n" +

            "RSI 기간: __RSI_PERIOD__\n" +

            "탐색 범위: __LOOKBACK__봉\n" +

            "좌측 __LEFT__봉 / 우측 __RIGHT__봉 확정\n\n" +

            "자동매수: __AUTO_DIV_TYPES__\n" +

            "일반 하락: 표시만\n" +

            "히든 하락: 표시만\n\n" +

            "RSI 수치 제한 없음\n" +

            "활성 SIGNAL 조건 동시 충족 필요\n" +

            "진행 중인 캔들 다이버전스 매수 금지\n" +

            "신규 확정 신호만 시장가 매수\n" +

            "최초 검색 기존 신호 매수 금지\n" +

            "TOP 신규 진입 기존 신호 매수 금지\n" +

            "동일 다이버전스 중복매수 금지\n" +

            "동일 캔들 중복매수 금지\n" +

            "동일 종목 기존 시장가 매수 기록 차단\n" +

            "거래대금 높은 종목 우선\n" +

            "유의종목 자동매수 제외\n" +

            "시장경보 자동매수 가능\n\n" +

            "ON 상태는 서버 재시작 후에도 유지됩니다.";

        if (!window.confirm(message)) {
            return;
        }
    }

    orderProcessing = true;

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

    } catch (error) {

        window.alert(
            error.message || "자동매수 설정 오류"
        );

    } finally {

        orderProcessing = false;

        window.location.reload();
    }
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

                    + "이후 신규 상승 다이버전스 확정 시 "

                    + "자동매수할 수 있습니다.";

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

        } catch (error) {

            window.alert(
                error.message
                || "대시보드 매수 기록을 확인하세요."
            );

        } finally {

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
    "__RSI_PERIOD__",
    str(RSI_PERIOD)
).replace(
    "__LOOKBACK__",
    str(DIVERGENCE_LOOKBACK)
).replace(
    "__LEFT__",
    str(DIVERGENCE_LEFT)
).replace(
    "__RIGHT__",
    str(DIVERGENCE_RIGHT)
).replace(
    "__AUTO_DIV_TYPES__",
    get_auto_buy_divergence_text()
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

                    · RSI DIV

                </div>

            </div>

        </div>

        <div class="dashboard-status">

            <span class="{status_css}">
                ● {status_text}
            </span>

            <small>
                {html.escape(latest_upbit_update_time)}
            </small>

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

    content = ""

    if USE_OKX == "Y":
        content += btc_html()

    if USE_UPBIT == "Y":

        content += auto_buy_panel()

        if not ORDER_DASHBOARD_PASSWORD:

            content += """
            <div class="order-warning">

                매수 기능 비활성화

                ORDER_DASHBOARD_PASSWORD 설정 필요

            </div>
            """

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

        {dashboard_header_html()}

        {content}

        <footer class="dashboard-footer">

            <span>
                KST · 60초 새로고침
            </span>

            <span>
                RSI 다이버전스 확정봉 기준
            </span>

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
        auto_buy_divergence_states.clear()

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
        "EMA 배열 | 정배열=%s | 역배열=%s | 최소=%s | 최대=%s",
        USE_EMA_BULLISH_ALIGNMENT,
        USE_EMA_BEARISH_ALIGNMENT,
        ALIGNMENT_SIGNAL_MIN_CANDLES,
        ALIGNMENT_SIGNAL_MAX_CANDLES
    )

    log.info("EMA 크로스 SIGNAL 및 자동매수 조건 제거")

    log.info("EMA 정배열 및 역배열 카운팅 유지")

    log.info(
        "RSI | 기간=%s",
        RSI_PERIOD
    )

    log.info(
        "RSI 다이버전스 | 탐색=%s봉 | 좌측=%s봉 | 우측=%s봉",
        DIVERGENCE_LOOKBACK,
        DIVERGENCE_LEFT,
        DIVERGENCE_RIGHT
    )

    log.info(
        "다이버전스 표시 | 일반상승=%s | 일반하락=%s | "
        "히든상승=%s | 히든하락=%s",
        USE_BULLISH_DIVERGENCE,
        USE_BEARISH_DIVERGENCE,
        USE_HIDDEN_BULLISH_DIVERGENCE,
        USE_HIDDEN_BEARISH_DIVERGENCE
    )

    log.info(
        "다이버전스 SIGNAL | 최근 확정봉 %s개",
        DIVERGENCE_SIGNAL_CANDLES
    )

    log.info("다이버전스 | RSI 수치 제한 없음")

    log.info("다이버전스 | 진행 중인 캔들 제외")

    log.info("다이버전스 | 캔들 고가 및 저가 피벗 기준")

    log.info("다이버전스 | 직전 동일 유형 피벗 비교")

    log.info("일반 상승 | 가격 저점 하락 + RSI 상승")

    log.info("일반 하락 | 가격 고점 상승 + RSI 하락")

    log.info("히든 상승 | 가격 저점 상승 + RSI 하락")

    log.info("히든 하락 | 가격 고점 하락 + RSI 상승")

    log.info("일반 상승 녹색 표시")

    log.info("일반 하락 빨간색 표시")

    log.info("히든 상승 파란색 표시")

    log.info("히든 하락 주황색 표시")

    log.info(
        "당일 변동률 필터 | 사용=%s | 기준=%s%%",
        USE_SIGNAL_DAILY_CHANGE,
        DAILY_CHANGE_MIN
    )

    log.info(
        "캔들 조회=%s개 | 화면 표시=%s개",
        CANDLE_HISTORY_COUNT,
        DISPLAY_CANDLE_COUNT
    )

    log.info("일봉 기준 KST 09시")

    log.info("4시간봉 기준 KST 09, 13, 17, 21, 01, 05시")

    log.info("거래대금 24H / -1일 / -2일")

    log.info("SIGNAL 업비트 24시간 거래대금 순")

    log.info("BTC 거래대금 단위 USDT")

    log.info("업비트 유의종목 및 시장경보 표시")

    log.info(
        "매수 웹훅 | 사용=%s | volume=%s",
        USE_BUY_WEBHOOK,
        BUY_VOLUME
    )

    log.info(
        "예약매수 확인 주기=%s초 | 마감 지연=%s초",
        RESERVATION_CHECK_SECONDS,
        RESERVATION_CLOSE_DELAY
    )

    log.info("수동 매수 손절률 1~10%% 직접 선택")

    log.info("수동 시장가 매수 즉시 웹훅 전송")

    log.info("수동 예약매수 캔들 마감 후 전송")

    log.info("기존 예약매수 종가 변동률 방식 호환")

    log.info("예약매수 및 시장가 매수 기록 유지")

    log.info("매수 기록 개별 삭제 가능")

    log.info("삭제한 기록 재시작 후에도 화면 제외")

    log.info("매수완료 기준 웹훅 전송 시도 완료")

    log.info("실제 거래소 체결 여부 별도 확인 필요")

    log.info("웹훅 자동 재전송 없음")

    log.info(
        "자동 시장가 매수 | 상태=%s | 손절률=%s%%",
        "ON" if auto_info["enabled"] else "OFF",
        AUTO_BUY_STOP_LOSS
    )

    log.info(
        "자동매수 다이버전스 | %s",
        get_auto_buy_divergence_text()
    )

    log.info("자동매수 일반 상승 다이버전스 신규 확정")

    log.info("자동매수 히든 상승 다이버전스 신규 확정")

    log.info("자동매수 일반 하락 및 히든 하락 제외")

    log.info("자동매수 기존 SIGNAL 활성 조건 동시 충족")

    log.info("자동매수 최초 검색 기존 신호 매수 금지")

    log.info("자동매수 TOP 신규 진입 기존 신호 매수 금지")

    log.info("자동매수 동일 다이버전스 중복 방지")

    log.info("자동매수 동일 캔들 중복 방지")

    log.info("자동매수 동일 종목 기존 매수 기록 검사")

    log.info("자동매수 수동 및 자동 시장가 매수 기록 공통 검사")

    log.info("자동매수 삭제된 매수 기록 종목별 검사 제외")

    log.info("자동매수 기록 삭제 후 신규 다이버전스 매수 허용")

    log.info("자동매수 기록 삭제 후에도 기존 신호 재매수 금지")

    log.info("자동매수 동시 발생 시 거래대금 높은 순서")

    log.info("자동매수 ON/OFF DB 저장")

    log.info("자동매수 재시작 및 ON 전환 후 최초 감시 초기화")

    log.info("자동매수 유의종목 제외")

    log.info("자동매수 시장경보 허용")

    log.info("자동매수 유의 여부 확인 실패 시 차단")

    log.info("자동매수 실제 보유자산이 아닌 매수 DB 기록 기준")

    log.info("대시보드 모바일 컴팩트 디자인 적용")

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
