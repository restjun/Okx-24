from fastapi import FastAPI
from fastapi.responses import HTMLResponse

import requests
import threading
import time
import logging
import schedule
import uvicorn
import pandas as pd
import warnings
import html

from datetime import datetime, timedelta
from zoneinfo import ZoneInfo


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
RSI_RANGE_MAX = 100

RSI_CHECK_CANDLES = 14


# =========================================================
# EMA 설정
# =========================================================

EMA_FAST_PERIOD = 1
EMA_MIDDLE_PERIOD = 5
EMA_SLOW_PERIOD = 50
EMA_LONG_PERIOD = 200

USE_EMA_5 = "Y"
USE_EMA_10 = "Y"
USE_EMA_20 = "N"
USE_EMA_50 = "N"

USE_EMA_BULLISH_ALIGNMENT = "Y"
USE_EMA_BEARISH_ALIGNMENT = "N"


# =========================================================
# EMA 정배열 / 역배열 카운팅
# =========================================================

ALIGNMENT_SIGNAL_MAX_CANDLES = 200


# =========================================================
# EMA 크로스 복수 설정
# =========================================================

EMA_CROSS_FAST_PERIODS = [1]
EMA_CROSS_SLOW_PERIODS = [5]

DISPLAY_CANDLE_COUNT = 3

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

USE_SIGNAL_EMA_ALIGNMENT_COUNT_CHECKLIST = "N"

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
            df = candle_cache.setdefault(key, df.copy(deep=True))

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

    return [tf for tf, use in settings if use == "Y"]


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
        conditions.append(" > ".join(enabled) + " 정배열")

    if USE_EMA_BEARISH_ALIGNMENT == "Y":
        conditions.append(" < ".join(enabled) + " 역배열")

    return " 또는 ".join(conditions) or "EMA 배열 조건 사용 안 함"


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
        (now - anchor).total_seconds() // (minutes * 60)
    )

    return anchor + timedelta(minutes=count * minutes)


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

            if not hasattr(r, "status_code") or r.status_code == 200:
                return r

            if r.status_code == 429:
                time.sleep(min(RATE_LIMIT_WAIT * (n + 1), 60))

            elif r.status_code >= 500:
                time.sleep(min(2 * (n + 1), 30))

            else:
                return r

        except Exception as e:
            log.warning("API 오류 %s/%s: %s", n + 1, MAX_RETRIES, e)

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
            {"markets": ",".join(markets[i:i + 100])}
        )

        if not isinstance(data, list):
            continue

        for x in data:
            try:
                market = x["market"]

                result.append({
                    "market": market,
                    "current_price": float(x["trade_price"]),
                    "volume_24h": float(x["acc_trade_price_24h"]),
                    "market_status": get_upbit_market_status(
                        market_map.get(market, {})
                    )
                })

            except Exception:
                pass

    latest_upbit_markets = [x["market"] for x in result]

    return result


# =========================================================
# 업비트 분봉 / 일봉 공통 조회
# =========================================================

def get_upbit_candles(market, timeframe, count=CANDLE_HISTORY_COUNT):
    if timeframe == "1d":
        endpoint = "https://api.upbit.com/v1/candles/days"

    elif timeframe in TIMEFRAME_MINUTES:
        unit = TIMEFRAME_MINUTES[timeframe]
        endpoint = f"https://api.upbit.com/v1/candles/minutes/{unit}"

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
            x["candle_date_time_utc"] for x in data
        ) + "Z"

        if next_to == to:
            break

        to = next_to

    return sort_dataframe(pd.DataFrame(rows), count)


def get_upbit_minute_candles(market, unit, count=CANDLE_HISTORY_COUNT):
    timeframe = {
        15: "15m",
        60: "1h",
        240: "4h"
    }.get(unit)

    return get_upbit_candles(market, timeframe, count)


def get_upbit_daily_candles(market, count=CANDLE_HISTORY_COUNT):
    return get_upbit_candles(market, "1d", count)


def get_daily_dataframe(market):
    return get_cached_dataframe(
        market,
        "1d",
        lambda: get_upbit_candles(market, "1d")
    )


# =========================================================
# 거래대금 계산 공통 함수
# =========================================================

def calculate_volume_periods(df, strict=False):
    result = empty_volume()

    if df is None or df.empty:
        return result

    df = sort_dataframe(df)

    df["datetime"] = pd.to_datetime(df["datetime"])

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

        start = current_hour - timedelta(hours=start_hours)
        end = current_hour - timedelta(hours=end_hours)

        selected = df[
            (df["datetime"] >= start)
            & (df["datetime"] < end)
        ]

        if selected.empty:
            continue

        if strict:
            if len(selected) != 24 or selected["trade_value"].isna().any():
                log.warning("거래대금 데이터 부족: %s", key)
                continue

        result[key] = float(
            selected["trade_value"].fillna(0).sum()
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

def update_current_candle(df, current_start, price):
    if df is None or df.empty or price is None:
        return df

    if df.iloc[-1]["datetime"] != current_start:
        return df

    idx = df.index[-1]
    price = float(price)

    df.loc[idx, "close"] = price
    df.loc[idx, "high"] = max(float(df.loc[idx, "high"]), price)
    df.loc[idx, "low"] = min(float(df.loc[idx, "low"]), price)

    return df


# =========================================================
# RSI / EMA 계산
# =========================================================

def calculate_rsi(close_series, period=14):
    if close_series is None:
        return pd.Series(dtype=float)

    close = pd.to_numeric(close_series, errors="coerce")

    if len(close) <= period:
        return pd.Series(float("nan"), index=close.index)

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

    rsi = 100 - 100 / (1 + avg_gain / avg_loss)

    rsi = rsi.mask((avg_loss == 0) & (avg_gain > 0), 100)
    rsi = rsi.mask((avg_loss == 0) & (avg_gain == 0), 50)
    rsi = rsi.mask((avg_gain == 0) & (avg_loss > 0), 0)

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
# EMA 정배열 / 역배열 판정
# =========================================================

def get_alignment_direction(values):
    if not values or len(values) < 2:
        return None

    values = [number(v) for v in values]

    if any(v is None for v in values):
        return None

    if all(a > b for a, b in zip(values, values[1:])):
        return "bullish"

    if all(a < b for a, b in zip(values, values[1:])):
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
            series.iloc[i] for series in enabled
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

            above = bool(fast_ema.iloc[i] > slow_ema.iloc[i])
            below = bool(fast_ema.iloc[i] < slow_ema.iloc[i])

            suffix = f"{fast}_{slow}"

            candle.update({
                f"ema_golden_cross_{suffix}": g,
                f"ema_death_cross_{suffix}": d,

                f"ema_golden_cross_progress_{suffix}": above and not g,
                f"ema_death_cross_progress_{suffix}": below and not d,

                f"ema_bullish_alignment_{suffix}": above
            })

    return periods


# =========================================================
# 개별 캔들 모양
# =========================================================

BULLISH_HIGHLIGHT_PATTERNS = ["장대양봉"]
BEARISH_HIGHLIGHT_PATTERNS = ["장대음봉", "음수도지"]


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
        patterns.append("양수도지" if c >= o else "음수도지")

    if h >= max(o, c) and l <= min(o, c):
        effective_body = max(body, candle_range * 0.01)

        upper = h - max(o, c)
        lower = min(o, c) - l

        if lower >= effective_body * 2 and upper <= effective_body:
            patterns.append("망치형")

        elif upper >= effective_body * 2 and lower <= effective_body:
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

def build_timeframe_periods(df, timeframe, current_price=None):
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
            "end": start + timedelta(minutes=minutes),
            "active": active,
            "label": start.strftime("%m/%d %H:%M"),
            "open": o,
            "high": h,
            "low": l,
            "close": c,
            "change": (c - o) / o * 100 if o else None,
            "trade_value": number(row.get("trade_value"))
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
        get_candle_start(datetime.now(KST), timeframe),
        price
    )

    periods = build_timeframe_periods(df, timeframe, price)

    if not periods:
        return result

    close = df["close"]

    ema_periods = {
        period for _, period, _ in get_ema_settings()
    }

    for fast, slow in get_ema_pairs():
        ema_periods.update((fast, slow))

    # 동일 EMA는 한 번만 계산
    ema_map = {
        period: calculate_ema(close, period)
        for period in ema_periods
    }

    rsi = calculate_rsi(close, RSI_PERIOD)

    for i, candle in enumerate(periods):
        candle["rsi"] = number(rsi.iloc[i])

        candle["patterns"] = get_candle_patterns(
            periods[i - 1] if i else None,
            candle
        )

    apply_ema_alignment_counters(periods, ema_map)
    apply_ema_cross_signals(periods, ema_map)

    latest = periods[-1]
    previous = periods[-2] if len(periods) >= 2 else None

    recent = periods[-DISPLAY_CANDLE_COUNT:]

    enabled_values = []

    for key, period, use in get_ema_settings():
        result[key] = number(ema_map[period].iloc[-1])

        if use == "Y":
            enabled_values.append(result[key])

    current_bullish = latest["close"] > latest["open"]

    previous_bullish = bool(
        previous and previous["close"] > previous["open"]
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
        "rsi_values": [x["rsi"] for x in recent],

        "rsi_range_pass": (
            latest["rsi"] is not None
            and RSI_RANGE_MIN <= latest["rsi"] <= RSI_RANGE_MAX
        ),

        "ema_alignment": check_ema_alignment_values(
            enabled_values
        ),

        "current_pattern": latest["patterns"],

        "previous_pattern": (
            previous["patterns"] if previous else []
        ),

        "current_signal": current_bullish,
        "previous_signal": previous_bullish,
        "pattern_signal": current_bullish or previous_bullish,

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

def get_timeframe_dataframe(market, timeframe, price=None):
    df = get_cached_dataframe(
        market,
        timeframe,
        lambda: get_upbit_candles(market, timeframe)
    )

    return update_current_candle(
        df,
        get_candle_start(datetime.now(KST), timeframe),
        price
    )


def analyze_signal_candles(market, price, timeframe):
    df = get_timeframe_dataframe(market, timeframe, price)

    return analyze_candles(df, timeframe, price)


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

    periods = build_timeframe_periods(df, "1d", price)[-6:]

    if not periods:
        return result

    result["periods"] = periods
    result["change"] = periods[-1]["change"]

    try:
        result.update(
            calculate_volume_from_1h_candles(market)
        )
    except Exception as e:
        log.warning("%s 거래대금 오류: %s", market, e)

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
            f"최신 RSI {RSI_RANGE_MIN}~{RSI_RANGE_MAX}",
            USE_SIGNAL_RSI_RANGE
        ),
        (
            "ema_alignment",
            get_ema_condition_text(),
            USE_SIGNAL_EMA_ALIGNMENT
        ),
        (
            "ema_alignment_count",
            f"EMA 배열 카운팅 1~{ALIGNMENT_SIGNAL_MAX_CANDLES}",
            USE_SIGNAL_EMA_ALIGNMENT
        ),
        (
            "ema_bullish_candle",
            f"최근 {DISPLAY_CANDLE_COUNT}개 봉 중 "
            f"골든/데드크로스 실제 발생 1회 이상 ({combinations})",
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

def get_signal_condition_checks(row, analysis=None):
    if analysis is None:
        analysis = row

    daily = number(row.get("daily_change"))
    volume = number(row.get("volume_24h"))
    previous_volume = number(row.get("volume_prev_day"))

    rsi_values = analysis.get("rsi_values") or []
    rsi = number(rsi_values[-1]) if rsi_values else None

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
        alignment = check_ema_alignment_values(enabled_emas)

    direction = analysis.get("ema_alignment_direction")

    count = analysis.get("ema_alignment_count", 0) or 0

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
            if daily is not None else None
        ),

        "volume_compare": (
            volume > previous_volume
            if volume is not None and previous_volume is not None
            else None
        ),

        "rsi_range": (
            RSI_RANGE_MIN <= rsi <= RSI_RANGE_MAX
            if rsi is not None else None
        ),

        "ema_alignment": alignment,

        "ema_alignment_count": bool(
            direction_enabled
            and 1 <= count <= ALIGNMENT_SIGNAL_MAX_CANDLES
        )
    }

    candles = analysis.get("last_three_patterns") or []

    cross_results = []

    for fast, slow in get_ema_pairs():
        key = f"ema_cross_{fast}_{slow}"

        checks[key] = (
            any(
                candle.get(f"ema_golden_cross_{fast}_{slow}") is True
                or candle.get(f"ema_death_cross_{fast}_{slow}") is True
                for candle in candles
            )
            if candles else None
        )

        cross_results.append(checks[key])

    checks["ema_bullish_candle"] = (
        any(v is True for v in cross_results)
        if candles else None
    )

    return checks


def evaluate_row_signal(row):
    keys = get_signal_condition_keys()

    passed_timeframes = []
    timeframe_checks = {}

    for timeframe in get_active_timeframes():
        analysis = row.get("timeframe_analyses", {}).get(timeframe)

        if not analysis:
            timeframe_checks[timeframe] = {}
            continue

        checks = get_signal_condition_checks(row, analysis)

        timeframe_checks[timeframe] = checks

        if keys and all(checks.get(key) is True for key in keys):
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

    for rank, item in enumerate(markets[:TOP_N], 1):
        market = item["market"]
        price = item["current_price"]

        try:
            daily = analyze_daily_change(market, price)

        except Exception as e:
            log.warning("%s 일봉 오류: %s", market, e)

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
                log.warning("%s %s 분석 오류: %s", market, timeframe, e)

                analyses[timeframe] = empty_analysis(timeframe)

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

        rows.append(evaluate_row_signal(row))

    latest_upbit_data = rows
    latest_upbit_daily_data = rows

    latest_upbit_update_time = kst()
    latest_upbit_daily_update_time = latest_upbit_update_time

    latest_signal_data = sorted(
        [row for row in rows if row["signal_pass"]],
        key=lambda x: x["volume_24h"],
        reverse=True
    )

    for rank, row in enumerate(latest_signal_data, 1):
        row["signal_rank"] = rank

    log.info(
        "UPBIT | TOP%s | 시간봉=%s | SIGNAL=%s",
        TOP_N,
        ",".join(active_timeframes),
        len(latest_signal_data)
    )


# =========================================================
# OKX 캔들 조회
# =========================================================

def okx_candles(bar, limit=300, history=False, after=None):
    endpoint = (
        "history-candles" if history else "candles"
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

    if not isinstance(data, dict) or data.get("code") != "0":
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
                    number(x[7]) if len(x) > 7 else None
                )
            })

        except Exception:
            pass

    return sort_dataframe(pd.DataFrame(rows))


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
            return float(data["data"][0]["last"])
    except Exception:
        pass

    return None


# =========================================================
# OKX 캔들 KST 시간봉 변환
# =========================================================

def resample_okx_to_kst_timeframe(df, timeframe):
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
        origin=pd.Timestamp("1970-01-01 09:00:00", tz=KST)
    ).agg({
        "open": "first",
        "high": "max",
        "low": "min",
        "close": "last",
        "trade_value": "sum"
    })

    return result.dropna(
        subset=["open", "high", "low", "close"]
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
        pd.concat(chunks, ignore_index=True)
    )

    return resample_okx_to_kst_timeframe(raw, timeframe)


# =========================================================
# BTC 당일 변동률
# =========================================================

def calculate_btc_daily_change(price, daily_df=None):
    if price is None:
        return None

    if daily_df is None:
        daily_df = get_okx_btc_timeframe("1d")

    if daily_df.empty:
        return None

    start = get_candle_start(datetime.now(KST), "1d")

    matched = daily_df[daily_df["datetime"] == start]

    if matched.empty:
        return None

    daily_open = float(matched.iloc[-1]["open"])

    if daily_open <= 0:
        return None

    return (price - daily_open) / daily_open * 100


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

            latest_btc_timeframe_data[timeframe] = analyze_candles(
                df,
                timeframe,
                price
            )

        except Exception as e:
            log.warning("BTC %s 분석 오류: %s", timeframe, e)

            latest_btc_timeframe_data[timeframe] = empty_analysis(
                timeframe
            )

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
            update_okx_btc()

        if USE_UPBIT == "Y":
            update_upbit()

    except Exception as e:
        log.exception("업데이트 오류: %s", e)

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


# =========================================================
# EMA 배열 배지
# =========================================================

def alignment_badge(row, candle=False):
    if not candle and USE_SIGNAL_EMA_ALIGNMENT != "Y":
        return ""

    direction = row.get("ema_alignment_direction")

    try:
        count = int(row.get("ema_alignment_count", 0))
    except (TypeError, ValueError):
        return ""

    if direction not in ("bullish", "bearish"):
        return ""

    if not 1 <= count <= ALIGNMENT_SIGNAL_MAX_CANDLES:
        return ""

    label = "정배열" if direction == "bullish" else "역배열"

    css = (
        f"candle-alignment-count candle-alignment-{direction}"
        if candle
        else f"ema-alignment-badge ema-{direction}-badge"
    )

    return (
        f'<span class="{css}">'
        f'{label} {count}/{ALIGNMENT_SIGNAL_MAX_CANDLES}'
        '</span>'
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
            '<span class="coin-sub-divider">|</span>'
            '<span class="coin-sub-status">'
            + "".join(statuses)
            + '</span>'
        )

    return f"""
    <div class="coin-subline">
        <span class="coin-sub-price">
            현재가 <strong>{fmt_price(row.get("current_price"))}</strong>
        </span>
        <span class="coin-sub-divider">|</span>
        <span class="coin-sub-change">
            변동률 <strong>{fmt_change(row.get("daily_change"))}</strong>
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
        "bullish" if c > o else
        "bearish" if c < o else
        "neutral"
    )

    candle_range = h - l

    if candle_range == 0:
        top = 12
        height = 3

    else:
        top = (h - max(o, c)) / candle_range * 27
        height = abs(c - o) / candle_range * 27

    top = max(0, min(27, top))
    height = max(1, min(27 - top, height))

    return f"""
    <div class="candle-pattern-visual actual-candle">
        <div class="mini-candle {direction}">
            <span class="wick"></span>
            <span class="body"
                  style="top:{top:.2f}px;height:{height:.2f}px;">
            </span>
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

    return f'<div class="candle-change candle-change-{css}">{text}</div>'


def rsi_html(v):
    v = number(v)

    if v is None:
        return '<div class="rsi-value rsi-unavailable">RSI -</div>'

    css = "low" if v <= 50 else "middle" if v < 70 else "high"

    return f'<div class="rsi-value rsi-{css}">RSI {v:.1f}</div>'


def candle_trade_value_html(v, currency="원"):
    text = "-" if number(v) is None else f"{fmt_vol(v)} {currency}"

    return f'<div class="candle-trade-value">{text}</div>'


# =========================================================
# 캔들별 매수 버튼 HTML
# =========================================================

def candle_buy_buttons_html():
    return """
    <div class="candle-buy-buttons">

        <div class="candle-buy-first-row">

            <button type="button"
                    class="candle-buy-button market-buy-button"
                    title="주문 기능 미연결"
                    disabled>
                시장가 매수
            </button>

        </div>

        <div class="candle-buy-second-row">

            <button type="button"
                    class="candle-buy-button reserve-buy-button"
                    title="주문 기능 미연결"
                    disabled>
                예약매수
            </button>

            <button type="button"
                    class="candle-buy-button reserve-cancel-button"
                    title="주문 기능 미연결"
                    disabled>
                예약취소
            </button>

        </div>

    </div>
    """


# =========================================================
# 최근 캔들 표시
# =========================================================

def last_three_pattern_html(
    row,
    trade_currency="원",
    show_buy_buttons=False
):
    candles = (
        row.get("last_three_patterns") or []
    )[-DISPLAY_CANDLE_COUNT:]

    boxes = []

    for i, candle in enumerate(candles):
        parts = (candle.get("label") or "-").split(" ", 1)

        date = html.escape(parts[0])
        clock = html.escape(parts[1]) if len(parts) > 1 else ""

        live = (
            '<span class="candle-live">진행</span>'
            if i == len(candles) - 1 and candle.get("active")
            else ""
        )

        classes = []

        for kind in ("golden", "death"):
            if any(
                candle.get(f"ema_{kind}_cross_{fast}_{slow}") is True
                for fast, slow in get_ema_pairs()
            ):
                classes.append(f"ema-{kind}-cross-card")

        if show_buy_buttons:
            classes.append("candle-with-buy-buttons")

        card_class = " ".join(classes)

        buy_buttons = (
            candle_buy_buttons_html()
            if show_buy_buttons
            else ""
        )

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

            {buy_buttons}

        </div>
        """)

    count = max(1, len(candles))

    return (
        f'<div class="three-candle-list" '
        f'style="grid-template-columns:repeat({count},minmax(0,1fr));">'
        + "".join(boxes)
        + '</div>'
    )


# =========================================================
# SIGNAL 체크리스트
# =========================================================

def pass_badge(passed, prefix=""):
    css = "pass" if passed else "fail"
    text = "통과" if passed else "미통과"

    return f'<span class="timeframe-{css}">{prefix}SIGNAL {text}</span>'


def signal_checklist_html(row, timeframe, analysis):
    if SHOW_SIGNAL_CHECKLIST != "Y":
        return ""

    checks = get_signal_condition_checks(row, analysis)

    conditions = get_signal_conditions()

    condition_map = {
        key: (label, use)
        for key, label, use in conditions
    }

    items = []

    for key in ("daily_change", "rsi_range", "volume_compare"):
        label, use = condition_map[key]

        if use == "Y":
            items.append((key, label))

    if any(use == "Y" for _, _, use in get_ema_settings()):
        if USE_SIGNAL_EMA_ALIGNMENT == "Y":
            items.append((
                "ema_alignment",
                get_ema_condition_text()
            ))

            if USE_SIGNAL_EMA_ALIGNMENT_COUNT_CHECKLIST == "Y":
                items.append((
                    "ema_alignment_count",
                    f"EMA 배열 카운팅 1~{ALIGNMENT_SIGNAL_MAX_CANDLES}"
                ))

    if USE_SIGNAL_EMA_BEARISH_BULLISH == "Y":
        for fast, slow in get_ema_pairs():
            items.append((
                f"ema_cross_{fast}_{slow}",
                f"최근 {DISPLAY_CANDLE_COUNT}개 봉 "
                f"EMA{fast} ↔ EMA{slow} 골든/데드크로스 발생"
            ))

    if not items:
        return ""

    boxes = []

    for key, label in items:
        value = checks.get(key)

        if value is True:
            symbol, css, text = "✓", "check-pass", "통과"

        elif value is False:
            symbol, css, text = "✕", "check-fail", "미통과"

        else:
            symbol, css, text = "-", "check-unknown", "확인불가"

        boxes.append(f"""
        <div class="checklist-item">
            <span class="checklist-symbol {css}">{symbol}</span>
            <span class="checklist-label">{html.escape(label)}</span>
            <span class="checklist-status {css}">{text}</span>
        </div>
        """)

    passed = timeframe in row.get("signal_timeframes", [])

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

    return f'<div class="{css}">{"".join(boxes)}</div>'


# =========================================================
# 시간봉별 캔들 섹션
# =========================================================

def timeframe_candle_section(row, timeframe, analysis):
    label = get_timeframe_label(timeframe)

    passed = timeframe in row.get("signal_timeframes", [])

    return f"""
    <div class="timeframe-analysis">

        <div class="timeframe-analysis-heading">
            <strong>{label}</strong>
            {pass_badge(passed)}
            {alignment_badge(analysis)}
        </div>

        {signal_checklist_html(row, timeframe, analysis)}

        <div class="three-candle-section">
            <div class="three-candle-heading">
                최근 {DISPLAY_CANDLE_COUNT}개 봉 · {label} · RSI({RSI_PERIOD})
            </div>

            {last_three_pattern_html(
                analysis,
                show_buy_buttons=True
            )}
        </div>

    </div>
    """


# =========================================================
# BTC HTML
# =========================================================

def btc_html():
    sections = []

    active = get_active_timeframes()

    for timeframe in active:
        analysis = latest_btc_timeframe_data.get(timeframe)

        if not analysis:
            continue

        sections.append(f"""
        <div class="btc-candle-section">
            <div class="btc-candle-heading">
                BTC 최근 {DISPLAY_CANDLE_COUNT}개 봉 ·
                {get_timeframe_label(timeframe)} · RSI({RSI_PERIOD})
                {alignment_badge(analysis)}
            </div>

            {last_three_pattern_html(analysis, "💲")}
        </div>
        """)

    if not active:
        sections.append(
            '<div class="signal-empty">'
            'BTC 표시 시간봉이 설정되지 않았습니다.'
            '</div>'
        )

    return f"""
    <section class="btc-panel">

        <div class="btc-top">
            <div class="btc-label">
                <span class="status-dot"></span>
                BTCUSDT
                <span class="market-tag">OKX</span>
            </div>
            <span class="update-time">KST 기준 · {kst()}</span>
        </div>

        <div class="btc-main">
            <div class="btc-price">{fmt_price(latest_btc_okx_price)}</div>
            <div class="btc-change">{fmt_change(latest_btc_daily_change)}</div>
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
# SIGNAL / TOP 공통 카드
# =========================================================

def coin_card(row, signal=False):
    timeframes = (
        row.get("signal_timeframes", [])
        if signal else get_active_timeframes()
    )

    sections = []

    for timeframe in timeframes:
        analysis = row.get("timeframe_analyses", {}).get(timeframe)

        if analysis:
            sections.append(
                timeframe_candle_section(row, timeframe, analysis)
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

    rank = row.get("volume_rank" if signal else "rank", "-")

    return f"""
    <{tag} class="{card_css}">

        <div class="{head_css}">
            <div class="{identity_css}">

                <span class="{rank_css}">#{rank}</span>

                <div class="coin-name-block">
                    <b class="signal-coin-name">{html.escape(row["name"])}</b>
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

def signal_section():
    active = get_active_timeframes()

    conditions = [
        label
        for _, label, use in get_signal_conditions()
        if use == "Y"
    ]

    if not active:
        body = (
            '<div class="signal-empty">'
            'SIGNAL 시간봉 설정이 없습니다. '
            '상단의 USE_TIMEFRAME 설정에서 하나 이상 Y로 변경하세요.'
            '</div>'
        )

    elif not conditions:
        body = (
            '<div class="signal-empty">'
            '활성화된 SIGNAL 조건이 없습니다. '
            'SIGNAL 조건 설정에서 하나 이상 Y로 변경하세요.'
            '</div>'
        )

    elif not latest_signal_data:
        body = (
            '<div class="signal-empty">'
            '현재 SIGNAL 조건에 해당하는 종목 없음'
            '</div>'
        )

    else:
        body = "".join(
            coin_card(row, signal=True)
            for row in latest_signal_data
        )

    timeframe_text = ", ".join(
        get_timeframe_label(x) for x in active
    )

    if conditions:
        texts = [
            "시간봉별 활성 조건을 모두 통과하면 해당 시간봉 통과",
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
                <span class="heading-count">{len(latest_signal_data)}</span>
            </div>

            <span class="update-time">{timeframe_text} · {kst()}</span>

        </div>

        <div class="signal-condition">{condition_html}</div>

        <div class="signal-list">{body}</div>

    </section>
    """


# =========================================================
# TOP 영역
# =========================================================

def ranking_section():
    if latest_upbit_data:
        cards = "".join(
            coin_card(row) for row in latest_upbit_data
        )

    else:
        cards = (
            '<div class="signal-empty">'
            f'현재 거래대금 TOP{TOP_N} 데이터 없음'
            '</div>'
        )

    return f"""
    <section class="ranking-panel">

        <div class="panel-heading">

            <div class="heading-title">
                <span class="heading-mark"
                      style="background:#e8c56e"></span>
                RANKING
                <span>TOP{TOP_N}</span>
            </div>

            <span class="update-time">업비트 거래대금 순</span>

        </div>

        {cards}

    </section>
    """


# =========================================================
# CSS
# =========================================================

CSS = """
:root {
    color-scheme:dark;
    --bg:#080d13;
    --panel:#101820;
    --panel2:#131e28;
    --panel3:#0d151d;
    --line:#263542;
    --line-soft:#1d2a35;
    --text:#e5edf4;
    --muted:#8495a5;
    --green:#38d996;
    --green-soft:rgba(56,217,150,.10);
    --red:#ff6575;
    --red-soft:rgba(255,101,117,.10);
    --yellow:#e8c56e;
    --fs-main:17px;
    --fs-section:13px;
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
    padding:12px;
    background:var(--bg);
    color:var(--text);
    font-family:-apple-system,BlinkMacSystemFont,
    "Noto Sans KR","Malgun Gothic",Arial,sans-serif;
    font-size:var(--fs-content);
    line-height:1.4;
    letter-spacing:-.2px;
}

h1 {
    margin:2px 0 11px;
    padding:0 2px 10px;
    font-size:var(--fs-main);
    font-weight:900;
    letter-spacing:-.5px;
    color:#f2f6fa;
    border-bottom:1px solid var(--line);
}

section {margin-bottom:11px;}

.up {color:var(--green)!important;font-weight:800;}
.down {color:var(--red)!important;font-weight:800;}
.zero {color:#8795a2;font-weight:700;}


/* 실제 OHLC 캔들 */

.pattern-box,.candle-display-row,.candle-pattern-visual {
    display:flex;
    align-items:center;
    justify-content:center;
}

.pattern-box {min-width:0;flex:1 1 auto;}

.candle-display-row {
    width:100%;
    height:100%;
    min-width:0;
    min-height:0;
    gap:3px;
}

.candle-pattern-visual {
    width:36px;
    min-width:36px;
    height:28px;
    position:relative;
}

.mini-candle {
    width:10px;
    height:27px;
    display:block;
    position:relative;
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


/* RSI */

.rsi-value {
    width:100%;
    height:18px;
    min-height:18px;
    display:flex;
    align-items:center;
    justify-content:center;
    padding:1px 2px;
    color:#aab9c6;
    background:#1b2935;
    border:1px solid #344451;
    border-radius:4px;
    font-size:9px;
    font-weight:800;
    line-height:1;
    white-space:nowrap;
}

.rsi-value.rsi-low {
    color:#ff6575;
    background:rgba(255,101,117,.16);
    border-color:#ff6575;
}

.rsi-value.rsi-middle {
    color:#38d996;
    background:rgba(56,217,150,.16);
    border-color:#38d996;
}

.rsi-value.rsi-high {
    color:#e8c56e;
    background:rgba(232,197,110,.16);
    border-color:#e8c56e;
}

.rsi-value.rsi-unavailable {
    color:#71808c;
    background:#141e27;
    border-color:#26343f;
}


/* 캔들별 거래대금 및 변동률 */

.candle-change,.candle-trade-value {
    width:100%;
    display:flex;
    align-items:center;
    justify-content:center;
    font-weight:900;
    line-height:1;
    white-space:nowrap;
    overflow:hidden;
}

.candle-change {
    height:17px;
    min-height:17px;
    font-size:9px;
}

.candle-trade-value {
    height:15px;
    min-height:15px;
    color:var(--yellow);
    font-size:8px;
}

.candle-change-up {color:var(--green);}
.candle-change-down {color:var(--red);}
.candle-change-zero {color:#aab9c6;}
.candle-change-none {color:#71808c;}


/* 캔들 카드 */

.three-candle-section {
    padding:8px 9px;
    background:var(--panel3);
    border-top:1px solid var(--line-soft);
}

.three-candle-heading,.btc-candle-heading {
    color:#9eafbe;
    font-size:var(--fs-small);
    font-weight:800;
    margin-bottom:7px;
}

.three-candle-list {
    display:grid;
    width:100%;
    gap:5px;
}

.three-candle-item {
    min-width:0;
    height:120px;
    min-height:120px;
    display:grid;
    grid-template-rows:27px minmax(0,1fr) 17px 18px 15px;
    row-gap:3px;
    align-items:stretch;
    padding:5px 2px;
    background:#121e28;
    border:1px solid #263744;
    border-radius:5px;
    overflow:hidden;
}

.three-candle-label {
    width:100%;
    height:27px;
    min-height:0;
    display:flex;
    flex-direction:column;
    align-items:center;
    justify-content:center;
    line-height:1.25;
    text-align:center;
    white-space:nowrap;
    overflow:hidden;
}

.candle-date,.candle-time {
    font-size:var(--fs-tiny);
}

.candle-date {color:#c2cfda;font-weight:800;}

.candle-time {
    display:flex;
    align-items:center;
    justify-content:center;
    gap:2px;
    margin-top:2px;
    color:#8295a5;
    font-weight:700;
}

.candle-live {
    color:var(--yellow);
    font-size:7px;
    font-weight:800;
}

.three-candle-pattern,.three-candle-change,
.three-candle-rsi,.three-candle-volume {
    width:100%;
    min-width:0;
    min-height:0;
    display:flex;
    align-items:center;
    justify-content:center;
    overflow:hidden;
}

.three-candle-pattern {height:100%;}
.three-candle-change {height:17px;}
.three-candle-rsi {height:18px;}
.three-candle-volume {height:15px;}


/* EMA 크로스 발생 캔들 */

.three-candle-item.ema-golden-cross-card,
.btc-candle-section .three-candle-item.ema-golden-cross-card {
    background:rgba(56,217,150,.22);
    border:1px solid var(--green);
    box-shadow:inset 0 0 0 1px rgba(56,217,150,.20),
    0 0 8px rgba(56,217,150,.22);
}

.ema-golden-cross-card .candle-date,
.ema-golden-cross-card .candle-time {
    color:var(--green);
}

.three-candle-item.ema-death-cross-card,
.btc-candle-section .three-candle-item.ema-death-cross-card {
    background:rgba(255,101,117,.22);
    border:1px solid var(--red);
    box-shadow:inset 0 0 0 1px rgba(255,101,117,.20),
    0 0 8px rgba(255,101,117,.22);
}

.ema-death-cross-card .candle-date,
.ema-death-cross-card .candle-time {
    color:var(--red);
}


/* EMA 배열 배지 */

.ema-alignment-badge,.candle-alignment-count,
.timeframe-pass,.timeframe-fail,.four-hour-pass-badge {
    display:inline-flex;
    align-items:center;
    justify-content:center;
    padding:3px 6px;
    border-radius:4px;
    font-size:var(--fs-tiny);
    font-weight:900;
    line-height:1.2;
    white-space:nowrap;
}

.candle-alignment-count {
    max-width:100%;
    margin-top:1px;
    padding:1px 3px;
    border-radius:3px;
    font-size:7px;
}

.ema-bullish-badge {
    color:var(--green);
    background:rgba(56,217,150,.12);
    border:1px solid rgba(56,217,150,.45);
}

.candle-alignment-bullish,.timeframe-pass,.four-hour-pass-badge {
    color:var(--green);
    background:rgba(56,217,150,.12);
    border:1px solid rgba(56,217,150,.4);
}

.ema-bearish-badge {
    color:var(--red);
    background:rgba(255,101,117,.12);
    border:1px solid rgba(255,101,117,.45);
}

.candle-alignment-bearish {
    color:var(--red);
    background:rgba(255,101,117,.12);
    border:1px solid rgba(255,101,117,.4);
}

.timeframe-fail {
    color:#9aa7b2;
    background:rgba(131,145,156,.10);
    border:1px solid rgba(131,145,156,.25);
    font-weight:800;
}

.four-hour-pass-badge {
    margin-left:4px;
    padding:3px 7px;
    font-size:var(--fs-small);
    font-weight:1000;
    line-height:1.3;
}


/* 체크리스트 */

.signal-checklist {
    padding:8px 10px;
    background:#0d161e;
    border-top:1px solid #26343f;
    border-bottom:1px solid #26343f;
}

.checklist-heading {
    margin-bottom:7px;
    color:#b7c5d0;
    font-size:var(--fs-small);
    font-weight:900;
    display:flex;
    align-items:center;
    justify-content:space-between;
    gap:6px;
}

.checklist-grid {
    display:grid;
    grid-template-columns:repeat(2,minmax(0,1fr));
    gap:5px 8px;
}

.checklist-item {
    min-width:0;
    min-height:27px;
    display:flex;
    align-items:center;
    gap:6px;
    padding:4px 6px;
    background:#131f29;
    border:1px solid #263744;
    border-radius:4px;
}

.checklist-symbol {
    width:17px;
    min-width:17px;
    height:17px;
    display:flex;
    align-items:center;
    justify-content:center;
    border-radius:4px;
    font-size:12px;
    font-weight:1000;
    line-height:1;
}

.checklist-label {
    min-width:0;
    flex:1;
    color:#bdc9d3;
    font-size:var(--fs-tiny);
    font-weight:700;
    line-height:1.3;
    overflow-wrap:anywhere;
}

.checklist-status {
    flex:0 0 auto;
    font-size:var(--fs-tiny);
    font-weight:800;
    white-space:nowrap;
}

.check-pass {color:var(--green);}
.check-fail {color:var(--red);}
.check-unknown {color:#83919c;}

.checklist-symbol.check-pass {
    background:rgba(56,217,150,.13);
    border:1px solid rgba(56,217,150,.35);
}

.checklist-symbol.check-fail {
    background:rgba(255,101,117,.13);
    border:1px solid rgba(255,101,117,.35);
}

.checklist-symbol.check-unknown {
    background:rgba(131,145,156,.12);
    border:1px solid rgba(131,145,156,.3);
}


/* 시간봉 */

.timeframe-analysis {
    border-bottom:1px solid #26343f;
}

.timeframe-analysis:last-child {border-bottom:0;}

.timeframe-analysis-heading {
    min-height:34px;
    padding:6px 9px;
    display:flex;
    align-items:center;
    flex-wrap:wrap;
    gap:7px;
    background:#14212c;
    border-top:1px solid #263744;
}

.timeframe-analysis-heading strong {
    color:#e6edf2;
    font-size:var(--fs-small);
    font-weight:900;
}


/* 코인 정보 */

.coin-name-block {
    min-width:0;
    display:flex;
    flex-direction:column;
    align-items:flex-start;
    gap:3px;
}

.coin-subline {
    display:flex;
    align-items:center;
    flex-wrap:wrap;
    gap:6px;
    min-width:0;
    color:#aab8c4;
    font-size:var(--fs-small);
    font-weight:800;
    line-height:1.45;
}

.coin-sub-price,.coin-sub-change,.coin-sub-status {
    display:inline-flex;
    align-items:center;
    gap:4px;
    white-space:nowrap;
}

.coin-sub-price {color:#dce6ee;}
.coin-sub-change {color:#cbd6df;font-weight:900;}
.coin-sub-status {gap:5px;}

.coin-sub-price strong,.coin-sub-change strong {
    font-size:14px;
    font-weight:1000;
}

.coin-sub-price strong {
    color:#fff;
    letter-spacing:-.3px;
}

.coin-sub-change .up,.coin-sub-change .down,
.coin-sub-change .zero {
    font-size:14px;
    font-weight:1000;
}

.coin-sub-change .zero {color:#c3ced8!important;}

.coin-sub-divider {
    color:#536371;
    font-size:9px;
    font-weight:700;
}

.market-status-badge {
    display:inline-flex;
    align-items:center;
    justify-content:center;
    padding:3px 7px;
    border-radius:4px;
    font-size:var(--fs-small);
    font-weight:1000;
    line-height:1.3;
    white-space:nowrap;
}

.market-status-warning {
    color:#fff;
    background:#c92d43;
    border:1px solid #ff6575;
    box-shadow:0 0 7px rgba(255,101,117,.35);
}

.market-status-caution {
    color:#17130a;
    background:#e8c56e;
    border:1px solid #ffdf8a;
    box-shadow:0 0 7px rgba(232,197,110,.30);
}


/* 패널 */

.panel-heading {
    min-height:39px;
    padding:0 10px;
    display:flex;
    align-items:center;
    justify-content:space-between;
    gap:8px;
    background:#121c26;
    border-bottom:1px solid var(--line);
}

.heading-title {
    display:flex;
    align-items:center;
    gap:7px;
    font-size:var(--fs-section);
    font-weight:900;
}

.heading-mark,.status-dot {
    width:6px;
    height:6px;
    border-radius:50%;
    display:inline-block;
    background:var(--green);
}

.signal-mark {
    box-shadow:0 0 7px rgba(56,217,150,.6);
}

.heading-count {
    min-width:18px;
    padding:2px 5px;
    text-align:center;
    color:var(--green);
    background:var(--green-soft);
    border-radius:4px;
    font-size:var(--fs-tiny);
}

.update-time {
    color:var(--muted);
    font-size:var(--fs-tiny);
    white-space:nowrap;
}


/* BTC */

.btc-panel {
    overflow:hidden;
    padding:10px 12px;
    background:linear-gradient(110deg,#152432,#0d151e);
    border:1px solid #304252;
    border-radius:7px;
}

.btc-top,.btc-main {
    display:flex;
    align-items:center;
    justify-content:space-between;
}

.btc-top {gap:6px;margin-bottom:7px;}
.btc-main {gap:10px;}

.btc-label {
    display:flex;
    align-items:center;
    gap:6px;
    color:#e2eaf1;
    font-size:var(--fs-section);
    font-weight:900;
}

.market-tag {
    padding:2px 5px;
    color:#9fb0bf;
    background:#1c2c39;
    border-radius:3px;
    font-size:9px;
}

.btc-price {
    color:#f1f5f8;
    font-size:21px;
    font-weight:900;
    letter-spacing:-.5px;
}

.btc-candle-section {
    margin-top:10px;
    padding-top:9px;
    border-top:1px solid #304252;
}

.btc-candle-heading {color:#aab9c6;}

.btc-candle-section .three-candle-item:not(.ema-golden-cross-card):not(.ema-death-cross-card) {
    background:#101d28;
    border-color:#304252;
}

.btc-candle-section .three-candle-label {color:#b8c6d2;}


/* 공통 거래대금 3열 */

.btc-volume-grid,.signal-volume-grid,.volume-summary {
    display:grid;
    grid-template-columns:repeat(3,minmax(0,1fr));
    width:100%;
    background:#0d151d;
}

.btc-volume-grid {
    margin-top:9px;
    border:1px solid #304252;
    border-radius:5px;
}

.signal-volume-grid {
    border-top:1px solid #27343f;
    border-bottom:1px solid #27343f;
}

.volume-summary {
    border-top:1px solid #26343f;
    border-bottom:1px solid #26343f;
}

.btc-volume-grid > div,.signal-volume-grid > div,.volume-summary > div {
    min-width:0;
    min-height:48px;
    padding:6px 3px;
    display:flex;
    flex-direction:column;
    align-items:center;
    justify-content:center;
    text-align:center;
}

.btc-volume-grid > div + div {border-left:1px solid #304252;}
.signal-volume-grid > div + div {border-left:1px solid #27343f;}
.volume-summary > div + div {border-left:1px solid #26343f;}

.btc-volume-grid span,.signal-volume-grid span,.volume-summary span {
    color:#8798a7;
    font-size:var(--fs-tiny);
}

.btc-volume-grid strong,.signal-volume-grid strong,.volume-summary strong {
    margin-top:4px;
    color:#e7edf2;
    font-size:var(--fs-value);
    font-weight:800;
    white-space:nowrap;
}

.btc-volume-grid strong {color:#e8c56e;}


/* SIGNAL 및 TOP */

.signal-panel,.coin-card {
    overflow:hidden;
    background:var(--panel);
    border:1px solid #293844;
    border-radius:7px;
}

.signal-condition {
    display:flex;
    align-items:center;
    gap:6px;
    padding:7px 9px;
    overflow-x:auto;
    white-space:nowrap;
    background:#111922;
    border-bottom:1px solid var(--line-soft);
    scrollbar-width:none;
}

.signal-condition::-webkit-scrollbar {display:none;}

.signal-condition span {
    flex:0 0 auto;
    color:#aab8c4;
    font-size:var(--fs-tiny);
    font-weight:700;
    padding-right:7px;
    border-right:1px solid #35434e;
}

.signal-condition span:last-child {border-right:0;}

.signal-list {width:100%;}

.signal-card {
    display:flex;
    flex-direction:column;
    min-height:0;
    background:#101820;
    border-bottom:1px solid #26343f;
}

.signal-card:last-child {border-bottom:0;}

.signal-card-top,.coin-head {
    min-height:39px;
    padding:6px 9px;
    display:flex;
    align-items:center;
    justify-content:space-between;
    flex-wrap:wrap;
    gap:5px;
    background:#121c25;
    border-bottom:1px solid #273541;
}

.signal-rank,.rank {
    color:var(--yellow);
    font-size:var(--fs-small);
    font-weight:800;
}

.rank {padding-top:1px;}

.signal-coin-name,.coin-title b {
    color:#e9f0f5;
    font-size:var(--fs-coin);
    font-weight:900;
}

.signal-empty {
    min-height:65px;
    display:flex;
    align-items:center;
    justify-content:center;
    color:#8c9ba8;
    font-size:var(--fs-content);
    font-weight:700;
    text-align:center;
    padding:12px;
}

.coin-card {margin-top:8px;}

.coin-title {
    display:flex;
    align-items:flex-start;
    gap:8px;
}

.coin-head {border-bottom-color:var(--line);}


/* PC */

@media (min-width:900px) {
    body {padding:16px;}
    .btc-price {font-size:23px;}
}

@media (max-width:899px) {
    body {padding:9px;}
}


/* 모바일 */

@media (max-width:600px) {

    :root {
        --fs-main:15px;
        --fs-section:12px;
        --fs-coin:13px;
        --fs-value:11px;
        --fs-content:10px;
        --fs-small:9px;
        --fs-tiny:8px;
    }

    body {padding:6px;}
    h1 {margin:2px 1px 9px;padding-bottom:8px;}
    section {margin-bottom:8px;}

    .btc-panel {padding:9px 10px;border-radius:6px;}
    .btc-price {font-size:19px;}

    .panel-heading {min-height:36px;padding:0 8px;}
    .signal-condition {padding:6px 7px;gap:5px;}
    .signal-card-top {min-height:36px;padding:5px 7px;}

    .signal-volume-grid > div {min-height:44px;padding:5px 2px;}

    .three-candle-section {padding:7px 6px;}
    .three-candle-heading {margin-bottom:5px;}
    .three-candle-list {gap:3px;}

    .three-candle-item {
        height:116px;
        min-height:116px;
        grid-template-rows:25px minmax(0,1fr) 16px 17px 14px;
        row-gap:3px;
        padding:5px 1px;
        border-radius:4px;
    }

    .three-candle-label {height:25px;}

    .candle-date,.candle-time {font-size:7px;}
    .candle-alignment-count {font-size:6px;padding:1px 2px;}

    .candle-pattern-visual {transform:scale(.75);}

    .rsi-value {
        height:17px;
        min-height:17px;
        font-size:7px;
        padding:1px;
    }

    .three-candle-rsi {height:17px;}
    .three-candle-change {height:16px;}
    .three-candle-volume {height:14px;}

    .candle-change {
        height:16px;
        min-height:16px;
        font-size:8px;
    }

    .candle-trade-value {
        height:14px;
        min-height:14px;
        font-size:6px;
    }

    .signal-checklist {padding:7px;}
    .checklist-grid {grid-template-columns:1fr;gap:4px;}
    .checklist-item {min-height:25px;padding:4px 5px;}

    .ema-alignment-badge {padding:2px 5px;font-size:7px;}

    .coin-subline {gap:4px;font-size:8px;}
    .coin-name-block {gap:2px;}

    .coin-sub-price strong,.coin-sub-change strong,
    .coin-sub-change .up,.coin-sub-change .down,
    .coin-sub-change .zero {
        font-size:13px;
    }

    .market-status-badge,.four-hour-pass-badge {
        padding:3px 5px;
        font-size:8px;
    }
}


/* 소형 모바일 */

@media (max-width:380px) {

    :root {
        --fs-main:14px;
        --fs-section:11px;
        --fs-coin:12px;
        --fs-value:10px;
        --fs-content:9px;
        --fs-small:8px;
        --fs-tiny:7px;
    }

    body {padding:5px;}
    .btc-price {font-size:17px;}
    .update-time {font-size:7px;}

    .three-candle-item {
        height:112px;
        min-height:112px;
        grid-template-rows:23px minmax(0,1fr) 15px 16px 13px;
        row-gap:3px;
    }

    .three-candle-label {height:23px;}
    .candle-date,.candle-time {font-size:6px;}
    .candle-alignment-count {font-size:5px;padding:1px;}
    .signal-card-top {gap:4px;}

    .rsi-value {
        height:16px;
        min-height:16px;
        font-size:6px;
    }

    .three-candle-rsi {height:16px;}
    .three-candle-change {height:15px;}
    .three-candle-volume {height:13px;}

    .candle-change {
        height:15px;
        min-height:15px;
        font-size:7px;
    }

    .candle-trade-value {
        height:13px;
        min-height:13px;
        font-size:5px;
    }

    .coin-subline {gap:3px;font-size:7px;}

    .coin-sub-price strong,.coin-sub-change strong,
    .coin-sub-change .up,.coin-sub-change .down,
    .coin-sub-change .zero {
        font-size:12px;
    }

    .market-status-badge,.four-hour-pass-badge {
        padding:2px 4px;
        font-size:7px;
    }
}


/* ======================================================
   캔들별 매수 버튼 추가
   ====================================================== */

.three-candle-item.candle-with-buy-buttons {
    height:178px;
    min-height:178px;
    grid-template-rows:
        27px minmax(0,1fr) 17px 18px 15px 55px;
}

.candle-buy-buttons {
    width:100%;
    min-width:0;
    display:grid;
    grid-template-rows:26px 26px;
    gap:3px;
}

.candle-buy-first-row {
    width:100%;
    min-width:0;
    display:grid;
    grid-template-columns:minmax(0,1fr);
}

.candle-buy-second-row {
    width:100%;
    min-width:0;
    display:grid;
    grid-template-columns:repeat(2,minmax(0,1fr));
    gap:3px;
}

.candle-buy-button {
    appearance:none;
    -webkit-appearance:none;
    width:100%;
    min-width:0;
    height:100%;
    padding:2px 1px;
    margin:0;
    display:flex;
    align-items:center;
    justify-content:center;
    border-radius:4px;
    color:#fff;
    font-family:inherit;
    font-size:10px;
    font-weight:900;
    letter-spacing:-.4px;
    line-height:1;
    white-space:nowrap;
    overflow:hidden;
    cursor:pointer;
}

.market-buy-button {
    background:#168653;
    border:1px solid #38d996;
}

.reserve-buy-button {
    background:#215da4;
    border:1px solid #468edb;
}

.reserve-cancel-button {
    background:#a83242;
    border:1px solid #ff6575;
}

.candle-buy-button:disabled {
    opacity:1;
    color:#fff;
    -webkit-text-fill-color:#fff;
    cursor:default;
}


/* 매수 버튼 모바일 */

@media (max-width:600px) {

    .three-candle-item.candle-with-buy-buttons {
        height:170px;
        min-height:170px;
        grid-template-rows:
            25px minmax(0,1fr) 16px 17px 14px 51px;
    }

    .candle-buy-buttons {
        grid-template-rows:24px 24px;
        gap:3px;
    }

    .candle-buy-second-row {
        gap:2px;
    }

    .candle-buy-button {
        font-size:9px;
        border-radius:3px;
        padding:1px 0;
    }
}


/* 매수 버튼 소형 모바일 */

@media (max-width:380px) {

    .three-candle-item.candle-with-buy-buttons {
        height:162px;
        min-height:162px;
        grid-template-rows:
            23px minmax(0,1fr) 15px 16px 13px 47px;
    }

    .candle-buy-buttons {
        grid-template-rows:22px 22px;
        gap:3px;
    }

    .candle-buy-button {
        font-size:8px;
    }
}
"""


# =========================================================
# DASHBOARD
# =========================================================

@app.get("/", response_class=HTMLResponse)
def dashboard():
    content = btc_html()

    if USE_UPBIT == "Y":
        content += signal_section()

        if SHOW_TOP_LIST == "Y":
            content += ranking_section()

    return f"""
    <!doctype html>
    <html lang="ko">

    <head>
        <meta charset="utf-8">

        <meta name="viewport"
              content="width=device-width, initial-scale=1">

        <meta http-equiv="refresh" content="60">

        <title>TRADING SIGNAL CENTER</title>

        <style>
            {CSS}
        </style>
    </head>

    <body>

        <h1>TRADING SIGNAL CENTER</h1>

        {content}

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
            log.exception("scheduler: %s", e)

        time.sleep(1)


# =========================================================
# STARTUP
# =========================================================

@app.on_event("startup")
def startup():
    timeframes = ", ".join(
        get_timeframe_label(x)
        for x in get_active_timeframes()
    )

    conditions = [
        label
        for _, label, use in get_signal_conditions()
        if use == "Y"
    ]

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
        "EMA 배열 | 정배열=%s | 역배열=%s | 최대=%s봉",
        USE_EMA_BULLISH_ALIGNMENT,
        USE_EMA_BEARISH_ALIGNMENT,
        ALIGNMENT_SIGNAL_MAX_CANDLES
    )

    log.info(
        "EMA 크로스 | 조합=%s | 최근 %s봉",
        get_ema_pairs(),
        DISPLAY_CANDLE_COUNT
    )

    log.info(
        "RSI | 기간=%s | 범위=%s~%s",
        RSI_PERIOD,
        RSI_RANGE_MIN,
        RSI_RANGE_MAX
    )

    log.info(
        "캔들 조회=%s개 | 화면 표시=%s개",
        CANDLE_HISTORY_COUNT,
        DISPLAY_CANDLE_COUNT
    )

    log.info("일봉 기준: KST 09시")
    log.info("4시간봉 기준: KST 09, 13, 17, 21, 01, 05시")

    log.info("실제 골든크로스 녹색 / 데드크로스 적색")
    log.info("EMA 배열 카운팅은 첫 캔들부터 1로 계산")
    log.info("SIGNAL은 시간봉별 모든 활성 조건 통과 시 선정")
    log.info("활성 시간봉 중 하나라도 통과하면 SIGNAL 표시")
    log.info("거래대금: 24H / -1일 / -2일")
    log.info("SIGNAL 정렬: 업비트 24시간 거래대금 순")
    log.info("BTC 거래대금 단위: USDT")
    log.info("업비트 유의종목 및 시장경보 표시")

    threading.Thread(
        target=update_dashboard,
        daemon=True
    ).start()

    schedule.every(UPDATE_MINUTES).minutes.do(
        update_dashboard
    )

    threading.Thread(
        target=scheduler,
        daemon=True
    ).start()


# =========================================================
# 실행
# =========================================================

if __name__ == "__main__":
    uvicorn.run(
        app,
        host="0.0.0.0",
        port=8000
    )
