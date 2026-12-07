from fastapi import FastAPI, HTTPException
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
import json
import os
import math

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
# 웹훅 매수 설정
# =========================================================

USE_WEBHOOK = "Y"

WEBHOOK_URL = "http://서버IP:8000/tradingview_webhook"

WEBHOOK_TIMEOUT = 40

RESERVATION_CHECK_INTERVAL = 1

RESERVATION_CLOSE_DELAY = 3

RESERVATION_MAX_DELAY = 60

RESERVATION_FILE = "buy_reservations.json"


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


def get_active_timeframes():

    result = []

    if USE_TIMEFRAME_1D == "Y":
        result.append("1d")

    if USE_TIMEFRAME_4H == "Y":
        result.append("4h")

    if USE_TIMEFRAME_1H == "Y":
        result.append("1h")

    if USE_TIMEFRAME_15M == "Y":
        result.append("15m")

    return result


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
# EMA 정배열 / 역배열 카운팅 설정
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
# SIGNAL 체크리스트 개별 사용 설정
# =========================================================

USE_SIGNAL_DAILY_CHANGE = "Y"
USE_SIGNAL_RSI_RANGE = "N"
USE_SIGNAL_EMA_ALIGNMENT = "Y"
USE_SIGNAL_EMA_BEARISH_BULLISH = "Y"

USE_SIGNAL_VOLUME_COMPARE = "N"

USE_SIGNAL_EMA_ALIGNMENT_COUNT_CHECKLIST = "N"

SHOW_SIGNAL_CHECKLIST = "N"


# =========================================================
# EMA 조건 표시
# =========================================================

def get_ema_condition_text():

    enabled = []

    if USE_EMA_5 == "Y":
        enabled.append(f"EMA{EMA_FAST_PERIOD}")

    if USE_EMA_10 == "Y":
        enabled.append(f"EMA{EMA_MIDDLE_PERIOD}")

    if USE_EMA_20 == "Y":
        enabled.append(f"EMA{EMA_SLOW_PERIOD}")

    if USE_EMA_50 == "Y":
        enabled.append(f"EMA{EMA_LONG_PERIOD}")

    if not enabled:
        return "EMA 배열 조건 사용 안 함"

    if len(enabled) == 1:
        return f"{enabled[0]} 단독 사용"

    conditions = []

    if USE_EMA_BULLISH_ALIGNMENT == "Y":
        conditions.append(f"{' > '.join(enabled)} 정배열")

    if USE_EMA_BEARISH_ALIGNMENT == "Y":
        conditions.append(f"{' < '.join(enabled)} 역배열")

    if not conditions:
        return "EMA 배열 조건 사용 안 함"

    return " 또는 ".join(conditions)


# =========================================================
# EMA 배열 방향 배지
# =========================================================

def get_ema_alignment_badge(row):

    if USE_SIGNAL_EMA_ALIGNMENT != "Y":
        return ""

    direction = row.get("ema_alignment_direction")
    count = row.get("ema_alignment_count")

    if direction not in ("bullish", "bearish"):
        return ""

    try:
        count = int(count)
    except (TypeError, ValueError):
        return ""

    if not 1 <= count <= ALIGNMENT_SIGNAL_MAX_CANDLES:
        return ""

    if direction == "bullish":

        return (
            '<span class="ema-alignment-badge ema-bullish-badge">'
            f'정배열 {count}/{ALIGNMENT_SIGNAL_MAX_CANDLES}'
            '</span>'
        )

    if direction == "bearish":

        return (
            '<span class="ema-alignment-badge ema-bearish-badge">'
            f'역배열 {count}/{ALIGNMENT_SIGNAL_MAX_CANDLES}'
            '</span>'
        )

    return ""


# =========================================================
# 전역 데이터
# =========================================================

latest_upbit_data = []
latest_upbit_daily_data = []

latest_upbit_update_time = "-"
latest_upbit_daily_update_time = "-"

latest_upbit_markets = []
latest_signal_data = []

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

reservation_lock = threading.RLock()
webhook_order_lock = threading.Lock()

last_request_time = 0
candle_cache = {}

buy_reservations = {}
market_buy_records = {}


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

            existing = candle_cache.get(key)

            if existing is not None:
                return existing.copy(deep=True)

            candle_cache[key] = df.copy(deep=True)

    return df.copy(deep=True)


# =========================================================
# 시간 및 라벨
# =========================================================

def kst():
    return datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S")


def get_timeframe_label(timeframe):
    return TIMEFRAME_LABEL.get(timeframe, timeframe)


# =========================================================
# 캔들 시작 시간 계산
# =========================================================

def get_candle_start(now, timeframe):

    now = now.astimezone(KST)

    if timeframe == "1d":

        start = now.replace(
            hour=9,
            minute=0,
            second=0,
            microsecond=0
        )

        if now < start:
            start -= timedelta(days=1)

        return start

    if timeframe == "4h":

        anchor = now.replace(
            hour=9,
            minute=0,
            second=0,
            microsecond=0
        )

        if now < anchor:
            anchor -= timedelta(days=1)

        elapsed = now - anchor
        periods = int(elapsed.total_seconds() // 14400)

        return anchor + timedelta(hours=periods * 4)

    minutes = TIMEFRAME_MINUTES.get(timeframe)

    if minutes is None:
        return None

    midnight = now.replace(
        hour=0,
        minute=0,
        second=0,
        microsecond=0
    )

    elapsed = now - midnight

    periods = int(
        elapsed.total_seconds() // (minutes * 60)
    )

    return midnight + timedelta(minutes=periods * minutes)


# =========================================================
# 매수 캔들 고유 키 생성
# =========================================================

def make_buy_key(market, timeframe, start):

    if isinstance(start, str):
        start = datetime.fromisoformat(start)

    if start.tzinfo is None:
        raise ValueError("캔들 시간대 정보가 없습니다.")

    start = start.astimezone(KST)

    return (
        f"{market}|{timeframe}|"
        f"{start.isoformat()}"
    )


# =========================================================
# 예약매수 저장
# =========================================================

def save_buy_reservations():

    with reservation_lock:

        data = {
            "reservations": buy_reservations,
            "market_buys": market_buy_records
        }

        temp_file = RESERVATION_FILE + ".tmp"

        with open(
            temp_file,
            "w",
            encoding="utf-8"
        ) as f:

            json.dump(
                data,
                f,
                ensure_ascii=False,
                indent=2
            )

            f.flush()
            os.fsync(f.fileno())

        os.replace(
            temp_file,
            RESERVATION_FILE
        )


# =========================================================
# 예약매수 불러오기
# =========================================================

def load_buy_reservations():

    global buy_reservations
    global market_buy_records

    if not os.path.exists(RESERVATION_FILE):
        return

    with reservation_lock:

        with open(
            RESERVATION_FILE,
            "r",
            encoding="utf-8"
        ) as f:

            data = json.load(f)

        buy_reservations = data.get(
            "reservations", {}
        )

        market_buy_records = data.get(
            "market_buys", {}
        )

        # 서버 종료 당시 전송 중이었던 주문은
        # 실제 체결 여부를 알 수 없으므로 재전송하지 않음

        for item in buy_reservations.values():

            if item.get("status") == "sending":

                item["status"] = "unknown"
                item["message"] = (
                    "이전 주문 결과 확인 필요"
                )

        for item in market_buy_records.values():

            if item.get("status") == "sending":

                item["status"] = "unknown"
                item["message"] = (
                    "이전 주문 결과 확인 필요"
                )

        save_buy_reservations()

    log.info(
        "예약매수 데이터 불러오기 완료 | 예약=%s",
        len(buy_reservations)
    )


# =========================================================
# 캔들 매수 요청 검증
# =========================================================

def validate_buy_request(data):

    market = str(
        data.get("market", "")
    ).strip().upper()

    timeframe = str(
        data.get("timeframe", "")
    ).strip()

    raw_start = data.get("start")

    if (
        not market.startswith("KRW-")
        or market not in latest_upbit_markets
    ):

        raise HTTPException(
            status_code=400,
            detail="유효하지 않은 업비트 종목"
        )

    if timeframe not in TIMEFRAME_MINUTES:

        raise HTTPException(
            status_code=400,
            detail="유효하지 않은 시간봉"
        )

    try:

        start = datetime.fromisoformat(
            str(raw_start)
        )

        if start.tzinfo is None:
            raise ValueError("시간대 정보 없음")

        start = start.astimezone(KST)

    except Exception:

        raise HTTPException(
            status_code=400,
            detail="캔들 시작 시간 오류"
        )

    if get_candle_start(start, timeframe) != start:

        raise HTTPException(
            status_code=400,
            detail="캔들 시작 시간 불일치"
        )

    now = datetime.now(KST)

    if start > now:

        raise HTTPException(
            status_code=400,
            detail="미래 캔들은 사용할 수 없습니다."
        )

    end = start + timedelta(
        minutes=TIMEFRAME_MINUTES[timeframe]
    )

    key = make_buy_key(
        market,
        timeframe,
        start
    )

    return market, timeframe, start, end, key


# =========================================================
# 현재 SIGNAL 캔들 확인
# =========================================================

def is_visible_signal_candle(
    market,
    timeframe,
    start
):

    for row in latest_signal_data:

        if row.get("market") != market:
            continue

        if timeframe not in row.get(
            "signal_timeframes", []
        ):
            continue

        analysis = row.get(
            "timeframe_analyses", {}
        ).get(timeframe, {})

        for candle in analysis.get(
            "last_three_patterns", []
        ):

            if candle.get("start") == start:
                return True

    return False


# =========================================================
# 매수 전용 캔들 실시간 조회
# =========================================================

def get_buy_candle_change(
    market,
    timeframe,
    start
):

    if timeframe == "1d":

        endpoint = (
            "https://api.upbit.com/v1/candles/days"
        )

    else:

        unit = TIMEFRAME_MINUTES[timeframe]

        endpoint = (
            "https://api.upbit.com/v1/candles/minutes/"
            f"{unit}"
        )

    end = start + timedelta(
        minutes=TIMEFRAME_MINUTES[timeframe]
    )

    now = datetime.now(KST)

    params = {
        "market": market,
        "count": 1
    }

    # 마감된 봉은 해당 봉의 종료 시간을 기준으로 조회
    # 진행 중인 봉은 최신 캔들 조회

    if now >= end:

        params["to"] = (
            end.astimezone(UTC)
            .strftime("%Y-%m-%dT%H:%M:%SZ")
        )

    try:

        wait_request()

        response = requests.get(
            endpoint,
            params=params,
            timeout=5
        )

        response.raise_for_status()

        data = response.json()

        if not isinstance(data, list) or not data:
            return None

        candle = data[0]

        candle_start = datetime.strptime(
            candle["candle_date_time_kst"],
            "%Y-%m-%dT%H:%M:%S"
        ).replace(tzinfo=KST)

        if candle_start != start:
            return None

        opening_price = float(
            candle["opening_price"]
        )

        closing_price = float(
            candle["trade_price"]
        )

        if (
            not math.isfinite(opening_price)
            or not math.isfinite(closing_price)
            or opening_price <= 0
            or closing_price <= 0
        ):
            return None

        change = (
            (closing_price - opening_price)
            / opening_price
            * 100
        )

        if not math.isfinite(change):
            return None

        return change

    except Exception as e:

        log.warning(
            "매수 캔들 조회 오류 | %s | %s | %s",
            market,
            timeframe,
            e
        )

        return None


# =========================================================
# 매수 웹훅 전송
# =========================================================

def send_buy_webhook(market, stop_loss):

    if USE_WEBHOOK != "Y":

        return {
            "status": "failed",
            "message": "웹훅 기능 OFF"
        }

    try:
        stop_loss = float(stop_loss)
    except (TypeError, ValueError):

        return {
            "status": "failed",
            "message": "손절폭 오류"
        }

    if (
        not math.isfinite(stop_loss)
        or stop_loss <= 0
    ):

        return {
            "status": "skipped",
            "message": "음봉 또는 0% 캔들 매수 제외"
        }

    coin = market.replace("KRW-", "", 1)

    payload = {
        "Action": "Buy",
        "Coin": coin,
        "StopLoss": stop_loss
    }

    log.info(
        "매수 웹훅 전송 | 종목=%s | 손절폭=%.8f%%",
        coin,
        stop_loss
    )

    try:

        with webhook_order_lock:

            # 실제 주문은 중복 주문 방지를 위해
            # 기존 retry 함수를 사용하지 않음

            response = requests.post(
                WEBHOOK_URL,
                json=payload,
                timeout=WEBHOOK_TIMEOUT,
                allow_redirects=False
            )

        if 200 <= response.status_code < 300:

            return {
                "status": "sent",
                "message": (
                    "웹훅 전송 완료. 실제 체결은 "
                    "자동매매 서버에서 확인하세요."
                ),
                "stop_loss": stop_loss,
                "response": response.text[:1000]
            }

        return {
            "status": "unknown",
            "message": (
                f"웹훅 HTTP {response.status_code}. "
                "자동매매 서버 주문 확인 필요"
            ),
            "response": response.text[:1000]
        }

    except Exception as e:

        log.warning(
            "웹훅 주문 결과 확인 필요 | %s | %s",
            coin,
            e
        )

        return {
            "status": "unknown",
            "message": (
                "웹훅 응답 확인 실패. "
                "중복 방지를 위해 자동 재전송하지 않습니다."
            )
        }


# =========================================================
# 시장가 매수 API
# =========================================================

@app.post("/api/market-buy")
def manual_market_buy(data: dict):

    if USE_WEBHOOK != "Y":

        raise HTTPException(
            status_code=403,
            detail="웹훅 기능이 OFF 상태입니다."
        )

    market, timeframe, start, end, key = (
        validate_buy_request(data)
    )

    if not is_visible_signal_candle(
        market,
        timeframe,
        start
    ):

        raise HTTPException(
            status_code=400,
            detail="현재 SIGNAL 캔들이 아닙니다."
        )

    change = get_buy_candle_change(
        market,
        timeframe,
        start
    )

    if change is None:

        raise HTTPException(
            status_code=503,
            detail="캔들 변동률 조회 실패"
        )

    if change <= 0:

        raise HTTPException(
            status_code=400,
            detail="음봉 또는 0% 캔들은 매수 불가"
        )

    with reservation_lock:

        existing = market_buy_records.get(key)

        if existing and existing.get("status") in (
            "sending",
            "sent",
            "unknown"
        ):

            raise HTTPException(
                status_code=409,
                detail="이미 매수 요청한 캔들입니다."
            )

        reservation = buy_reservations.get(key)

        if reservation and reservation.get("status") in (
            "pending",
            "sending",
            "sent",
            "unknown"
        ):

            raise HTTPException(
                status_code=409,
                detail="예약매수 상태를 먼저 확인하세요."
            )

        market_buy_records[key] = {
            "market": market,
            "timeframe": timeframe,
            "start": start.isoformat(),
            "stop_loss": change,
            "status": "sending",
            "created_at": kst()
        }

        save_buy_reservations()

    result = send_buy_webhook(
        market,
        change
    )

    with reservation_lock:

        market_buy_records[key].update(result)

        market_buy_records[key]["updated_at"] = kst()

        save_buy_reservations()

    return result


# =========================================================
# 예약매수 등록 API
# =========================================================

@app.post("/api/reserve-buy")
def reserve_buy(data: dict):

    if USE_WEBHOOK != "Y":

        raise HTTPException(
            status_code=403,
            detail="웹훅 기능이 OFF 상태입니다."
        )

    market, timeframe, start, end, key = (
        validate_buy_request(data)
    )

    now = datetime.now(KST)

    if not start <= now < end:

        raise HTTPException(
            status_code=400,
            detail="마감된 캔들은 예약매수 불가"
        )

    if not is_visible_signal_candle(
        market,
        timeframe,
        start
    ):

        raise HTTPException(
            status_code=400,
            detail="현재 SIGNAL 캔들이 아닙니다."
        )

    change = get_buy_candle_change(
        market,
        timeframe,
        start
    )

    if change is None:

        raise HTTPException(
            status_code=503,
            detail="캔들 변동률 조회 실패"
        )

    if change <= 0:

        raise HTTPException(
            status_code=400,
            detail="음봉 또는 0% 캔들은 예약매수 불가"
        )

    with reservation_lock:

        if datetime.now(KST) >= end:

            raise HTTPException(
                status_code=400,
                detail="이미 마감된 캔들입니다."
            )

        existing = buy_reservations.get(key)

        if existing and existing.get("status") in (
            "pending",
            "sending",
            "sent",
            "unknown"
        ):

            raise HTTPException(
                status_code=409,
                detail="이미 예약 또는 매수 요청된 캔들"
            )

        market_record = market_buy_records.get(key)

        if market_record and market_record.get(
            "status"
        ) in (
            "sending",
            "sent",
            "unknown"
        ):

            raise HTTPException(
                status_code=409,
                detail="이미 시장가 매수 요청한 캔들"
            )

        buy_reservations[key] = {
            "market": market,
            "timeframe": timeframe,
            "start": start.isoformat(),
            "end": end.isoformat(),
            "status": "pending",
            "created_at": kst(),
            "initial_change": change,
            "stop_loss": None,
            "message": "캔들 마감 대기"
        }

        save_buy_reservations()

    log.info(
        "예약매수 등록 | %s | %s | 마감=%s",
        market,
        timeframe,
        end
    )

    return {
        "status": "pending",
        "message": "예약매수 등록 완료",
        "end": end.isoformat()
    }


# =========================================================
# 예약매수 취소 API
# =========================================================

@app.post("/api/cancel-reserve-buy")
def cancel_reserve_buy(data: dict):

    key = str(data.get("key", ""))

    with reservation_lock:

        item = buy_reservations.get(key)

        if not item:

            raise HTTPException(
                status_code=404,
                detail="예약매수 내역 없음"
            )

        if item.get("status") != "pending":

            raise HTTPException(
                status_code=409,
                detail="취소 가능한 예약 상태가 아닙니다."
            )

        end = datetime.fromisoformat(
            item["end"]
        )

        if datetime.now(KST) >= end:

            raise HTTPException(
                status_code=409,
                detail="캔들이 이미 마감되었습니다."
            )

        item["status"] = "cancelled"
        item["message"] = "사용자 예약취소"
        item["updated_at"] = kst()

        save_buy_reservations()

    log.info(
        "예약매수 취소 | %s",
        key
    )

    return {
        "status": "cancelled",
        "message": "예약매수 취소 완료"
    }


# =========================================================
# 예약매수 상태 조회 API
# =========================================================

@app.get("/api/buy-reservations")
def get_buy_reservations():

    with reservation_lock:

        return {
            "reservations": {
                key: dict(value)
                for key, value in buy_reservations.items()
            },
            "market_buys": {
                key: dict(value)
                for key, value in market_buy_records.items()
            }
        }


# =========================================================
# 예약매수 실행
# =========================================================

def execute_reserved_buy(key):

    with reservation_lock:

        item = buy_reservations.get(key)

        if not item:
            return

        if item.get("status") != "pending":
            return

        item = dict(item)

    market = item["market"]
    timeframe = item["timeframe"]

    start = datetime.fromisoformat(
        item["start"]
    )

    end = datetime.fromisoformat(
        item["end"]
    )

    now = datetime.now(KST)

    if now < end + timedelta(
        seconds=RESERVATION_CLOSE_DELAY
    ):
        return

    if (
        USE_WEBHOOK != "Y"
        or now > end + timedelta(
            seconds=RESERVATION_MAX_DELAY
        )
    ):

        with reservation_lock:

            current = buy_reservations.get(key)

            if (
                current
                and current.get("status") == "pending"
            ):

                current["status"] = "expired"

                current["message"] = (
                    "웹훅 OFF 또는 예약 실행 시간 초과"
                )

                current["updated_at"] = kst()

                save_buy_reservations()

        return

    # 캐시된 진행 봉을 사용하지 않고
    # 마감된 해당 캔들을 업비트에서 직접 조회

    change = get_buy_candle_change(
        market,
        timeframe,
        start
    )

    if change is None:
        return

    with reservation_lock:

        current = buy_reservations.get(key)

        if not current:
            return

        if current.get("status") != "pending":
            return

        if datetime.now(KST) > end + timedelta(
            seconds=RESERVATION_MAX_DELAY
        ):

            current["status"] = "expired"
            current["message"] = "예약 실행 시간 초과"
            current["updated_at"] = kst()

            save_buy_reservations()

            return

        current["final_change"] = change
        current["updated_at"] = kst()

        if change <= 0:

            current["status"] = "skipped"

            current["message"] = (
                "음봉 또는 0% 마감으로 매수 제외"
            )

            save_buy_reservations()

            log.info(
                "예약매수 제외 | %s | 마감 변동률=%.8f%%",
                market,
                change
            )

            return

        current["stop_loss"] = change
        current["status"] = "sending"

        save_buy_reservations()

    result = send_buy_webhook(
        market,
        change
    )

    with reservation_lock:

        buy_reservations[key].update(result)

        buy_reservations[key]["updated_at"] = kst()

        save_buy_reservations()

    log.info(
        "예약매수 실행 결과 | %s | %s | 손절폭=%.8f%%",
        market,
        result.get("status"),
        change
    )


# =========================================================
# 예약매수 전용 모니터
# =========================================================

def reservation_monitor():

    while True:

        try:

            now = datetime.now(KST)

            with reservation_lock:

                pending_keys = [
                    key
                    for key, item in buy_reservations.items()
                    if item.get("status") == "pending"
                    and now >= (
                        datetime.fromisoformat(item["end"])
                        + timedelta(
                            seconds=RESERVATION_CLOSE_DELAY
                        )
                    )
                ]

            for key in pending_keys:

                try:
                    execute_reserved_buy(key)

                except Exception as e:

                    log.exception(
                        "예약매수 실행 오류 | %s | %s",
                        key,
                        e
                    )

        except Exception as e:

            log.exception(
                "예약매수 모니터 오류: %s",
                e
            )

        time.sleep(
            RESERVATION_CHECK_INTERVAL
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

            if not hasattr(r, "status_code") or r.status_code == 200:
                return r

            if r.status_code == 429:
                time.sleep(min(RATE_LIMIT_WAIT * (n + 1), 60))

            elif r.status_code >= 500:
                time.sleep(min(2 * (n + 1), 30))

            else:
                return r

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


# =========================================================
# 업비트 시장 상태 판정
# =========================================================

def get_upbit_market_status(market_info):

    market_event = market_info.get("market_event") or {}

    if not isinstance(market_event, dict):
        return []

    statuses = []

    if market_event.get("warning") is True:
        statuses.append("유의")

    caution = market_event.get("caution")

    caution_active = False

    if isinstance(caution, dict):

        caution_active = any(
            value is True
            for value in caution.values()
        )

    elif caution is True:

        caution_active = True

    if caution_active:
        statuses.append("시장경보")

    return statuses


# =========================================================
# 업비트 마켓 조회
# =========================================================

def get_upbit_markets():

    global latest_upbit_markets

    r = retry(
        requests.get,
        "https://api.upbit.com/v1/market/all",
        params={"isDetails": "true"},
        timeout=15
    )

    if r is None:
        return []

    try:

        market_details = r.json()

        market_info_map = {
            x["market"]: x
            for x in market_details
            if x.get("market", "").startswith("KRW-")
        }

        markets = list(market_info_map.keys())

    except Exception as e:

        log.warning("업비트 마켓 상세정보 조회 오류: %s", e)
        return []

    result = []

    for i in range(0, len(markets), 100):

        batch_markets = markets[i:i + 100]

        rr = retry(
            requests.get,
            "https://api.upbit.com/v1/ticker",
            params={"markets": ",".join(batch_markets)},
            timeout=15
        )

        if rr is None:
            continue

        try:
            data = rr.json()
        except Exception:
            continue

        if not isinstance(data, list):
            continue

        for x in data:

            try:

                market = x["market"]
                market_info = market_info_map.get(market, {})

                result.append({
                    "market": market,
                    "current_price": float(x["trade_price"]),
                    "volume_24h": float(x["acc_trade_price_24h"]),
                    "market_status": get_upbit_market_status(market_info)
                })

            except Exception:
                pass

    latest_upbit_markets = [
        x["market"] for x in result
    ]

    return result


# =========================================================
# 업비트 분봉 조회
# =========================================================

def get_upbit_minute_candles(market, unit, count=CANDLE_HISTORY_COUNT):

    endpoint = f"https://api.upbit.com/v1/candles/minutes/{unit}"

    target_count = min(max(int(count), 1), 400)

    rows = []
    to = None

    while len(rows) < target_count:

        batch_count = min(
            target_count - len(rows),
            200
        )

        params = {
            "market": market,
            "count": batch_count
        }

        if to is not None:
            params["to"] = to

        r = retry(
            requests.get,
            endpoint,
            params=params,
            timeout=15
        )

        if r is None:
            break

        try:
            data = r.json()
        except Exception:
            break

        if not isinstance(data, list) or not data:
            break

        for x in data:

            try:

                dt_utc = datetime.strptime(
                    x["candle_date_time_utc"],
                    "%Y-%m-%dT%H:%M:%S"
                ).replace(tzinfo=UTC)

                dt_kst = datetime.strptime(
                    x["candle_date_time_kst"],
                    "%Y-%m-%dT%H:%M:%S"
                ).replace(tzinfo=KST)

                trade_value = x.get("candle_acc_trade_price")

                rows.append({
                    "datetime": dt_kst,
                    "datetime_utc": dt_utc,
                    "open": float(x["opening_price"]),
                    "high": float(x["high_price"]),
                    "low": float(x["low_price"]),
                    "close": float(x["trade_price"]),
                    "trade_value": (
                        float(trade_value)
                        if trade_value is not None
                        else None
                    )
                })

            except Exception:
                pass

        if len(data) < batch_count:
            break

        oldest = min(
            x["candle_date_time_utc"]
            for x in data
        )

        next_to = oldest + "Z"

        if next_to == to:
            break

        to = next_to

    if not rows:
        return pd.DataFrame()

    return (
        pd.DataFrame(rows)
        .sort_values("datetime")
        .drop_duplicates("datetime")
        .tail(target_count)
        .reset_index(drop=True)
    )


def get_upbit_15m_candles(market, count=CANDLE_HISTORY_COUNT):
    return get_upbit_minute_candles(market, 15, count)


def get_upbit_1h_candles(market, count=CANDLE_HISTORY_COUNT):
    return get_upbit_minute_candles(market, 60, count)


def get_upbit_4h_candles(market, count=CANDLE_HISTORY_COUNT):
    return get_upbit_minute_candles(market, 240, count)


# =========================================================
# 거래대금 전용 1시간봉 조회
# =========================================================

def get_upbit_volume_1h_candles(market):

    return get_cached_dataframe(
        market,
        "volume_1h_73",
        lambda: get_upbit_minute_candles(
            market,
            60,
            VOLUME_CANDLE_COUNT
        )
    )


# =========================================================
# 1시간봉으로 -1일, -2일 거래대금 계산
# =========================================================

def calculate_volume_from_1h_candles(market):

    empty_result = {
        "volume_24h": None,
        "volume_prev_day": None,
        "volume_today": None
    }

    df = get_upbit_volume_1h_candles(market)

    if df is None or df.empty:
        return empty_result

    df = (
        df.sort_values("datetime")
        .drop_duplicates("datetime")
        .reset_index(drop=True)
    )

    now = datetime.now(KST)

    current_hour = now.replace(
        minute=0,
        second=0,
        microsecond=0
    )

    period_1d_start = current_hour - timedelta(hours=48)
    period_1d_end = current_hour - timedelta(hours=24)

    period_2d_start = current_hour - timedelta(hours=72)
    period_2d_end = current_hour - timedelta(hours=48)

    df["datetime"] = pd.to_datetime(
        df["datetime"]
    )

    values = pd.to_numeric(
        df["trade_value"],
        errors="coerce"
    )

    df["trade_value"] = values

    def sum_period(start, end):

        selected = df[
            (df["datetime"] >= start)
            & (df["datetime"] < end)
        ]

        if selected.empty:
            return None

        return float(
            selected["trade_value"].fillna(0).sum()
        )

    volume_prev_day = sum_period(
        period_1d_start,
        period_1d_end
    )

    volume_today = sum_period(
        period_2d_start,
        period_2d_end
    )

    return {
        "volume_24h": None,
        "volume_prev_day": volume_prev_day,
        "volume_today": volume_today
    }


# =========================================================
# 업비트 일봉 조회
# =========================================================

def get_upbit_daily_candles(market, count=CANDLE_HISTORY_COUNT):

    endpoint = "https://api.upbit.com/v1/candles/days"

    target_count = min(max(int(count), 1), 400)

    rows = []
    to = None

    while len(rows) < target_count:

        batch_count = min(
            target_count - len(rows),
            200
        )

        params = {
            "market": market,
            "count": batch_count
        }

        if to is not None:
            params["to"] = to

        r = retry(
            requests.get,
            endpoint,
            params=params,
            timeout=15
        )

        if r is None:
            break

        try:
            data = r.json()
        except Exception:
            break

        if not isinstance(data, list) or not data:
            break

        for x in data:

            try:

                trade_price = x.get("candle_acc_trade_price")

                rows.append({
                    "datetime": datetime.strptime(
                        x["candle_date_time_kst"],
                        "%Y-%m-%dT%H:%M:%S"
                    ).replace(tzinfo=KST),

                    "open": float(x["opening_price"]),
                    "high": float(x["high_price"]),
                    "low": float(x["low_price"]),
                    "close": float(x["trade_price"]),

                    "trade_price": (
                        float(trade_price)
                        if trade_price is not None
                        else None
                    ),

                    "trade_value": (
                        float(trade_price)
                        if trade_price is not None
                        else None
                    )
                })

            except Exception:
                pass

        if len(data) < batch_count:
            break

        oldest = min(
            x["candle_date_time_utc"]
            for x in data
        )

        next_to = oldest + "Z"

        if next_to == to:
            break

        to = next_to

    if not rows:
        return pd.DataFrame()

    return (
        pd.DataFrame(rows)
        .sort_values("datetime")
        .drop_duplicates("datetime")
        .tail(target_count)
        .reset_index(drop=True)
    )


# =========================================================
# 현재 캔들 가격 반영
# =========================================================

def update_current_candle(df, current_start, price):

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

def calculate_rsi(df, period=RSI_PERIOD):

    close = pd.to_numeric(
        df["close"],
        errors="coerce"
    )

    delta = close.diff()

    gain = delta.clip(lower=0)
    loss = -delta.clip(upper=0)

    avg_gain = gain.ewm(
        alpha=1 / period,
        adjust=False,
        min_periods=period
    ).mean()

    avg_loss = loss.ewm(
        alpha=1 / period,
        adjust=False,
        min_periods=period
    ).mean()

    rs = avg_gain / avg_loss

    return 100 - (100 / (1 + rs))


# =========================================================
# EMA 계산
# =========================================================

def calculate_ema(df, period):

    return pd.to_numeric(
        df["close"],
        errors="coerce"
    ).ewm(
        span=period,
        adjust=False,
        min_periods=period
    ).mean()


def get_enabled_ema_periods():

    periods = []

    if USE_EMA_5 == "Y":
        periods.append(EMA_FAST_PERIOD)

    if USE_EMA_10 == "Y":
        periods.append(EMA_MIDDLE_PERIOD)

    if USE_EMA_20 == "Y":
        periods.append(EMA_SLOW_PERIOD)

    if USE_EMA_50 == "Y":
        periods.append(EMA_LONG_PERIOD)

    return periods


# =========================================================
# EMA 배열 판정
# =========================================================

def check_ema_alignment_values(values):

    if len(values) < 2:
        return None

    if any(pd.isna(value) for value in values):
        return None

    if all(
        values[i] > values[i + 1]
        for i in range(len(values) - 1)
    ):
        return "bullish"

    if all(
        values[i] < values[i + 1]
        for i in range(len(values) - 1)
    ):
        return "bearish"

    return None


# =========================================================
# EMA 배열 카운팅
# =========================================================

def apply_ema_alignment_counters(df):

    periods = get_enabled_ema_periods()

    directions = []
    counts = []

    previous_direction = None
    count = 0

    for _, row in df.iterrows():

        values = [
            row.get(f"ema_{period}")
            for period in periods
        ]

        direction = check_ema_alignment_values(
            values
        )

        if direction is None:

            count = 0

        elif direction == previous_direction:

            count += 1

        else:

            count = 1

        directions.append(direction)
        counts.append(count)

        previous_direction = direction

    df["ema_alignment_direction"] = directions
    df["ema_alignment_count"] = counts

    return df


# =========================================================
# EMA 크로스 계산
# =========================================================

def apply_ema_bullish_cross_signals(df):

    df["golden_cross"] = False
    df["death_cross"] = False

    for fast_period in EMA_CROSS_FAST_PERIODS:

        for slow_period in EMA_CROSS_SLOW_PERIODS:

            if fast_period == slow_period:
                continue

            fast = df[f"ema_{fast_period}"]
            slow = df[f"ema_{slow_period}"]

            golden = (
                (fast.shift(1) <= slow.shift(1))
                & (fast > slow)
            )

            death = (
                (fast.shift(1) >= slow.shift(1))
                & (fast < slow)
            )

            df[
                f"golden_cross_{fast_period}_{slow_period}"
            ] = golden

            df[
                f"death_cross_{fast_period}_{slow_period}"
            ] = death

            df["golden_cross"] = (
                df["golden_cross"] | golden
            )

            df["death_cross"] = (
                df["death_cross"] | death
            )

    return df


# =========================================================
# 캔들 패턴 분석
# =========================================================

def analyze_previous_current_pattern(df):

    result = []

    if df is None or df.empty:
        return result

    for _, row in df.tail(
        DISPLAY_CANDLE_COUNT
    ).iterrows():

        opening = float(row["open"])
        closing = float(row["close"])
        high = float(row["high"])
        low = float(row["low"])

        change = (
            (closing - opening) / opening * 100
            if opening > 0
            else 0
        )

        body = abs(closing - opening)
        candle_range = high - low

        upper_wick = high - max(opening, closing)
        lower_wick = min(opening, closing) - low

        candle = {

            "start": row["datetime"],

            "open": opening,
            "close": closing,
            "high": high,
            "low": low,

            "change": change,

            "trade_value": row.get("trade_value"),

            "rsi": row.get("rsi"),

            "bullish": closing > opening,
            "bearish": closing < opening,

            "doji": (
                candle_range > 0
                and body <= candle_range * 0.1
            ),

            "hammer": (
                body > 0
                and lower_wick >= body * 2
                and upper_wick <= body
            ),

            "long_candle": (
                candle_range > 0
                and body >= candle_range * 0.7
            ),

            "golden_cross": bool(
                row.get("golden_cross", False)
            ),

            "death_cross": bool(
                row.get("death_cross", False)
            ),

            "ema_alignment_direction": row.get(
                "ema_alignment_direction"
            ),

            "ema_alignment_count": int(
                row.get("ema_alignment_count", 0)
            )
        }

        result.append(candle)

    return result


# =========================================================
# SIGNAL 캔들 분석
# =========================================================

def analyze_signal_candles(df):

    if df is None or df.empty:
        return {}

    df = df.copy()

    df["rsi"] = calculate_rsi(df)

    periods = set([
        EMA_FAST_PERIOD,
        EMA_MIDDLE_PERIOD,
        EMA_SLOW_PERIOD,
        EMA_LONG_PERIOD
    ])

    periods.update(EMA_CROSS_FAST_PERIODS)
    periods.update(EMA_CROSS_SLOW_PERIODS)

    for period in periods:

        df[f"ema_{period}"] = calculate_ema(
            df,
            period
        )

    df = apply_ema_alignment_counters(df)

    df = apply_ema_bullish_cross_signals(df)

    last = df.iloc[-1]

    return {

        "rsi": last.get("rsi"),

        "ema_alignment_direction": last.get(
            "ema_alignment_direction"
        ),

        "ema_alignment_count": int(
            last.get("ema_alignment_count", 0)
        ),

        "last_three_patterns": (
            analyze_previous_current_pattern(df)
        )
    }


# =========================================================
# SIGNAL 체크리스트
# =========================================================

def get_signal_condition_checks(row, analysis):

    direction = analysis.get(
        "ema_alignment_direction"
    )

    count = analysis.get(
        "ema_alignment_count", 0
    )

    rsi = analysis.get("rsi")

    alignment = (

        (
            direction == "bullish"
            and USE_EMA_BULLISH_ALIGNMENT == "Y"
        )

        or

        (
            direction == "bearish"
            and USE_EMA_BEARISH_ALIGNMENT == "Y"
        )
    )

    patterns = analysis.get(
        "last_three_patterns", []
    )

    cross = any(

        candle.get("golden_cross", False)

        or

        candle.get("death_cross", False)

        for candle in patterns
    )

    volume_24h = row.get("volume_24h")
    volume_prev = row.get("volume_prev_day")
    volume_today = row.get("volume_today")

    volume_compare = (

        volume_24h is not None

        and volume_prev is not None

        and volume_today is not None

        and volume_24h > volume_prev

        and volume_prev > volume_today
    )

    return {

        "daily_change": (
            row.get("daily_change", 0)
            > DAILY_CHANGE_MIN
        ),

        "rsi_range": (
            rsi is not None
            and pd.notna(rsi)
            and RSI_RANGE_MIN <= rsi <= RSI_RANGE_MAX
        ),

        "ema_alignment": alignment,

        "ema_alignment_count": (
            alignment
            and 1 <= count <= ALIGNMENT_SIGNAL_MAX_CANDLES
        ),

        "ema_cross": cross,

        "volume_compare": volume_compare
    }


def get_signal_condition_keys():

    keys = []

    if USE_SIGNAL_DAILY_CHANGE == "Y":
        keys.append("daily_change")

    if USE_SIGNAL_RSI_RANGE == "Y":
        keys.append("rsi_range")

    if USE_SIGNAL_EMA_ALIGNMENT == "Y":

        keys.append("ema_alignment")
        keys.append("ema_alignment_count")

    if USE_SIGNAL_EMA_BEARISH_BULLISH == "Y":
        keys.append("ema_cross")

    if USE_SIGNAL_VOLUME_COMPARE == "Y":
        keys.append("volume_compare")

    return keys


# =========================================================
# SIGNAL 최종 판정
# =========================================================

def evaluate_row_signal(row):

    signal_timeframes = []

    condition_keys = get_signal_condition_keys()

    for timeframe in get_active_timeframes():

        analysis = row.get(
            "timeframe_analyses", {}
        ).get(timeframe, {})

        if not analysis:
            continue

        checks = get_signal_condition_checks(
            row,
            analysis
        )

        analysis["signal_checks"] = checks

        if all(
            checks.get(key, False)
            for key in condition_keys
        ):

            signal_timeframes.append(timeframe)

    row["signal_timeframes"] = signal_timeframes

    return bool(signal_timeframes)


# =========================================================
# 업비트 시간봉 조회
# =========================================================

def get_upbit_timeframe_candles(market, timeframe):

    if timeframe == "1d":

        return get_cached_dataframe(
            market,
            timeframe,
            lambda: get_upbit_daily_candles(market)
        )

    return get_cached_dataframe(

        market,

        timeframe,

        lambda: get_upbit_minute_candles(
            market,
            TIMEFRAME_MINUTES[timeframe]
        )
    )


# =========================================================
# 업비트 데이터 업데이트
# =========================================================

def update_upbit():

    global latest_upbit_data
    global latest_upbit_daily_data
    global latest_signal_data

    global latest_upbit_update_time
    global latest_upbit_daily_update_time

    global latest_upbit_btc_volume_24h

    markets = get_upbit_markets()

    if not markets:
        return

    markets.sort(
        key=lambda x: x["volume_24h"],
        reverse=True
    )

    for item in markets:

        if item["market"] == "KRW-BTC":

            latest_upbit_btc_volume_24h = item[
                "volume_24h"
            ]

            break

    result = []
    signals = []

    for rank, item in enumerate(
        markets[:TOP_N],
        start=1
    ):

        try:

            market = item["market"]
            price = item["current_price"]

            daily_df = get_upbit_timeframe_candles(
                market,
                "1d"
            )

            if daily_df.empty:
                continue

            daily_start = get_candle_start(
                datetime.now(KST),
                "1d"
            )

            daily_df = update_current_candle(
                daily_df,
                daily_start,
                price
            )

            if daily_df.iloc[-1]["datetime"] != daily_start:
                continue

            opening = float(
                daily_df.iloc[-1]["open"]
            )

            daily_change = (
                (price - opening) / opening * 100
                if opening > 0
                else 0
            )

            row = dict(item)

            row["rank"] = rank

            row["daily_change"] = daily_change

            volume_data = (
                calculate_volume_from_1h_candles(
                    market
                )
            )

            row["volume_prev_day"] = volume_data.get(
                "volume_prev_day"
            )

            row["volume_today"] = volume_data.get(
                "volume_today"
            )

            row["timeframe_analyses"] = {}

            for timeframe in get_active_timeframes():

                if timeframe == "1d":

                    df = daily_df.copy()

                else:

                    df = get_upbit_timeframe_candles(
                        market,
                        timeframe
                    )

                if df.empty:
                    continue

                current_start = get_candle_start(
                    datetime.now(KST),
                    timeframe
                )

                df = update_current_candle(
                    df,
                    current_start,
                    price
                )

                analysis = analyze_signal_candles(df)

                row["timeframe_analyses"][
                    timeframe
                ] = analysis

            result.append(row)

            if evaluate_row_signal(row):

                signals.append(row)

        except Exception as e:

            log.exception(
                "업비트 종목 분석 오류 | %s | %s",
                item.get("market"),
                e
            )

    latest_upbit_data = result

    latest_upbit_daily_data = result

    latest_signal_data = sorted(

        signals,

        key=lambda x: x["volume_24h"],

        reverse=True
    )

    latest_upbit_update_time = kst()
    latest_upbit_daily_update_time = kst()

    log.info(
        "업비트 업데이트 완료 | 분석=%s | SIGNAL=%s",
        len(result),
        len(signals)
    )


# =========================================================
# OKX BTC 현재 가격
# =========================================================

def get_okx_btc_price():

    response = retry(

        requests.get,

        "https://www.okx.com/api/v5/market/ticker",

        params={
            "instId": "BTC-USDT-SWAP"
        },

        timeout=15
    )

    if response is None:
        return None

    try:

        return float(
            response.json()["data"][0]["last"]
        )

    except Exception:
        return None


# =========================================================
# OKX BTC 캔들 조회
# =========================================================

def get_okx_btc_candles(bar="1H", count=400):

    rows = []

    after = None

    while len(rows) < count:

        limit = min(
            count - len(rows),
            300
        )

        params = {

            "instId": "BTC-USDT-SWAP",

            "bar": bar,

            "limit": str(limit)
        }

        if after is not None:

            params["after"] = after

        endpoint = (

            "https://www.okx.com/api/v5/market/candles"

            if after is None

            else

            "https://www.okx.com/api/v5/market/history-candles"
        )

        response = retry(

            requests.get,

            endpoint,

            params=params,

            timeout=15
        )

        if response is None:
            break

        try:

            data = response.json().get(
                "data", []
            )

        except Exception:
            break

        if not data:
            break

        for x in data:

            try:

                dt = datetime.fromtimestamp(

                    int(x[0]) / 1000,

                    tz=UTC

                ).astimezone(KST)

                rows.append({

                    "datetime": dt,

                    "open": float(x[1]),

                    "high": float(x[2]),

                    "low": float(x[3]),

                    "close": float(x[4]),

                    "trade_value": float(x[7])
                })

            except Exception:
                continue

        next_after = str(
            min(int(x[0]) for x in data)
        )

        if next_after == after:
            break

        after = next_after

    if not rows:
        return pd.DataFrame()

    return (

        pd.DataFrame(rows)

        .sort_values("datetime")

        .drop_duplicates("datetime")

        .tail(count)

        .reset_index(drop=True)
    )


# =========================================================
# OKX 시간봉 재구성
# =========================================================

def aggregate_okx_candles(df, timeframe):

    if df is None or df.empty:
        return pd.DataFrame()

    df = df.copy()

    df["candle_start"] = df["datetime"].apply(

        lambda x: get_candle_start(
            x,
            timeframe
        )
    )

    result = df.groupby(

        "candle_start",

        sort=True

    ).agg({

        "open": "first",

        "high": "max",

        "low": "min",

        "close": "last",

        "trade_value": "sum"
    })

    result = result.reset_index()

    result = result.rename(

        columns={
            "candle_start": "datetime"
        }
    )

    return result.tail(
        CANDLE_HISTORY_COUNT
    ).reset_index(drop=True)


# =========================================================
# OKX BTC 업데이트
# =========================================================

def update_okx():

    global latest_btc_okx_price
    global latest_btc_daily_change
    global latest_btc_timeframe_data
    global latest_btc_volume_data

    price = get_okx_btc_price()

    if price is None:
        return

    active = get_active_timeframes()

    history_count = 400

    if "4h" in active:

        history_count = max(
            history_count,
            CANDLE_HISTORY_COUNT * 4
        )

    if "1d" in active:

        history_count = max(
            history_count,
            CANDLE_HISTORY_COUNT * 24
        )

    df_1h = get_okx_btc_candles(

        "1H",

        history_count
    )

    if df_1h.empty:
        return

    now = datetime.now(KST)

    df_daily = aggregate_okx_candles(
        df_1h,
        "1d"
    )

    daily_change = None

    if not df_daily.empty:

        last_daily = df_daily.iloc[-1]

        if last_daily["datetime"] == get_candle_start(
            now,
            "1d"
        ):

            opening = float(last_daily["open"])

            if opening > 0:

                daily_change = (
                    (price - opening) / opening * 100
                )

    timeframe_data = {}

    for timeframe in active:

        if timeframe == "15m":

            df = get_okx_btc_candles(
                "15m",
                CANDLE_HISTORY_COUNT
            )

        elif timeframe == "1h":

            df = df_1h.tail(
                CANDLE_HISTORY_COUNT
            ).copy()

        elif timeframe == "1d":

            df = df_daily.copy()

        else:

            df = aggregate_okx_candles(
                df_1h,
                timeframe
            )

        if df.empty:
            continue

        df = update_current_candle(

            df,

            get_candle_start(now, timeframe),

            price
        )

        timeframe_data[timeframe] = (
            analyze_signal_candles(df)
        )

    current_hour = now.replace(

        minute=0,

        second=0,

        microsecond=0
    )

    def sum_volume(start, end):

        selected = df_1h[

            (df_1h["datetime"] >= start)

            &

            (df_1h["datetime"] < end)
        ]

        if len(selected) != 24:
            return None

        return float(
            selected["trade_value"].sum()
        )

    latest_btc_volume_data = {

        "volume_24h": sum_volume(

            current_hour - timedelta(hours=24),

            current_hour
        ),

        "volume_prev_day": sum_volume(

            current_hour - timedelta(hours=48),

            current_hour - timedelta(hours=24)
        ),

        "volume_today": sum_volume(

            current_hour - timedelta(hours=72),

            current_hour - timedelta(hours=48)
        )
    }

    latest_btc_okx_price = price

    latest_btc_daily_change = daily_change

    latest_btc_timeframe_data = timeframe_data

    log.info("OKX BTC 업데이트 완료")


# =========================================================
# 전체 데이터 업데이트
# =========================================================

def update_all():

    if not update_lock.acquire(blocking=False):
        return

    try:

        clear_candle_cache()

        if USE_OKX == "Y":

            try:
                update_okx()

            except Exception as e:

                log.exception(
                    "OKX 업데이트 오류: %s",
                    e
                )

        if USE_UPBIT == "Y":

            try:
                update_upbit()

            except Exception as e:

                log.exception(
                    "업비트 업데이트 오류: %s",
                    e
                )

    finally:

        update_lock.release()


# =========================================================
# 거래대금 표시
# =========================================================

def format_volume(value):

    if value is None or pd.isna(value):
        return "-"

    value = float(value)

    if value >= 1_000_000_000_000:

        return f"{value / 1_000_000_000_000:,.2f}조"

    if value >= 100_000_000:

        return f"{value / 100_000_000:,.1f}억"

    if value >= 10_000:

        return f"{value / 10_000:,.1f}만"

    return f"{value:,.0f}"


def format_price(value):

    if value is None or pd.isna(value):
        return "-"

    return f"{float(value):,.8f}".rstrip(
        "0"
    ).rstrip(".")


def format_change(value):

    if value is None or pd.isna(value):
        return "-"

    return f"{float(value):+.2f}%"


def change_class(value):

    if value is None or pd.isna(value):
        return "neutral"

    if value > 0:
        return "positive"

    if value < 0:
        return "negative"

    return "neutral"


# =========================================================
# 캔들 EMA 배열 배지
# =========================================================

def candle_alignment_badge_html(candle):

    direction = candle.get(
        "ema_alignment_direction"
    )

    count = candle.get(
        "ema_alignment_count", 0
    )

    if direction == "bullish":

        return (
            '<span class="ema-bullish-badge">'
            f'정배열 {count}'
            '</span>'
        )

    if direction == "bearish":

        return (
            '<span class="ema-bearish-badge">'
            f'역배열 {count}'
            '</span>'
        )

    return ""


def ema_cross_candle_html(candle):
    return ""


def consecutive_candle_badges_html(candle):
    return ""


def pattern_badges_html(candle):
    return ""


# =========================================================
# 예약매수 상태 표시
# =========================================================

def reservation_status_text(status):

    labels = {

        "pending": "예약 대기",

        "sending": "매수 요청 중",

        "sent": "웹훅 전송 완료",

        "unknown": "주문 확인 필요",

        "cancelled": "예약 취소",

        "skipped": "매수 제외",

        "expired": "예약 만료",

        "failed": "전송 실패"
    }

    return labels.get(
        status,
        ""
    )


# =========================================================
# SIGNAL 전용 매수 버튼
# =========================================================

def buy_buttons_html(market, timeframe, candle):

    start = candle.get("start")

    if start is None:
        return ""

    if not market.startswith("KRW-"):
        return ""

    key = make_buy_key(

        market,

        timeframe,

        start
    )

    end = start + timedelta(

        minutes=TIMEFRAME_MINUTES[timeframe]
    )

    now = datetime.now(KST)

    is_open = start <= now < end

    change = candle.get("change", 0)

    with reservation_lock:

        reservation = dict(
            buy_reservations.get(key, {})
        )

        market_record = dict(
            market_buy_records.get(key, {})
        )

    reservation_status = reservation.get(
        "status"
    )

    market_status = market_record.get(
        "status"
    )

    blocked_statuses = (

        "pending",

        "sending",

        "sent",

        "unknown"
    )

    blocked = (

        reservation_status in blocked_statuses

        or

        market_status in blocked_statuses
    )

    market_disabled = (

        USE_WEBHOOK != "Y"

        or change <= 0

        or blocked
    )

    reserve_disabled = (

        USE_WEBHOOK != "Y"

        or not is_open

        or change <= 0

        or blocked
    )

    market_disabled_attr = (

        "disabled"

        if market_disabled

        else ""
    )

    reserve_disabled_attr = (

        "disabled"

        if reserve_disabled

        else ""
    )

    payload = {

        "market": market,

        "timeframe": timeframe,

        "start": start.isoformat()
    }

    payload_json = html.escape(

        json.dumps(payload),

        quote=True
    )

    key_json = html.escape(

        json.dumps({"key": key}),

        quote=True
    )

    status = (
        reservation_status
        or market_status
    )

    status_text = reservation_status_text(
        status
    )

    status_html = ""

    if status_text:

        status_html = (
            '<div class="buy-status">'
            f'{html.escape(status_text)}'
            '</div>'
        )

    if reservation_status == "pending":

        cancel_disabled = (

            "disabled"

            if not is_open

            else ""
        )

        second_button = f"""
        <button
            class="buy-button cancel-button"
            data-payload="{key_json}"
            onclick="cancelReserveBuy(this)"
            {cancel_disabled}
        >
            예약취소
        </button>
        """

    else:

        second_button = f"""
        <button
            class="buy-button reserve-button"
            data-payload="{payload_json}"
            onclick="reserveBuy(this)"
            {reserve_disabled_attr}
        >
            예약매수
        </button>
        """

    return f"""
    <div class="buy-buttons">

        <button
            class="buy-button market-button"
            data-payload="{payload_json}"
            onclick="marketBuy(this)"
            {market_disabled_attr}
        >
            시장가 매수
        </button>

        {second_button}

        {status_html}

    </div>
    """


# =========================================================
# 캔들 그래픽
# =========================================================

def candle_graph_html(candle):

    opening = float(candle["open"])
    closing = float(candle["close"])
    high = float(candle["high"])
    low = float(candle["low"])

    price_range = high - low

    if price_range <= 0:

        body_top = 47
        body_height = 6

    else:

        body_top = (

            (high - max(opening, closing))

            / price_range

            * 100
        )

        body_height = max(

            abs(closing - opening)

            / price_range

            * 100,

            3
        )

        body_top = min(
            body_top,
            100 - body_height
        )

    color = (

        "#22c55e"

        if closing > opening

        else "#ef4444"

        if closing < opening

        else "#9ca3af"
    )

    return f"""
    <div class="candle-graph">

        <div
            class="candle-wick"
            style="background:{color}"
        ></div>

        <div
            class="candle-body"
            style="
                background:{color};
                top:{body_top}%;
                height:{body_height}%;
            "
        ></div>

    </div>
    """


# =========================================================
# 개별 캔들 HTML
# =========================================================

def candle_card_html(

    candle,

    market,

    timeframe,

    show_buy=False
):

    classes = ["candle-card"]

    if candle.get("golden_cross"):

        classes.append("golden-cross")

    if candle.get("death_cross"):

        classes.append("death-cross")

    class_text = " ".join(classes)

    start = candle.get("start")

    date_text = (

        start.strftime("%m/%d")

        if start is not None

        else "-"
    )

    time_text = (

        start.strftime("%H:%M")

        if start is not None

        else "-"
    )

    change = candle.get("change")

    rsi = candle.get("rsi")

    rsi_text = (

        f"{float(rsi):.1f}"

        if rsi is not None and pd.notna(rsi)

        else "-"
    )

    buy_html = ""

    if show_buy:

        buy_html = buy_buttons_html(

            market,

            timeframe,

            candle
        )

    return f"""
    <div class="{class_text}">

        <div class="candle-date">
            {date_text}
        </div>

        <div class="candle-time">
            {time_text}
        </div>

        {candle_alignment_badge_html(candle)}

        {candle_graph_html(candle)}

        <div class="{change_class(change)} candle-change">
            {format_change(change)}
        </div>

        <div class="candle-rsi">
            RSI {rsi_text}
        </div>

        <div class="candle-volume">
            {format_volume(candle.get("trade_value"))}
        </div>

        {buy_html}

    </div>
    """


# =========================================================
# SIGNAL 체크리스트 HTML
# =========================================================

def signal_checklist_html(analysis):

    if SHOW_SIGNAL_CHECKLIST != "Y":
        return ""

    checks = analysis.get(
        "signal_checks", {}
    )

    labels = {

        "daily_change": "일봉 상승",

        "rsi_range": "RSI 범위",

        "ema_alignment": "EMA 배열",

        "ema_alignment_count": "배열 카운팅",

        "ema_cross": "EMA 크로스",

        "volume_compare": "거래대금 비교"
    }

    result = []

    for key in get_signal_condition_keys():

        if (

            key == "ema_alignment_count"

            and

            USE_SIGNAL_EMA_ALIGNMENT_COUNT_CHECKLIST != "Y"
        ):

            continue

        passed = checks.get(key, False)

        css_class = (

            "positive"

            if passed

            else "negative"
        )

        mark = "✓" if passed else "✕"

        result.append(

            f'<span class="{css_class}">'

            f'{mark} {labels.get(key, key)}'

            '</span>'
        )

    return (

        '<div class="signal-checklist">'

        + " ".join(result)

        + '</div>'
    )


# =========================================================
# 시간봉별 HTML
# =========================================================

def timeframe_html(

    market,

    timeframe,

    analysis,

    show_buy=False
):

    candles = analysis.get(

        "last_three_patterns",

        []
    )

    if not candles:
        return ""

    candle_html = "".join(

        candle_card_html(

            candle,

            market,

            timeframe,

            show_buy=show_buy
        )

        for candle in candles
    )

    return f"""
    <div class="timeframe-section">

        <div class="timeframe-title">

            {get_timeframe_label(timeframe)}

            {get_ema_alignment_badge(analysis)}

        </div>

        {signal_checklist_html(analysis)}

        <div class="candle-list">

            {candle_html}

        </div>

    </div>
    """


# =========================================================
# 종목 보조 정보
# =========================================================

def coin_subline_html(row):

    statuses = row.get(

        "market_status",

        []
    )

    status_html = "".join(

        '<span class="market-warning">'

        + html.escape(str(status))

        + '</span>'

        for status in statuses
    )

    change = row.get("daily_change")

    return f"""
    <div class="coin-subline">

        <span>
            {format_price(row.get("current_price"))}원
        </span>

        <span class="{change_class(change)}">

            {format_change(change)}

        </span>

        {status_html}

    </div>
    """


# =========================================================
# 업비트 종목 카드
# =========================================================

def coin_card_html(row, signal=False):

    market = row["market"]

    coin = html.escape(

        market.replace("KRW-", "", 1)
    )

    analyses = row.get(

        "timeframe_analyses",

        {}
    )

    signal_timeframes = row.get(

        "signal_timeframes",

        []
    )

    sections = []

    for timeframe in get_active_timeframes():

        analysis = analyses.get(
            timeframe
        )

        if not analysis:
            continue

        show_buy = (

            signal

            and timeframe in signal_timeframes
        )

        sections.append(

            timeframe_html(

                market,

                timeframe,

                analysis,

                show_buy=show_buy
            )
        )

    section_html = "".join(sections)

    return f"""
    <div class="coin-card">

        <div class="coin-header">

            <div class="coin-name">

                {row.get("rank", "-")}. {coin}

            </div>

            <div class="coin-volume">

                {format_volume(row.get("volume_24h"))}

            </div>

        </div>

        {coin_subline_html(row)}

        <div class="volume-history">

            <span>
                24H {format_volume(row.get("volume_24h"))}
            </span>

            <span>
                -1일 {format_volume(row.get("volume_prev_day"))}
            </span>

            <span>
                -2일 {format_volume(row.get("volume_today"))}
            </span>

        </div>

        {section_html}

    </div>
    """


# =========================================================
# OKX BTC HTML
# =========================================================

def btc_html():

    if latest_btc_okx_price is None:

        return """
        <div class="coin-card">

            <div class="coin-name">
                BTC / OKX
            </div>

            <div class="empty">
                BTC 데이터 조회 대기 중
            </div>

        </div>
        """

    sections = []

    for timeframe in get_active_timeframes():

        analysis = latest_btc_timeframe_data.get(
            timeframe
        )

        if not analysis:
            continue

        sections.append(

            timeframe_html(

                "BTC-USDT-SWAP",

                timeframe,

                analysis,

                show_buy=False
            )
        )

    section_html = "".join(sections)

    return f"""
    <div class="coin-card btc-card">

        <div class="coin-header">

            <div class="coin-name">
                BTC / OKX
            </div>

            <div class="coin-volume">

                ${format_price(latest_btc_okx_price)}

            </div>

        </div>

        <div class="coin-subline">

            <span class="{change_class(latest_btc_daily_change)}">

                {format_change(latest_btc_daily_change)}

            </span>

        </div>

        <div class="volume-history">

            <span>
                24H {format_volume(latest_btc_volume_data.get("volume_24h"))} USDT
            </span>

            <span>
                -1일 {format_volume(latest_btc_volume_data.get("volume_prev_day"))}
            </span>

            <span>
                -2일 {format_volume(latest_btc_volume_data.get("volume_today"))}
            </span>

        </div>

        {section_html}

    </div>
    """


# =========================================================
# 예약매수 관리 HTML
# =========================================================

def reservation_list_html():

    with reservation_lock:

        reservations = [

            (key, dict(item))

            for key, item in buy_reservations.items()

            if item.get("status") in (

                "pending",

                "sending",

                "unknown"
            )
        ]

    if not reservations:
        return ""

    result = []

    for key, item in reservations:

        market = html.escape(
            item.get("market", "")
        )

        timeframe = html.escape(
            get_timeframe_label(
                item.get("timeframe", "")
            )
        )

        status = item.get("status")

        end = datetime.fromisoformat(
            item["end"]
        )

        end_text = end.astimezone(KST).strftime(
            "%m/%d %H:%M:%S"
        )

        key_json = html.escape(

            json.dumps({"key": key}),

            quote=True
        )

        cancel_html = ""

        if (

            status == "pending"

            and datetime.now(KST) < end
        ):

            cancel_html = f"""
            <button
                class="buy-button cancel-button"
                data-payload="{key_json}"
                onclick="cancelReserveBuy(this)"
            >
                예약취소
            </button>
            """

        result.append(f"""
        <div class="reservation-row">

            <div>

                <strong>{market}</strong>

                <span>{timeframe}</span>

                <div class="reservation-info">

                    마감 {end_text}

                    · {reservation_status_text(status)}

                </div>

            </div>

            {cancel_html}

        </div>
        """)

    return (

        '<div class="section-title">예약매수 관리</div>'

        '<div class="reservation-list">'

        + "".join(result)

        + '</div>'
    )


# =========================================================
# 대시보드 CSS
# =========================================================

DASHBOARD_CSS = """
* {
    box-sizing: border-box;
}

body {
    margin: 0;
    padding: 12px;
    background: #0b1018;
    color: #e5e7eb;
    font-family: Arial, sans-serif;
    font-size: 13px;
}

.container {
    max-width: 1100px;
    margin: auto;
}

.header {
    padding: 14px 0;
}

.header-title {
    font-size: 23px;
    font-weight: bold;
    color: #f9fafb;
}

.update-time {
    color: #94a3b8;
    font-size: 11px;
    margin-top: 7px;
}

.condition-text {
    color: #94a3b8;
    font-size: 11px;
    margin-top: 6px;
}

.section-title {
    margin: 20px 0 10px;
    font-size: 16px;
    font-weight: bold;
    color: #f8fafc;
}

.coin-card {
    background: #151c28;
    border: 1px solid #273244;
    border-radius: 9px;
    padding: 12px;
    margin-bottom: 12px;
}

.btc-card {
    border-color: #475569;
}

.coin-header {
    display: flex;
    justify-content: space-between;
    align-items: center;
}

.coin-name {
    font-size: 16px;
    font-weight: bold;
}

.coin-volume {
    font-size: 14px;
    font-weight: bold;
}

.coin-subline {
    display: flex;
    gap: 8px;
    align-items: center;
    flex-wrap: wrap;
    margin-top: 7px;
}

.positive {
    color: #22c55e;
}

.negative {
    color: #ef4444;
}

.neutral {
    color: #94a3b8;
}

.market-warning {
    color: #fbbf24;
    background: #422d10;
    padding: 3px 6px;
    border-radius: 4px;
    font-size: 10px;
}

.volume-history {
    display: flex;
    flex-wrap: wrap;
    gap: 10px;
    font-size: 10px;
    color: #94a3b8;
    margin: 9px 0;
}

.timeframe-section {
    margin-top: 12px;
}

.timeframe-title {
    display: flex;
    align-items: center;
    gap: 8px;
    font-size: 12px;
    font-weight: bold;
    margin-bottom: 8px;
}

.candle-list {
    display: flex;
    gap: 7px;
}

.candle-card {
    flex: 1;
    min-width: 0;
    background: #0f1621;
    border: 1px solid #303b4d;
    border-radius: 6px;
    padding: 8px 4px;
    text-align: center;
}

.golden-cross {
    border: 2px solid #22c55e;
}

.death-cross {
    border: 2px solid #ef4444;
}

.candle-date {
    color: #94a3b8;
    font-size: 10px;
}

.candle-time {
    color: #cbd5e1;
    font-size: 11px;
    margin: 3px 0;
}

.candle-graph {
    position: relative;
    width: 24px;
    height: 65px;
    margin: 12px auto;
}

.candle-wick {
    position: absolute;
    width: 2px;
    height: 100%;
    left: 11px;
}

.candle-body {
    position: absolute;
    width: 18px;
    left: 3px;
    border-radius: 1px;
}

.candle-change {
    font-size: 13px;
    font-weight: bold;
}

.candle-rsi {
    color: #cbd5e1;
    font-size: 10px;
    margin-top: 5px;
}

.candle-volume {
    color: #94a3b8;
    font-size: 11px;
    margin-top: 5px;
}

.ema-alignment-badge {
    font-size: 10px;
}

.ema-bullish-badge {
    color: #22c55e;
    font-size: 10px;
}

.ema-bearish-badge {
    color: #ef4444;
    font-size: 10px;
}

.signal-checklist {
    display: flex;
    flex-wrap: wrap;
    gap: 7px;
    font-size: 10px;
    margin-bottom: 8px;
}

.buy-buttons {
    display: flex;
    flex-direction: column;
    gap: 5px;
    margin-top: 9px;
}

.buy-button {
    display: block;
    width: 100%;
    min-height: 28px;
    padding: 5px 2px;
    border: none;
    border-radius: 4px;
    color: white;
    font-size: 11px;
    font-weight: bold;
    cursor: pointer;
}

.market-button {
    background: #15803d;
}

.reserve-button {
    background: #2563eb;
}

.cancel-button {
    background: #b91c1c;
}

.buy-button:disabled {
    background: #303744;
    color: #687386;
    cursor: not-allowed;
}

.buy-status {
    color: #fbbf24;
    font-size: 9px;
    overflow-wrap: anywhere;
}

.reservation-list {
    background: #151c28;
    border: 1px solid #273244;
    border-radius: 8px;
    padding: 10px;
}

.reservation-row {
    display: flex;
    justify-content: space-between;
    align-items: center;
    gap: 10px;
    padding: 9px 0;
    border-bottom: 1px solid #273244;
}

.reservation-row:last-child {
    border-bottom: none;
}

.reservation-row .buy-button {
    width: 80px;
}

.reservation-info {
    color: #94a3b8;
    font-size: 10px;
    margin-top: 5px;
}

.webhook-on {
    color: #22c55e;
}

.webhook-off {
    color: #ef4444;
}

.empty {
    padding: 20px;
    color: #94a3b8;
    text-align: center;
}
"""


# =========================================================
# 대시보드 JavaScript
# =========================================================

DASHBOARD_JS = """
let buyRequestRunning = false;

let refreshTimer = null;


function scheduleRefresh() {

    clearTimeout(refreshTimer);

    refreshTimer = setTimeout(function() {

        if (!buyRequestRunning) {

            window.location.reload();

        } else {

            scheduleRefresh();
        }

    }, 60000);
}


async function sendBuyRequest(
    button,
    endpoint,
    confirmMessage
) {

    if (buyRequestRunning) {
        return;
    }

    if (button.disabled) {
        return;
    }

    if (!window.confirm(confirmMessage)) {
        return;
    }

    buyRequestRunning = true;

    button.disabled = true;

    clearTimeout(refreshTimer);

    try {

        const payload = JSON.parse(
            button.dataset.payload
        );

        const response = await fetch(endpoint, {

            method: "POST",

            headers: {
                "Content-Type": "application/json"
            },

            body: JSON.stringify(payload)
        });

        const result = await response.json();

        if (!response.ok) {

            throw new Error(

                typeof result.detail === "string"

                ? result.detail

                : "요청 처리 실패"
            );
        }

        alert(

            result.message

            || "요청 처리 완료"
        );

    } catch (error) {

        alert(

            error.message

            || "요청 결과를 확인할 수 없습니다."
        );

    } finally {

        buyRequestRunning = false;

        window.location.reload();
    }
}


function marketBuy(button) {

    sendBuyRequest(

        button,

        "/api/market-buy",

        "현재 캔들 상승률을 손절폭으로 적용하여 시장가 매수하시겠습니까?"
    );
}


function reserveBuy(button) {

    sendBuyRequest(

        button,

        "/api/reserve-buy",

        "캔들 마감 후 양봉이면 시장가 매수하도록 예약하시겠습니까?"
    );
}


function cancelReserveBuy(button) {

    sendBuyRequest(

        button,

        "/api/cancel-reserve-buy",

        "예약매수를 취소하시겠습니까?"
    );
}


scheduleRefresh();
"""


# =========================================================
# 대시보드
# =========================================================

@app.get("/", response_class=HTMLResponse)
def dashboard():

    signal_rows = list(
        latest_signal_data
    )

    ranking_rows = list(
        latest_upbit_data
    )

    signal_html = "".join(

        coin_card_html(

            row,

            signal=True
        )

        for row in signal_rows
    )

    if not signal_html:

        signal_html = """
        <div class="empty">

            조건을 충족한 SIGNAL 종목이 없습니다.

        </div>
        """

    ranking_html = ""

    if SHOW_TOP_LIST == "Y":

        ranking_cards = "".join(

            coin_card_html(

                row,

                signal=False
            )

            for row in ranking_rows
        )

        ranking_html = f"""
        <div class="section-title">

            TOP {TOP_N}

        </div>

        {ranking_cards}
        """

    webhook_class = (

        "webhook-on"

        if USE_WEBHOOK == "Y"

        else "webhook-off"
    )

    webhook_text = (

        "ON"

        if USE_WEBHOOK == "Y"

        else "OFF"
    )

    timeframe_text = " / ".join(

        get_timeframe_label(timeframe)

        for timeframe in get_active_timeframes()
    )

    ema_text = html.escape(

        get_ema_condition_text()
    )

    return f"""
    <!DOCTYPE html>

    <html lang="ko">

    <head>

        <meta charset="UTF-8">

        <meta
            name="viewport"
            content="width=device-width, initial-scale=1.0"
        >

        <title>SIGNAL CENTER</title>

        <style>

            {DASHBOARD_CSS}

        </style>

    </head>

    <body>

        <div class="container">

            <div class="header">

                <div class="header-title">

                    SIGNAL CENTER

                </div>

                <div class="update-time">

                    업데이트 : {latest_upbit_update_time}

                </div>

                <div class="condition-text">

                    시간봉 : {timeframe_text}

                </div>

                <div class="condition-text">

                    {ema_text}

                </div>

                <div class="condition-text">

                    웹훅 매수 :

                    <span class="{webhook_class}">

                        {webhook_text}

                    </span>

                </div>

            </div>

            {btc_html()}

            {reservation_list_html()}

            <div class="section-title">

                SIGNAL ({len(signal_rows)})

            </div>

            {signal_html}

            {ranking_html}

        </div>

        <script>

            {DASHBOARD_JS}

        </script>

    </body>

    </html>
    """


# =========================================================
# 스케줄러
# =========================================================

def scheduler_loop():

    schedule.every(

        UPDATE_MINUTES

    ).minutes.do(update_all)

    while True:

        try:

            schedule.run_pending()

        except Exception as e:

            log.exception(

                "스케줄러 오류: %s",

                e
            )

        time.sleep(1)


# =========================================================
# 서버 시작
# =========================================================

@app.on_event("startup")
def startup_event():

    load_buy_reservations()

    threading.Thread(

        target=reservation_monitor,

        daemon=True,

        name="reservation-monitor"

    ).start()

    threading.Thread(

        target=update_all,

        daemon=True,

        name="initial-update"

    ).start()

    threading.Thread(

        target=scheduler_loop,

        daemon=True,

        name="scheduler"

    ).start()

    log.info(

        "SIGNAL CENTER 시작 | 웹훅=%s",

        USE_WEBHOOK
    )


# =========================================================
# 서버 실행
# =========================================================

if __name__ == "__main__":

    uvicorn.run(

        app,

        host="0.0.0.0",

        port=8000
    )
