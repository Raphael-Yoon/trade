#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
국내 주식 관심종목 시간단위 텔레그램 시세 알림기 (개발2팀)
- 대상: 코스피, 코스닥 + 보유종목 4개 + 관심종목 9개 (총 15개)
- 실행: 평일 09:00 ~ 15:00 매시 정각 + 15:30 장마감 (총 8회), 한국 휴장일 자동 건너뜀
- 사용법:
    python kr_stock_telegram_alert.py            # 정규장 시간대·휴장일 자동 판별 후 발송
    python kr_stock_telegram_alert.py --dry-run  # 텔레그램 미발송, 메시지 미리보기
    python kr_stock_telegram_alert.py --force    # 시간대/휴장일 무관 즉시 발송
"""

import argparse
import os
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple
from zoneinfo import ZoneInfo

import requests

TRADE_DIR = Path(__file__).resolve().parent
ENV_PATH = TRADE_DIR / ".env"

TZ_KST = ZoneInfo("Asia/Seoul")

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
    )
}

# 모니터링 대상 (필요 시 자유롭게 추가/수정)
WATCHLIST: List[Dict[str, str]] = [
    # 지수 (2)
    {"code": "KOSPI", "label": "코스피", "kind": "index"},
    {"code": "KOSDAQ", "label": "코스닥", "kind": "index"},
    # 보유종목 (4)
    {"code": "005930", "label": "삼성전자", "kind": "stock", "group": "holding"},
    {"code": "000660", "label": "SK하이닉스", "kind": "stock", "group": "holding"},
    {"code": "017670", "label": "SK텔레콤", "kind": "stock", "group": "holding"},
    {"code": "033640", "label": "네패스", "kind": "stock", "group": "holding"},
    # 관심종목 (9)
    {"code": "443060", "label": "HD현대마린솔루션", "kind": "stock", "group": "watch"},
    {"code": "071970", "label": "HD현대마린엔진", "kind": "stock", "group": "watch"},
    {"code": "329180", "label": "HD현대중공업", "kind": "stock", "group": "watch"},
    {"code": "004170", "label": "신세계", "kind": "stock", "group": "watch"},
    {"code": "278470", "label": "에이피알", "kind": "stock", "group": "watch"},
    {"code": "033100", "label": "제룡전기", "kind": "stock", "group": "watch"},
    {"code": "272210", "label": "한화시스템", "kind": "stock", "group": "watch"},
    {"code": "082740", "label": "한화엔진", "kind": "stock", "group": "watch"},
    {"code": "042660", "label": "한화오션", "kind": "stock", "group": "watch"},
]


def log(msg: str) -> None:
    now_kst = datetime.now(TZ_KST).strftime("%Y-%m-%d %H:%M:%S")
    print(f"[{now_kst}] {msg}", flush=True)


def load_env(env_path: Path) -> None:
    """trade/.env 환경변수 로드"""
    if not env_path.exists():
        return
    try:
        for raw_line in env_path.read_text(encoding="utf-8").splitlines():
            line = raw_line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, val = line.split("=", 1)
            key = key.strip()
            val = val.strip().strip('"').strip("'")
            if key and key not in os.environ:
                os.environ[key] = val
    except Exception as e:
        log(f".env 로드 경고: {e}")


def safe_float(val: Any) -> Optional[float]:
    if val is None:
        return None
    try:
        cleaned = str(val).replace(",", "").replace("%", "").strip()
        if not cleaned or cleaned.upper() == "N/A":
            return None
        return float(cleaned)
    except Exception:
        return None


def is_kr_regular_alert_window(kst_now: datetime) -> bool:
    """한국 평일 정규장 알림 시간대 (09:00 ~ 15:35 KST) 여부"""
    if kst_now.weekday() >= 5:
        return False
    hhmm = kst_now.hour * 100 + kst_now.minute
    return 900 <= hhmm <= 1535


def fetch_quote(item: Dict[str, str], session: requests.Session) -> Dict[str, Any]:
    """네이버 증권 국내 지수/종목 실시간 시세 조회"""
    code = item["code"]
    kind = item["kind"]
    endpoint = "index" if kind == "index" else "stock"
    url = f"https://m.stock.naver.com/api/{endpoint}/{code}/basic"

    last_err = None
    for _ in range(2):
        try:
            resp = session.get(url, headers=HEADERS, timeout=6)
            if resp.status_code != 200:
                last_err = f"HTTP {resp.status_code}"
                continue
            data = resp.json()
            close_price = safe_float(data.get("closePrice"))
            ratio = safe_float(data.get("fluctuationsRatio"))
            market_status = str(data.get("marketStatus") or "").upper()
            local_traded_at = str(data.get("localTradedAt") or "")
            over = data.get("overMarketPriceInfo") or {}

            over_price = safe_float(over.get("overPrice"))
            over_ratio = safe_float(over.get("fluctuationsRatio"))
            over_session = str(over.get("tradingSessionType") or "").upper()
            over_status = str(over.get("overMarketStatus") or "").upper()
            over_traded_at = str(over.get("localTradedAt") or "")

            return {
                **item,
                "ok": close_price is not None,
                "price": close_price,
                "ratio": ratio,
                "market_status": market_status,
                "local_traded_at": local_traded_at,
                "over_price": over_price,
                "over_ratio": over_ratio,
                "over_session": over_session,
                "over_status": over_status,
                "over_traded_at": over_traded_at,
                "error": None if close_price is not None else "시세 누락",
            }
        except Exception as e:
            last_err = str(e)

    return {
        **item,
        "ok": False,
        "price": None,
        "ratio": None,
        "market_status": "",
        "local_traded_at": "",
        "over_price": None,
        "over_ratio": None,
        "over_session": "",
        "over_status": "",
        "over_traded_at": "",
        "error": last_err or "조회 실패",
    }


def is_kr_trading_day(quotes: List[Dict[str, Any]], kst_now: datetime) -> bool:
    """코스피/코스닥 거래 타임스탬프로 한국 휴장일 여부 판별"""
    today_kst = kst_now.strftime("%Y-%m-%d")
    indices = [q for q in quotes if q["kind"] == "index" and q["ok"]]
    if not indices:
        return True  # 조회 장애 시 휴장일 오판 방지

    for q in indices:
        if q["market_status"] == "OPEN":
            return True
        if q["local_traded_at"].startswith(today_kst):
            return True
    return False


def pick_display_quote(
    q: Dict[str, Any], index_is_open: bool, today_kst: str
) -> Tuple[Optional[float], Optional[float], str]:
    """세션 상태에 맞는 표시 가격/등락률 선택 (정규장 > NXT 프리마켓 > NXT 애프터마켓 > 장마감)"""
    if not q["ok"]:
        return None, None, "ERROR"

    if q["kind"] == "index":
        return q["price"], q["ratio"], "OPEN" if q["market_status"] == "OPEN" else "CLOSE"

    if index_is_open:
        return q["price"], q["ratio"], "OPEN"

    # NXT 프리마켓 (08:00~08:50 OPEN 및 08:50~08:59 PREOPEN 구간 당일 체결가 유지)
    if (
        q["over_session"] == "PRE_MARKET"
        and q["over_price"] is not None
        and (
            q["over_status"] == "OPEN"
            or (q["market_status"] == "PREOPEN" and q["over_traded_at"].startswith(today_kst))
        )
    ):
        return q["over_price"], q["over_ratio"], "PRE_MARKET"

    # NXT 애프터마켓 (15:40~20:00 OPEN 구간)
    if (
        q["over_session"] == "AFTER_MARKET"
        and q["over_status"] == "OPEN"
        and q["over_price"] is not None
    ):
        return q["over_price"], q["over_ratio"], "AFTER_MARKET"

    return q["price"], q["ratio"], "CLOSE"


def format_line(q: Dict[str, Any], price: Optional[float], ratio: Optional[float]) -> str:
    label = q["label"]

    if price is None:
        return f"⚪ {label}: 조회 실패"

    if ratio is None:
        icon = "⚪"
        ratio_str = "N/A"
    elif ratio > 0:
        icon = "🔴"
        ratio_str = f"+{ratio:.2f}%"
    elif ratio < 0:
        icon = "🔵"
        ratio_str = f"{ratio:.2f}%"
    else:
        icon = "⚪"
        ratio_str = "0.00%"

    price_str = f"{price:,.2f}" if q["kind"] == "index" else f"{int(round(price)):,}원"
    return f"{icon} {label}: <b>{price_str}</b> ({ratio_str})"


def build_message(quotes: List[Dict[str, Any]], kst_now: datetime) -> str:
    today_kst = kst_now.strftime("%Y-%m-%d")
    indices = [q for q in quotes if q["kind"] == "index"]
    index_is_open = any(q["market_status"] == "OPEN" for q in indices if q["ok"])

    def prepare_group(items: List[Dict[str, Any]]):
        entries = []
        for q in items:
            price, ratio, mode = pick_display_quote(q, index_is_open, today_kst)
            entries.append((q, price, ratio, mode))
        entries.sort(
            key=lambda e: (e[2] is None, -(e[2] if e[2] is not None else 0.0))
        )
        return entries

    holding_entries = prepare_group(
        [q for q in quotes if q["kind"] == "stock" and q.get("group") == "holding"]
    )
    watch_entries = prepare_group(
        [q for q in quotes if q["kind"] == "stock" and q.get("group") != "holding"]
    )

    all_modes = [e[3] for e in holding_entries + watch_entries]
    if index_is_open:
        session_badge = "정규장"
        index_header = "<b>[지수]</b>"
    elif "PRE_MARKET" in all_modes:
        session_badge = "프리마켓"
        index_header = "<b>[지수 · 전일종가]</b>"
    elif "AFTER_MARKET" in all_modes:
        session_badge = "애프터마켓"
        index_header = "<b>[지수 · 장마감]</b>"
    else:
        session_badge = "장마감"
        index_header = "<b>[지수]</b>"

    index_lines = [format_line(q, q["price"], q["ratio"]) for q in indices]
    holding_lines = [format_line(e[0], e[1], e[2]) for e in holding_entries]
    watch_lines = [format_line(e[0], e[1], e[2]) for e in watch_entries]

    time_str = kst_now.strftime("%m/%d %H:%M KST")
    lines = [
        f"<b>🇰🇷 국내주식 시세 알림</b> ({time_str} · {session_badge})",
        "",
        index_header,
        *index_lines,
        "",
        "<b>[보유종목]</b>",
        *holding_lines,
        "",
        "<b>[관심종목]</b>",
        *watch_lines,
    ]
    return "\n".join(lines)


def send_telegram(html_text: str, token: str, chat_id: str) -> bool:
    url = f"https://api.telegram.org/bot{token}/sendMessage"
    payload = {
        "chat_id": chat_id,
        "text": html_text,
        "parse_mode": "HTML",
        "disable_web_page_preview": True,
    }
    resp = requests.post(url, json=payload, timeout=10)
    if resp.status_code == 200 and resp.json().get("ok", False):
        return True
    log(f"텔레그램 발송 실패 (HTTP {resp.status_code}): {resp.text}")
    return False


def main() -> int:
    parser = argparse.ArgumentParser(description="국내 주식 관심종목 시간단위 텔레그램 알림")
    parser.add_argument("--dry-run", action="store_true", help="텔레그램 발송 없이 출력만 확인")
    parser.add_argument("--force", action="store_true", help="정규장 시간/휴장일 체크 무시하고 즉시 발송")
    args = parser.parse_args()

    load_env(ENV_PATH)

    kst_now = datetime.now(TZ_KST)

    if not args.dry_run and not args.force and not is_kr_regular_alert_window(kst_now):
        log(f"국내 정규장 알림 시간대 외 ({kst_now.strftime('%Y-%m-%d %H:%M KST')}) — 건너뜀")
        return 0

    # 09:00 정각 개장 동시호가 체결 반영 대기 (스케줄 실행 시만)
    if not args.dry_run and not args.force and kst_now.hour == 9 and kst_now.minute == 0 and kst_now.second < 10:
        time.sleep(10 - kst_now.second)
        kst_now = datetime.now(TZ_KST)

    with requests.Session() as session:
        with ThreadPoolExecutor(max_workers=6) as executor:
            quotes = list(executor.map(lambda it: fetch_quote(it, session), WATCHLIST))

        # 09:00 직후 첫 조회에서 아직 전일 타임스탬프인 경우 5초 후 1회 재확인
        if (
            not args.dry_run
            and not args.force
            and kst_now.hour == 9
            and kst_now.minute == 0
            and not is_kr_trading_day(quotes, kst_now)
        ):
            time.sleep(5)
            with ThreadPoolExecutor(max_workers=6) as executor:
                quotes = list(executor.map(lambda it: fetch_quote(it, session), WATCHLIST))

    if not args.dry_run and not args.force and not is_kr_trading_day(quotes, kst_now):
        log(f"국내 휴장일 감지 ({kst_now.strftime('%Y-%m-%d KST')}) — 건너뜀")
        return 0

    msg = build_message(quotes, kst_now)

    if args.dry_run:
        print(msg)
        return 0

    token = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
    chat_id = os.getenv("TELEGRAM_CHAT_ID", "").strip()
    if not token or not chat_id:
        log("TELEGRAM_BOT_TOKEN 또는 TELEGRAM_CHAT_ID가 설정되지 않았습니다.")
        return 1

    ok = send_telegram(msg, token, chat_id)
    if ok:
        log(f"텔레그램 발송 완료 (총 {len(quotes)}개 항목)")
        return 0
    return 1


if __name__ == "__main__":
    sys.exit(main())
