#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
미국 주식 관심종목 시간단위 텔레그램 시세 알림기 (개발2팀)
- 대상: 나스닥 종합, 필라델피아 반도체 + 관심종목 12개 (총 14개)
- 실행: 미국 정규장 시간대(뉴욕 기준 평일 09:00~16:00 ET, 겨울 KST 23:00~06:00 / 서머타임 KST 22:00~05:00) 매시 정각
- 서머타임(EST/EDT) 및 미국 휴장일 자동 판별
- 사용법:
    python us_stock_telegram_alert.py            # 정규장 시간대 자동 판별 후 발송
    python us_stock_telegram_alert.py --dry-run  # 텔레그램 미발송, 메시지 미리보기
    python us_stock_telegram_alert.py --force    # 시간대/휴장일 무관 즉시 발송
"""

import argparse
import os
import sys
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple
from zoneinfo import ZoneInfo

import requests

TRADE_DIR = Path(__file__).resolve().parent
ENV_PATH = TRADE_DIR / ".env"

TZ_NY = ZoneInfo("America/New_York")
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
    {"symbol": ".IXIC", "ticker": "IXIC", "label": "나스닥 종합", "kind": "index"},
    {"symbol": ".SOX", "ticker": "SOX", "label": "필라델피아 반도체", "kind": "index"},
    # 개별 종목 (12)
    {"symbol": "NVDA.O", "ticker": "NVDA", "label": "엔비디아", "kind": "stock"},
    {"symbol": "TSM", "ticker": "TSM", "label": "TSMC", "kind": "stock"},
    {"symbol": "MU.O", "ticker": "MU", "label": "마이크론", "kind": "stock"},
    {"symbol": "AMD.O", "ticker": "AMD", "label": "AMD", "kind": "stock"},
    {"symbol": "INTC.O", "ticker": "INTC", "label": "인텔", "kind": "stock"},
    {"symbol": "SKHY.O", "ticker": "SKHY", "label": "SK하이닉스", "kind": "stock"},
    {"symbol": "META.O", "ticker": "META", "label": "메타", "kind": "stock"},
    {"symbol": "GOOG.O", "ticker": "GOOG", "label": "알파벳 C", "kind": "stock"},
    {"symbol": "AAPL.O", "ticker": "AAPL", "label": "애플", "kind": "stock"},
    {"symbol": "CRWV.O", "ticker": "CRWV", "label": "코어위브", "kind": "stock"},
    {"symbol": "ANT.O", "ticker": "ANT", "label": "앤트로픽", "kind": "stock"},
    {"symbol": "AGNC.O", "ticker": "AGNC", "label": "AGNC", "kind": "stock"},
]


def log(msg: str) -> None:
    now_kst = datetime.now(TZ_KST).strftime("%Y-%m-%d %H:%M:%S")
    print(f"[{now_kst}] {msg}", flush=True)


def load_env(env_path: Path) -> None:
    """trade/.env 환경변수 로드 (python-dotenv 미설치 환경 호환)"""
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


def is_us_regular_alert_window(ny_now: datetime) -> bool:
    """뉴욕 현지 기준 평일 09:00 ~ 16:59 ET(정각 실행 기준 09:00~16:00 ET) 여부"""
    return ny_now.weekday() < 5 and 9 <= ny_now.hour <= 16


def fetch_quote(item: Dict[str, str], session: requests.Session) -> Dict[str, Any]:
    """네이버 증권 해외 지수/종목 실시간 시세 조회"""
    symbol = item["symbol"]
    kind = item["kind"]
    endpoint = "index" if kind == "index" else "stock"
    url = f"https://api.stock.naver.com/{endpoint}/{symbol}/basic"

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


def is_us_trading_day(quotes: List[Dict[str, Any]], ny_now: datetime) -> bool:
    """실제 거래 타임스탬프로 미국 휴장일 여부 판별"""
    today_ny = ny_now.strftime("%Y-%m-%d")
    stocks = [q for q in quotes if q["kind"] == "stock" and q["ok"]]
    if not stocks:
        return True  # 조회 장애 시 휴장일 오판 방지

    for q in stocks:
        if q["market_status"] == "OPEN":
            return True
        if q["local_traded_at"].startswith(today_ny):
            return True
        if q["over_status"] == "OPEN" and q["over_traded_at"].startswith(today_ny):
            return True
    return False


def pick_display_quote(q: Dict[str, Any]) -> Tuple[Optional[float], Optional[float], str]:
    """세션 상태에 맞는 표시 가격/등락률 선택 (정규장 > 개장전 프리마켓 > 정규장 마감)"""
    if not q["ok"]:
        return None, None, "ERROR"

    if q["kind"] == "index":
        return q["price"], q["ratio"], "OPEN" if q["market_status"] == "OPEN" else "CLOSE"

    if q["market_status"] == "OPEN":
        return q["price"], q["ratio"], "OPEN"

    if (
        q["over_session"] == "PRE_MARKET"
        and q["over_status"] == "OPEN"
        and q["over_price"] is not None
    ):
        return q["over_price"], q["over_ratio"], "PRE_MARKET"

    return q["price"], q["ratio"], "CLOSE"


def format_line(q: Dict[str, Any], price: Optional[float], ratio: Optional[float]) -> str:
    label = q["label"]
    ticker = q["ticker"]
    display_name = (
        label
        if q["kind"] == "index" or label.upper() == ticker.upper()
        else f"{label} ({ticker})"
    )

    if price is None:
        return f"⚪ {display_name}: 조회 실패"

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

    price_str = f"{price:,.2f}" if q["kind"] == "index" else f"${price:,.2f}"
    return f"{icon} {display_name}: <b>{price_str}</b> ({ratio_str})"


def build_message(quotes: List[Dict[str, Any]], kst_now: datetime) -> str:
    indices = [q for q in quotes if q["kind"] == "index"]
    stocks = [q for q in quotes if q["kind"] == "stock"]

    stock_entries = []
    for q in stocks:
        price, ratio, mode = pick_display_quote(q)
        stock_entries.append((q, price, ratio, mode))

    # 관심종목 등락률 내림차순 정렬 (상승 → 보합 → 하락, 조회 실패는 맨 아래)
    stock_entries.sort(
        key=lambda e: (e[2] is None, -(e[2] if e[2] is not None else 0.0))
    )
    stock_modes = [e[3] for e in stock_entries]
    stock_lines = [format_line(e[0], e[1], e[2]) for e in stock_entries]

    index_modes = []
    index_lines = []
    for q in indices:
        price, ratio, mode = pick_display_quote(q)
        index_modes.append(mode)
        index_lines.append(format_line(q, price, ratio))

    if "OPEN" in stock_modes:
        session_badge = "정규장"
    elif "PRE_MARKET" in stock_modes:
        session_badge = "프리마켓"
    else:
        session_badge = "정규장 마감"

    index_header = (
        "<b>[지수 · 전일종가]</b>"
        if session_badge == "프리마켓" and "OPEN" not in index_modes
        else "<b>[지수]</b>"
    )

    time_str = kst_now.strftime("%m/%d %H:%M KST")
    lines = [
        f"<b>🇺🇸 미국주식 시세 알림</b> ({time_str} · {session_badge})",
        "",
        index_header,
        *index_lines,
        "",
        "<b>[관심종목]</b>",
        *stock_lines,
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
    parser = argparse.ArgumentParser(description="미국 주식 관심종목 시간단위 텔레그램 알림")
    parser.add_argument("--dry-run", action="store_true", help="텔레그램 발송 없이 출력만 확인")
    parser.add_argument("--force", action="store_true", help="정규장 시간/휴장일 체크 무시하고 즉시 발송")
    args = parser.parse_args()

    load_env(ENV_PATH)

    ny_now = datetime.now(TZ_NY)
    kst_now = datetime.now(TZ_KST)

    if not args.dry_run and not args.force and not is_us_regular_alert_window(ny_now):
        log(f"미국 정규장 알림 시간대 외 ({ny_now.strftime('%Y-%m-%d %H:%M %Z')}) — 건너뜀")
        return 0

    with requests.Session() as session:
        with ThreadPoolExecutor(max_workers=5) as executor:
            quotes = list(executor.map(lambda it: fetch_quote(it, session), WATCHLIST))

    if not args.dry_run and not args.force and not is_us_trading_day(quotes, ny_now):
        log(f"미국 휴장일 감지 ({ny_now.strftime('%Y-%m-%d %Z')}) — 건너뜀")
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
