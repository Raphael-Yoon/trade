#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
장중 나스닥·외국인 양방향 신호 자동 기록기 (개발2팀)
- Crontab: 평일 08:58 실행 → 15:41까지 20초 간격으로 신호 판정 후 tr_market_signal_history 기록
- 화면(/api/market/indices) 열림 여부와 무관하게 기록한다. 기록은 이 스크립트만 담당(웹 API는 판정·표시만)
- 판정·기록 로직은 trade.py(_evaluate_nasdaq_divergence, _record_market_signal)를 그대로 사용
- 휴장일은 네이버 수급 API의 영업일(bizdate)이 오늘이 아니면 기록하지 않음
- 중복 실행 방지: 잠금 파일(<임시폴더>/trade_signal_recorder.pid)의 프로세스가 살아 있으면 종료
사용법: python signal_recorder.py [--once]   (--once: 1회만 판정·기록하고 종료, 점검용)
"""
import os
import sys
import time
import argparse
import tempfile
from datetime import datetime
from pathlib import Path

TRADE_DIR = Path(__file__).resolve().parent
sys.path.insert(0, str(TRADE_DIR))
os.chdir(TRADE_DIR)

INTERVAL_SEC = 20
END_HHMM = 1541          # 15:30 종가 등락률 기록까지 마친 뒤 종료
LOCK_FILE = Path(tempfile.gettempdir()) / 'trade_signal_recorder.pid'


def log(msg):
    print(f"[{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] {msg}", flush=True)


def acquire_lock():
    import psutil
    try:
        pid = int(LOCK_FILE.read_text().strip())
        if pid != os.getpid() and psutil.pid_exists(pid):
            return False
    except Exception:
        pass
    LOCK_FILE.write_text(str(os.getpid()))
    return True


def tick(trade):
    indices = []
    for ticker in ['KOSPI', 'KOSDAQ']:
        data = trade.get_market_index(ticker)
        data['investor'] = trade.get_market_investor_trend(ticker)
        indices.append(data)
    nq = trade.get_nasdaq_futures_index()
    alert = trade._evaluate_nasdaq_divergence(indices[0], indices[1], nq)
    conn = trade._DB_POOL.acquire()
    try:
        trade._signal_record_last_check['ts'] = 0  # 기록기는 자체 주기로 호출하므로 내부 10초 제한 해제
        trade._record_market_signal(conn, alert, indices[0])
    finally:
        conn.close()
    return alert


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--once', action='store_true')
    args = ap.parse_args()

    if datetime.now().weekday() >= 5 and not args.once:
        log('주말 — 종료')
        return
    if not args.once and not acquire_lock():
        log('이미 실행 중인 기록기가 있어 종료')
        return

    import trade  # DB 초기화·커넥션 풀 준비 (웹 서버는 띄우지 않음)
    log('신호 기록기 시작')
    last_badge = None
    try:
        while True:
            try:
                alert = tick(trade)
                badge = alert.get('badge') or '(신호 없음)'
                if badge != last_badge:
                    log(f"신호: {badge} | 코스피 {alert.get('kospi_rate')}% 나스닥 {alert.get('nq_rate')}% "
                        f"외인 최근 {alert.get('kospi_foreign_recent')}억")
                    last_badge = badge
            except Exception as e:
                log(f'판정·기록 실패: {e}')
            if args.once:
                break
            now = datetime.now()
            if now.hour * 100 + now.minute >= END_HHMM:
                break
            time.sleep(INTERVAL_SEC)
    finally:
        if not args.once:
            try:
                LOCK_FILE.unlink()
            except Exception:
                pass
    log('신호 기록기 종료')


if __name__ == '__main__':
    main()
