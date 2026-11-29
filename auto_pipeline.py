#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
내일의 공략주 평일 자동 실행 스크립트 (개발2팀)
- Crontab: 평일 20:30 실행
- 웹 화면 실행 버튼(/api/calibrate_and_rebuild)과 동일한 순서로 구동:
  1) 시가총액·PBR·PER 실시간 보정 (calibrate_market_cap.py)
  2) 통합 파이프라인 (run_pipeline.py) — 화면 TOP 20 갱신 + 선정 이력(tr_audit_recommendation_history) 적재
  3) 한 줄 요약 적재 (enrich_recommendations.py)
- 뉴스·공시는 키워드 점수만 사용 (AI API 미사용). AI 분석은 대화 선정 때만 수행
- 그날 대화 선정(AI) 결과가 이미 있으면 화면은 유지하고 키워드 점수 이력만 기록
- 원본 엑셀은 results/ 내 최신 kospi,kosdaq_all_*.xlsx 자동 선택
- 휴장일(공휴일 등)은 네이버 수급 API의 최근 거래일이 오늘이 아니면 건너뜀
사용법: python auto_pipeline.py [--force]   (--force: 휴장일 검사 생략)
"""
import sys
import argparse
import subprocess
from datetime import datetime
from pathlib import Path

import requests

TRADE_DIR = Path(__file__).resolve().parent
RESULTS_DIR = TRADE_DIR / 'results'
PY = sys.executable


def log(msg):
    print(f"[{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] {msg}", flush=True)


MIN_COMPLETENESS = 0.5   # 영업이익이 채워진 종목 비율 하한 (수집 중단·실패 파일 배제)


def completeness(path):
    """엑셀에서 영업이익이 0이 아닌 종목 비율. 읽기 실패 시 0."""
    try:
        import pandas as pd
        df = pd.read_excel(path, usecols=['영업이익'])
        if len(df) == 0:
            return 0.0
        return float((pd.to_numeric(df['영업이익'], errors='coerce').fillna(0) != 0).mean())
    except Exception:
        return 0.0


def latest_source_file():
    """파일명의 수집일시(kospi,kosdaq_all_YYYYMMDD_HHMMSS) 기준 최신이면서, 수집이 정상 완료된 파일을 고른다."""
    files = sorted(RESULTS_DIR.glob('kospi,kosdaq_all_*.xlsx'), key=lambda p: p.stem, reverse=True)
    for f in files:
        ratio = completeness(f)
        if ratio >= MIN_COMPLETENESS:
            return f
        log(f"[건너뜀] 수집 불완전 엑셀: {f.name} (영업이익 기재 {ratio:.0%} < {MIN_COMPLETENESS:.0%})")
    return None


def is_trading_day(today):
    """삼성전자(005930) 수급 데이터의 최근 거래일이 오늘이면 장이 열린 날로 판단한다."""
    try:
        res = requests.get('https://m.stock.naver.com/api/stock/005930/trend?pageSize=1&page=1',
                           headers={'User-Agent': 'Mozilla/5.0'}, timeout=10)
        items = res.json()
        bizdate = str(items[0].get('bizdate', '')) if isinstance(items, list) and items else ''
        return bizdate == today.strftime('%Y%m%d'), bizdate
    except Exception as e:
        return None, str(e)


def ai_selected_today(today):
    """오늘 대화로 AI 선정(score_source='ai')을 이미 했는지 확인. 했다면 화면 결과를 덮어쓰지 않는다."""
    try:
        import sqlite3
        conn = sqlite3.connect(TRADE_DIR / 'trade.db')
        row = conn.execute("SELECT COUNT(*) FROM tr_audit_recommendation_history WHERE run_date = ? AND score_source = 'ai'",
                           (today.strftime('%Y-%m-%d'),)).fetchone()
        conn.close()
        return bool(row and row[0] > 0)
    except Exception:
        return False


def run_step(label, args):
    log(f"{label} 시작")
    res = subprocess.run([PY, *[str(a) for a in args]], cwd=TRADE_DIR)
    if res.returncode != 0:
        log(f"[실패] {label} (종료 코드 {res.returncode}) — 이후 단계 중단")
        sys.exit(res.returncode)
    log(f"{label} 완료")


def main():
    parser = argparse.ArgumentParser(description='내일의 공략주 평일 자동 실행')
    parser.add_argument('--force', action='store_true', help='휴장일 검사 없이 실행')
    args = parser.parse_args()

    log('=== 내일의 공략주 자동 실행 시작 ===')
    if not args.force:
        trading, info = is_trading_day(datetime.now())
        if trading is None:
            log(f"[중단] 거래일 확인 실패: {info}")
            sys.exit(1)
        if not trading:
            log(f"[건너뜀] 오늘은 휴장일로 판단 (최근 거래일 {info})")
            return

    src = latest_source_file()
    if src is None:
        log('[중단] results/ 에 정상 수집된 kospi,kosdaq_all_*.xlsx 원본 엑셀이 없습니다.')
        sys.exit(1)
    # 시가총액 보정이 매일 파일을 덮어써 수정시각이 갱신되므로, 경과일은 파일명의 수집일 기준으로 계산
    try:
        collected = datetime.strptime(src.stem.split('_')[-2], '%Y%m%d')
        age_days = (datetime.now() - collected).days
    except (ValueError, IndexError):
        age_days = 0
    log(f"원본 엑셀: {src.name}" + (f" (주의: {age_days}일 경과)" if age_days >= 30 else ''))

    run_step('[1/3] 시가총액·PBR·PER 실시간 보정', [TRADE_DIR / 'calibrate_market_cap.py', '--source_file', src])
    if ai_selected_today(datetime.now()):
        # 오늘 대화 선정(AI) 결과가 화면에 있으므로 키워드 집계는 이력만 남긴다
        log('오늘 대화 선정(AI) 결과가 있어 화면은 유지하고 키워드 점수 이력만 기록합니다.')
        run_step('[2/3] 공략주 파이프라인 (이력만)', [TRADE_DIR / 'run_pipeline.py', '--source_file', src, '--history_only'])
        log('[3/3] 한 줄 요약 적재 생략 (화면 유지)')
    else:
        run_step('[2/3] 공략주 파이프라인', [TRADE_DIR / 'run_pipeline.py', '--source_file', src])
        run_step('[3/3] 한 줄 요약 적재', [TRADE_DIR / 'enrich_recommendations.py'])
    log('=== 자동 실행 완료 ===')


if __name__ == '__main__':
    main()
