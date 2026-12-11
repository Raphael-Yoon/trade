#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
애프터마켓(After-Market) 마감 후 포트폴리오 자동 스냅샷 기록 스크립트
- 개발2팀 (PM: 김선화)
- 평일 오후 20:10 Crontab 스케줄러로 실행
- tr_my_stocks(portfolio) 실시간 조회 후 tr_stock_daily_history에 자동 기록
"""

import os
import sys
import time
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor

PROJECT_DIR = os.path.dirname(os.path.abspath(__file__))
if PROJECT_DIR not in sys.path:
    sys.path.insert(0, PROJECT_DIR)

from trade import app, _new_db_conn, get_portfolio_details, calc_stock_daily_pnl

def run_auto_snapshot():
    now = datetime.now()
    today = now.strftime('%Y-%m-%d')
    recorded_at = now.isoformat()
    print(f"[{now.strftime('%Y-%m-%d %H:%M:%S')}] [김선화] 애프터마켓 자동 스냅샷 시작...")
    
    with app.app_context():
        conn = None
        try:
            conn = _new_db_conn()
            cursor = conn.cursor()
            cursor.execute("SELECT code, name, purchase_price, quantity, owner, added_at, today_buy_date, today_buy_qty, today_buy_price FROM tr_my_stocks WHERE type = 'portfolio'")
            stocks = [dict(row) for row in cursor.fetchall()]
            
            if not stocks:
                print("[김선화] 포트폴리오에 등록된 종목이 없습니다.")
                return True
                
            print(f"[김선화] 포트폴리오 {len(stocks)}개 종목 실시간 데이터 수집 중...")
            with ThreadPoolExecutor(max_workers=10) as executor:
                details = list(executor.map(lambda s: get_portfolio_details(s['code']), stocks))
            
            success_count = 0
            for i, stock in enumerate(stocks):
                detail = details[i] if details[i] else {}
                current_price = detail.get('current_price', 0)
                prev_price = detail.get('prev_price', 0)
                quantity = stock['quantity']
                purchase_price = stock['purchase_price']

                # [김정음] 신규 매수·당일 리로드/추가매수 수량은 실제 매수가 대비, 기존 보유 수량은 전일 종가 대비로 통합 산출
                pnl_info = calc_stock_daily_pnl(stock, current_price, prev_price, today_str=today)
                day_profit = pnl_info['today_profit']
                change_rate = pnl_info['today_profit_rate']
                cumulative_profit = (current_price - purchase_price) * quantity if purchase_price > 0 else 0

                cursor.execute("SELECT id FROM tr_stock_daily_history WHERE date = ? AND code = ?", (today, stock['code']))
                existing = cursor.fetchone()
                if existing:
                    cursor.execute(
                        "UPDATE tr_stock_daily_history SET purchase_price=?, current_price=?, quantity=?, owner=?, recorded_at=?, day_profit=?, change_rate=?, cumulative_profit=? WHERE id=?",
                        (purchase_price, current_price, quantity, stock['owner'], recorded_at, day_profit, change_rate, cumulative_profit, existing['id'])
                    )
                else:
                    cursor.execute(
                        "INSERT INTO tr_stock_daily_history (date, code, name, purchase_price, current_price, quantity, owner, recorded_at, day_profit, change_rate, cumulative_profit) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                        (today, stock['code'], stock['name'], purchase_price, current_price, quantity, stock['owner'], recorded_at, day_profit, change_rate, cumulative_profit)
                    )
                success_count += 1
                
            conn.commit()
            print(f"[{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] [김선화] {today} 애프터마켓 자동 스냅샷 기록 성공 ({success_count}개 종목)")
            return True
        except Exception as e:
            if conn:
                try:
                    conn.rollback()
                except Exception:
                    pass
            print(f"[김선화] 자동 스냅샷 실행 실패: {e}")
            return False
        finally:
            if conn:
                try:
                    conn.close()
                except Exception:
                    pass

if __name__ == '__main__':
    run_auto_snapshot()
