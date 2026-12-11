# -*- coding: utf-8 -*-
"""
조나단 커피하우스 — 독립형 자산 및 배당금 현황 보고서
위치: trade/asset_report/generate_report.py
담당: 개발2팀 전원 (PM 김선화)
목적: 실시간 주가/환율 기반 자산 현황과 이번 달 배당금 수령 현황을 군더더기 없이 정확히 제시
"""

import os
import sys
import json
import argparse
from datetime import datetime
from urllib.parse import urlparse
import requests

CURRENT_DIR = os.path.dirname(os.path.abspath(__file__))
TRADE_DIR = os.path.dirname(CURRENT_DIR)
sys.path.append(TRADE_DIR)

import overseas_service

OUTPUT_DIR = os.path.join(CURRENT_DIR, "outputs")
EXPENSES_PATH = os.path.join(CURRENT_DIR, "expenses.json")
NOTES_PATH = os.path.join(CURRENT_DIR, "notes.json")
SNAPSHOTS_PATH = os.path.join(CURRENT_DIR, "snapshots.json")

EXPENSE_BROKER_ORDER = [
    ("KB증권", "KB증권"),
    ("한국투자", "한국투자증권"),
    ("미래에셋", "미래에셋증권"),
]


def _load_json_dict(path):
    if os.path.exists(path):
        try:
            with open(path, "r", encoding="utf-8") as f:
                data = json.load(f)
                if isinstance(data, dict):
                    return data
        except Exception:
            pass
    return {}


def load_expenses(target_month=None):
    data = _load_json_dict(EXPENSES_PATH)
    if target_month and isinstance(data.get(target_month), dict):
        return data[target_month]
    if any(b in data for _, b in EXPENSE_BROKER_ORDER):
        return data
    # 새 월 지출이 아직 등록되지 않은 경우 직전 월의 계좌 용도·카드 매핑만 자동 승계
    month_keys = sorted(k for k, v in data.items() if isinstance(v, dict))
    prior_keys = [k for k in month_keys if not target_month or k < target_month]
    template_key = prior_keys[-1] if prior_keys else (month_keys[-1] if month_keys else None)
    if not template_key:
        return {}
    inherited = {}
    for _, display_name in EXPENSE_BROKER_ORDER:
        src = data[template_key].get(display_name)
        if not isinstance(src, dict):
            continue
        track = bool(src.get('track_amounts', True))
        inherited[display_name] = {
            'purpose': str(src.get('purpose', '') or '').strip(),
            'target': str(src.get('target', '') or '').strip(),
            'track_amounts': track,
            'note': str(src.get('note', '') or '').strip() if not track else '',
            'items': [],
        }
    return inherited


def load_notes(target_month):
    notes_all = _load_json_dict(NOTES_PATH)
    entry = notes_all.get(target_month)
    return entry if isinstance(entry, dict) else None


def load_previous_snapshot(target_month):
    snapshots = _load_json_dict(SNAPSHOTS_PATH)
    prev_keys = sorted(k for k in snapshots.keys() if k < target_month and isinstance(snapshots.get(k), dict))
    return snapshots[prev_keys[-1]] if prev_keys else None


def save_snapshot(target_month, snapshot_data):
    snapshots = _load_json_dict(SNAPSHOTS_PATH)
    snapshots[target_month] = snapshot_data
    with open(SNAPSHOTS_PATH, "w", encoding="utf-8") as f:
        json.dump(snapshots, f, ensure_ascii=False, indent=2)


def _delta_color(diff, inverse_good=False):
    if abs(diff) < 1e-9:
        return "var(--text-dim)"
    is_good = (diff < 0) if inverse_good else (diff > 0)
    return "var(--emerald)" if is_good else "var(--rose)"


def _fmt_signed(diff, unit="원", decimals=0):
    if abs(diff) < 1e-9:
        return f"0{unit}"
    sign = "+" if diff > 0 else "-"
    val = abs(diff)
    fmt = f"{val:,.{decimals}f}" if decimals > 0 else f"{round(val):,}"
    return f"{sign}{fmt}{unit}"


def _fmt_delta_html(cur, prev, unit="원", decimals=0, show_pct=True, inverse_good=False, prefix="전월 대비 "):
    if prev is None:
        return ""
    diff = cur - prev
    color = _delta_color(diff, inverse_good=inverse_good)
    signed_str = _fmt_signed(diff, unit=unit, decimals=decimals)
    pct_str = ""
    if show_pct and abs(prev) > 1e-9:
        pct = (diff / abs(prev)) * 100
        pct_str = f" ({'+' if pct > 0 else ''}{pct:.1f}%)"
    return f'<span style="color: {color}; font-weight: 700;">{prefix}{signed_str}{pct_str}</span>'

def get_db_connection():
    env_path = os.path.join(TRADE_DIR, ".env")
    db_url = None
    if os.path.exists(env_path):
        with open(env_path, "r", encoding="utf-8") as f:
            for line in f:
                if line.strip().startswith("DATABASE_URL="):
                    db_url = line.strip().split("=", 1)[1].strip()
                    break

    if db_url and db_url.startswith("mysql"):
        try:
            import pymysql
            parsed = urlparse(db_url)
            conn = pymysql.connect(
                host=parsed.hostname or "127.0.0.1",
                port=parsed.port or 3306,
                user=parsed.username or "root",
                password=parsed.password or "",
                database=parsed.path.lstrip("/"),
                cursorclass=pymysql.cursors.DictCursor
            )
            return conn, "mysql"
        except Exception:
            pass

    import sqlite3
    sqlite_path = os.path.join(TRADE_DIR, "trade.db")
    conn = sqlite3.connect(sqlite_path)
    conn.row_factory = sqlite3.Row
    return conn, "sqlite"

def fetch_live_domestic(code):
    url = f"https://m.stock.naver.com/api/stock/{code}/basic"
    headers = {"User-Agent": "Mozilla/5.0"}
    try:
        r = requests.get(url, headers=headers, timeout=5)
        if r.status_code == 200:
            data = r.json()
            close_price = float(str(data.get('closePrice', '0')).replace(',', ''))
            change_price = float(str(data.get('compareToPreviousClosePrice', '0')).replace(',', ''))
            change_ratio = float(str(data.get('fluctuationsRatio', '0')).replace(',', ''))
            return close_price, change_price, change_ratio
    except Exception:
        pass
    return None, 0, 0

def run_monthly_report(target_month=None, force=False, use_actual_div=False):
    now = datetime.now()
    current_ym = now.strftime("%Y-%m")
    if not target_month:
        target_month = current_ym

    os.makedirs(OUTPUT_DIR, exist_ok=True)
    clean_month_str = target_month.replace("-", "_")
    output_filename = f"asset_report_{clean_month_str}.html"
    output_path = os.path.join(OUTPUT_DIR, output_filename)
    if target_month < current_ym and os.path.exists(output_path) and not force:
        print(f"⚠️ 마감된 과거 월({target_month}) 보고서가 이미 존재해 덮어쓰기를 건너뜁니다: {output_path}")
        print("   재생성하려면 --force (-f) 옵션을 함께 지정해 주세요.")
        return output_path

    year_str, month_str = target_month.split("-")[:2]
    edition_title = f"{year_str}년 {int(month_str)}월"

    conn, db_type = get_db_connection()
    cursor = conn.cursor()

    # 1. 국내 주식 ('나' 보유분)
    cursor.execute("""
        SELECT code, name, quantity, purchase_price 
        FROM tr_my_stocks 
        WHERE owner='나' AND type='portfolio' AND quantity > 0
    """)
    domestic_rows = cursor.fetchall()

    domestic_stocks = []
    tot_dom_cost = 0
    tot_dom_eval = 0

    for r in domestic_rows:
        code = r['code']
        name = r['name']
        qty = r['quantity']
        cost_unit = r['purchase_price']
        
        live_price, chg_price, chg_ratio = fetch_live_domestic(code)
        if not live_price:
            live_price = cost_unit

        eval_val = live_price * qty
        cost_val = cost_unit * qty
        profit = eval_val - cost_val
        profit_rate = (profit / cost_val * 100) if cost_val > 0 else 0

        tot_dom_cost += cost_val
        tot_dom_eval += eval_val

        domestic_stocks.append({
            'code': code,
            'name': name,
            'quantity': qty,
            'purchase_price': cost_unit,
            'current_price': live_price,
            'eval_value': eval_val,
            'cost_value': cost_val,
            'profit': profit,
            'profit_rate': profit_rate,
            'change_ratio': chg_ratio
        })

    # 2. 해외 주식 (AGNC)
    cursor.execute("""
        SELECT id, symbol, name, broker, quantity, purchase_price, close_price, dividend_per_share, exchange_rate, ex_dividend_date, dividend_date 
        FROM tr_overseas_stocks
    """)
    overseas_rows = cursor.fetchall()

    cursor.execute("""
        SELECT broker, payment_date, amount_gross, amount_net, exchange_rate, amount_net_krw, notes
        FROM tr_dividend_history
        WHERE market_type = 'OVERSEAS'
    """)
    div_history_rows = cursor.fetchall()
    conn.close()

    div_hist_by_month = {}
    for dr in div_history_rows:
        ym = str(dr.get('payment_date') or '')[:7]
        if not ym:
            continue
        b_map = div_hist_by_month.setdefault(ym, {})
        b_name = dr.get('broker')
        entry = b_map.setdefault(b_name, {
            'gross_usd': 0.0, 'net_usd': 0.0, 'net_krw': 0.0,
            'exchange_rate': float(dr.get('exchange_rate') or 0),
            'payment_date': str(dr.get('payment_date') or ''),
        })
        entry['gross_usd'] += float(dr.get('amount_gross') or 0)
        entry['net_usd'] += float(dr.get('amount_net') or 0)
        entry['net_krw'] += float(dr.get('amount_net_krw') or 0)
        if dr.get('exchange_rate'):
            entry['exchange_rate'] = float(dr['exchange_rate'])

    prev_snap = load_previous_snapshot(target_month)
    prev_month_key = prev_snap.get('month') if prev_snap else None
    prev_div_map = div_hist_by_month.get(prev_month_key, {}) if (use_actual_div and prev_month_key) else {}
    actual_div_map = div_hist_by_month.get(target_month, {}) if use_actual_div else {}
    has_actual_div = len(actual_div_map) > 0

    fx_rate = overseas_service.fetch_usd_krw_rate() or 1335.3
    agnc_detail = overseas_service.fetch_overseas_stock_detail('AGNC.O') or {}
    agnc_live_price = agnc_detail.get('close_price') or 8.95
    y_num, m_num = int(year_str), int(month_str)
    next_y, next_m = (y_num + 1, 1) if m_num == 12 else (y_num, m_num + 1)
    ex_div_date = agnc_detail.get('ex_dividend_date') or f"{year_str}.{month_str}.30."
    pay_date = agnc_detail.get('dividend_date') or f"{next_y}.{next_m:02d}.10."

    overseas_stocks = []
    tot_ovs_qty = 0
    tot_ovs_cost_usd = 0
    tot_ovs_eval_usd = 0

    monthly_dps = 0.12 # 주당 월 배당금
    tax_rate = 0.15    # 미국 현지 원천징수세 15%

    for r in overseas_rows:
        qty = float(r['quantity'])
        cost_unit = float(r['purchase_price'])
        cost_usd = qty * cost_unit
        eval_usd = qty * agnc_live_price
        
        gross_div_usd = qty * monthly_dps
        net_div_usd = gross_div_usd * (1 - tax_rate)
        net_div_krw = net_div_usd * fx_rate

        tot_ovs_qty += qty
        tot_ovs_cost_usd += cost_usd
        tot_ovs_eval_usd += eval_usd

        act_entry = actual_div_map.get(r['broker'], {})
        act_net_usd = float(act_entry.get('net_usd', 0) or 0) if has_actual_div else net_div_usd
        act_net_krw = float(act_entry.get('net_krw', 0) or 0) if has_actual_div else net_div_krw
        act_gross_usd = float(act_entry.get('gross_usd', 0) or 0) if has_actual_div else gross_div_usd
        act_fx = float(act_entry.get('exchange_rate', 0) or fx_rate) if has_actual_div else fx_rate
        act_pay_date = str(act_entry.get('payment_date') or pay_date) if has_actual_div else pay_date

        overseas_stocks.append({
            'broker': r['broker'],
            'name': r['name'],
            'symbol': r['symbol'],
            'quantity': qty,
            'purchase_price': cost_unit,
            'current_price': agnc_live_price,
            'cost_usd': cost_usd,
            'eval_usd': eval_usd,
            'eval_krw': eval_usd * fx_rate,
            'profit_usd': eval_usd - cost_usd,
            'profit_rate': ((eval_usd - cost_usd) / cost_usd * 100) if cost_usd > 0 else 0,
            'net_div_usd': net_div_usd,
            'net_div_krw': net_div_krw,
            'act_net_usd': act_net_usd,
            'act_net_krw': act_net_krw,
            'act_gross_usd': act_gross_usd,
            'act_fx': act_fx,
            'act_pay_date': act_pay_date,
        })

    tot_ovs_eval_krw = tot_ovs_eval_usd * fx_rate
    tot_ovs_cost_krw = tot_ovs_cost_usd * fx_rate
    tot_ovs_profit_krw = tot_ovs_eval_krw - tot_ovs_cost_krw
    tot_ovs_profit_rate = (tot_ovs_profit_krw / tot_ovs_cost_krw * 100) if tot_ovs_cost_krw > 0 else 0

    # 통합 자산 지표
    grand_total_eval_krw = tot_dom_eval + tot_ovs_eval_krw
    grand_total_cost_krw = tot_dom_cost + tot_ovs_cost_krw
    grand_total_profit_krw = grand_total_eval_krw - grand_total_cost_krw
    grand_total_profit_rate = (grand_total_profit_krw / grand_total_cost_krw * 100) if grand_total_cost_krw > 0 else 0
    dom_ratio = (tot_dom_eval / grand_total_eval_krw * 100) if grand_total_eval_krw > 0 else 0
    ovs_ratio = (tot_ovs_eval_krw / grand_total_eval_krw * 100) if grand_total_eval_krw > 0 else 0

    # 이번 달 배당금 지표 (실제 등록 내역 우선, 미등록 시 보유수량 기반 예상치)
    gross_div_usd = tot_ovs_qty * monthly_dps
    gross_div_krw = gross_div_usd * fx_rate
    net_div_usd = gross_div_usd * (1 - tax_rate)
    net_div_krw = net_div_usd * fx_rate
    disp_net_div_usd = sum(s['act_net_usd'] for s in overseas_stocks) if has_actual_div else net_div_usd
    disp_net_div_krw = round(sum(s['act_net_krw'] for s in overseas_stocks)) if has_actual_div else round(net_div_krw)
    disp_pay_date = next((s['act_pay_date'] for s in overseas_stocks if s['act_pay_date']), pay_date)

    avg_ovs_cost_unit = (tot_ovs_cost_usd / tot_ovs_qty) if tot_ovs_qty > 0 else 0
    cur_yield = (1.44 / agnc_live_price) * 100 if agnc_live_price > 0 else 0

    # 지출 현황 (Slide 3: 원화 전용, KB증권 -> 한국투자증권 -> 미래에셋증권 순)
    expenses_data = load_expenses(target_month)
    expense_columns = []
    for db_broker, display_name in EXPENSE_BROKER_ORDER:
        div_krw = round(sum(
            s['act_net_krw'] for s in overseas_stocks if s['broker'] == db_broker
        ))
        raw_entry = expenses_data.get(display_name, [])
        if isinstance(raw_entry, dict):
            purpose = str(raw_entry.get('purpose', '') or '').strip()
            target = str(raw_entry.get('target', '') or '').strip()
            track_amounts = bool(raw_entry.get('track_amounts', True))
            note = str(raw_entry.get('note', '') or '').strip()
            total_amount_raw = raw_entry.get('total_amount', None)
            raw_items = raw_entry.get('items', [])
        elif isinstance(raw_entry, list):
            purpose = ""
            target = ""
            track_amounts = True
            note = ""
            total_amount_raw = None
            raw_items = raw_entry
        else:
            purpose = ""
            target = ""
            track_amounts = True
            note = ""
            total_amount_raw = None
            raw_items = []

        items = []
        for item in raw_items:
            if isinstance(item, dict):
                items.append({
                    'name': str(item.get('name', '')),
                    'amount': round(float(item.get('amount', 0) or 0)),
                    'date': str(item.get('date', '') or '').strip(),
                })
        itemized_sum = sum(it['amount'] for it in items)
        has_total_override = total_amount_raw is not None
        spent_krw = round(float(total_amount_raw)) if has_total_override else itemized_sum
        other_krw = spent_krw - itemized_sum
        remain_krw = div_krw - spent_krw
        expense_columns.append({
            'db_broker': db_broker,
            'display_name': display_name,
            'purpose': purpose,
            'target': target,
            'track_amounts': track_amounts,
            'note': note,
            'div_krw': div_krw,
            'items': items,
            'has_total_override': has_total_override,
            'other_krw': other_krw,
            'spent_krw': spent_krw,
            'remain_krw': remain_krw,
        })

    tot_exp_div_krw = sum(c['div_krw'] for c in expense_columns)
    tot_exp_spent_krw = sum(c['spent_krw'] for c in expense_columns)
    tot_exp_remain_krw = tot_exp_div_krw - tot_exp_spent_krw
    tot_exp_remain_color = "var(--cyan)" if tot_exp_remain_krw >= 0 else "var(--rose)"

    def _purpose_badge(purpose_text):
        if not purpose_text:
            return ""
        return (
            f'<span style="font-size: 13px; font-weight: 700; color: var(--emerald); '
            f'background: rgba(16, 185, 129, 0.14); border: 1px solid rgba(16, 185, 129, 0.35); '
            f'padding: 2px 9px; border-radius: 999px; white-space: nowrap;">{purpose_text}</span>'
        )

    expense_meta_by_broker = {c['db_broker']: c for c in expense_columns}

    expense_cols_html = ""
    for col in expense_columns:
        purpose_badge_html = _purpose_badge(col['purpose'])
        target_badge_html = (
            f'<div style="font-size: 14px; color: var(--cyan); margin-top: 2px;">→ {col["target"]}</div>'
            if col['target'] else ""
        )
        if not col['track_amounts']:
            note_text = col['note'] or "별도 사용액 미기록"
            body_html = f"""
          <div style="flex: 1; display: flex; flex-direction: column; justify-content: center; align-items: center; padding: 24px 18px; text-align: center; gap: 12px;">
            <div style="font-size: 14px; font-weight: 600; color: var(--text-muted); letter-spacing: 0.04em;">지출 매핑</div>
            <div style="font-size: 24px; font-weight: 800; color: #fff; background: rgba(56, 189, 248, 0.1); border: 1px solid rgba(56, 189, 248, 0.35); border-radius: 10px; padding: 14px 20px; width: 100%;">
              {col['target'] or '매핑 미지정'}
            </div>
            <div style="font-size: 14px; color: var(--text-dim);">{note_text}</div>
          </div>"""
            footer_html = f"""
          <div style="border-top: 1px solid var(--border-card); padding: 14px 20px; background: rgba(255, 255, 255, 0.03); display: flex; flex-direction: column; gap: 8px; font-size: 15px;">
            <div style="display: flex; justify-content: space-between; color: var(--text-muted);">
              <span>사용액 기록</span>
              <span style="font-weight: 600; color: var(--text-dim);">별도 미기록</span>
            </div>
            <div style="display: flex; justify-content: space-between; align-items: center;">
              <span style="color: var(--text-muted);">배정 배당금</span>
              <span style="font-size: 19px; font-weight: 800; color: var(--emerald);">{col['div_krw']:,}원</span>
            </div>
          </div>"""
        else:
            if col['items'] or col['other_krw'] != 0:
                item_rows_html = "".join(
                    f"""<tr>
                  <td style="color: var(--text-muted); font-size: 13.5px; white-space: nowrap; padding: 9px 14px;">{it['date'] or '-'}</td>
                  <td style="padding: 9px 14px;">{it['name']}</td>
                  <td style="text-align: right; font-weight: 600; padding: 9px 14px;">{it['amount']:,}원</td>
                </tr>"""
                    for it in col['items']
                )
                if col['other_krw'] != 0:
                    other_label = f"{col['target'] or col['display_name']} 이용 총액" if not col['items'] else "기타 사용액 (주요 내역 외)"
                    item_rows_html += f"""<tr>
                  <td style="color: var(--text-dim); font-size: 13.5px; padding: 9px 14px;">-</td>
                  <td style="color: var(--text-muted); padding: 9px 14px;">{other_label}</td>
                  <td style="text-align: right; font-weight: 600; color: var(--text-main); padding: 9px 14px;">{col['other_krw']:,}원</td>
                </tr>"""
            else:
                item_rows_html = """<tr>
              <td colspan="3" style="text-align: center; padding: 28px 12px; color: var(--text-dim);">등록된 지출 내역 없음</td>
            </tr>"""
            col_remain_color = "var(--cyan)" if col['remain_krw'] >= 0 else "var(--rose)"
            spent_label = "지출 총액" if col['has_total_override'] else "지출 합계"
            body_html = f"""
          <div style="flex: 1; overflow-y: auto;">
            <table>
              <thead>
                <tr>
                  <th style="width: 72px; padding: 10px 14px;">일자</th>
                  <th style="padding: 10px 14px;">지출 항목</th>
                  <th style="text-align: right; padding: 10px 14px;">금액</th>
                </tr>
              </thead>
              <tbody>
                {item_rows_html}
              </tbody>
            </table>
          </div>"""
            footer_html = f"""
          <div style="border-top: 1px solid var(--border-card); padding: 14px 20px; background: rgba(255, 255, 255, 0.03); display: flex; flex-direction: column; gap: 8px; font-size: 15px;">
            <div style="display: flex; justify-content: space-between; color: var(--text-muted);">
              <span>{spent_label}</span>
              <span style="font-weight: 700; color: var(--text-main);">{col['spent_krw']:,}원</span>
            </div>
            <div style="display: flex; justify-content: space-between; align-items: center;">
              <span style="color: var(--text-muted);">잔액</span>
              <span style="font-size: 19px; font-weight: 800; color: {col_remain_color};">{col['remain_krw']:,}원</span>
            </div>
          </div>"""

        expense_cols_html += f"""
        <div class="card" style="padding: 0; overflow: hidden; display: flex; flex-direction: column;">
          <div class="panel-header">
            <div>
              <div class="panel-title" style="display: flex; align-items: center; gap: 8px;">{col['display_name']} {purpose_badge_html}</div>
              {target_badge_html}
            </div>
            <span style="font-size: 18px; font-weight: 800; color: var(--emerald);">{col['div_krw']:,}원</span>
          </div>
          {body_html}
          {footer_html}
        </div>"""

    now_str = now.strftime("%Y년 %m월 %d일 %H:%M 기준")

    # 비교 기준 및 추가 슬라이드 (전월 비교 / 참고 메모 / 추가 투자 시뮬레이션)
    notes_entry = load_notes(target_month)
    note_items = notes_entry.get('items', []) if notes_entry else []
    sim_page = notes_entry.get('sim_page') if notes_entry else None
    has_mom_slide = isinstance(prev_snap, dict)
    has_notes_slide = isinstance(note_items, list) and len(note_items) > 0
    has_sim_slide = isinstance(sim_page, dict) and isinstance(sim_page.get('allocations'), dict)

    next_slide_num = 4
    mom_slide_num = None
    notes_slide_num = None
    sim_slide_num = None
    if has_mom_slide:
        mom_slide_num = next_slide_num
        next_slide_num += 1
    if has_notes_slide:
        notes_slide_num = next_slide_num
        next_slide_num += 1
    if has_sim_slide:
        sim_slide_num = next_slide_num
        next_slide_num += 1
    total_slides = next_slide_num - 1

    slide_3_next_btn = (
        f'<button class="nav-btn" onclick="goToSlide({mom_slide_num})">전월 비교 보기 ▶</button>'
        if has_mom_slide else (
            f'<button class="nav-btn" onclick="goToSlide({notes_slide_num})">참고 메모 보기 ▶</button>'
            if has_notes_slide else (
                f'<button class="nav-btn" onclick="goToSlide({sim_slide_num})">추가 투자 시뮬레이션 ▶</button>'
                if has_sim_slide else ""
            )
        )
    )

    prev_div_total_krw = (
        round(sum(v['net_krw'] for v in prev_div_map.values()))
        if prev_div_map else (prev_snap.get('div_net_krw') if prev_snap else None)
    )
    prev_div_total_usd = (
        sum(v['net_usd'] for v in prev_div_map.values())
        if prev_div_map else (prev_snap.get('div_net_usd') if prev_snap else None)
    )
    prev_spent_total_krw = prev_snap.get('spent_krw') if prev_snap else None
    prev_remain_total_krw = (
        (prev_div_total_krw - prev_spent_total_krw)
        if (prev_div_total_krw is not None and prev_spent_total_krw is not None) else None
    )

    slide_mom_html = ""
    if has_mom_slide:
        prev_label = str(prev_snap.get('label') or prev_month_key or '전월')
        prev_tot_eval = float(prev_snap.get('grand_total_eval_krw') or 0)
        prev_dom_eval = float(prev_snap.get('tot_dom_eval_krw') or 0)
        prev_ovs_eval = float(prev_snap.get('tot_ovs_eval_krw') or 0)
        prev_ovs_qty = float(prev_snap.get('tot_ovs_qty') or 0)
        prev_agnc_p = float(prev_snap.get('agnc_price') or 0)
        prev_fx = float(prev_snap.get('fx_rate') or 0)

        mom_next_btn = (
            f'<button class="nav-btn" onclick="goToSlide({notes_slide_num})">참고 메모 보기 ▶</button>'
            if has_notes_slide else (
                f'<button class="nav-btn" onclick="goToSlide({sim_slide_num})">추가 투자 시뮬레이션 ▶</button>'
                if has_sim_slide else ""
            )
        )
        mom_rows = [
            ("총 보유 자산 잔액", f"{round(prev_tot_eval):,}원", f"{round(grand_total_eval_krw):,}원", _fmt_delta_html(grand_total_eval_krw, prev_tot_eval, prefix="")),
            ("국내주식 잔액", f"{round(prev_dom_eval):,}원", f"{round(tot_dom_eval):,}원", _fmt_delta_html(tot_dom_eval, prev_dom_eval, prefix="")),
            ("해외주식 잔액 (KRW)", f"{round(prev_ovs_eval):,}원", f"{round(tot_ovs_eval_krw):,}원", _fmt_delta_html(tot_ovs_eval_krw, prev_ovs_eval, prefix="")),
            ("AGNC 총 보유수량", f"{round(prev_ovs_qty):,} 주", f"{round(tot_ovs_qty):,} 주", _fmt_delta_html(tot_ovs_qty, prev_ovs_qty, unit=" 주", prefix="")),
            ("AGNC 주가 / 적용 환율", f"${prev_agnc_p:.2f} · {prev_fx:,.1f}원", f"${agnc_live_price:.2f} · {fx_rate:,.1f}원", f'<span style="color: var(--text-muted); font-weight: 600;">{_fmt_signed(agnc_live_price - prev_agnc_p, unit="$", decimals=2).replace("+$", "+$").replace("-$", "-$")} · {_fmt_signed(fx_rate - prev_fx, unit="원", decimals=1)}</span>'),
            ("월 배당 실수령액", f"{round(prev_div_total_krw):,}원 (${prev_div_total_usd:,.2f})", f"{disp_net_div_krw:,}원 (${disp_net_div_usd:,.2f})", _fmt_delta_html(disp_net_div_krw, prev_div_total_krw, prefix="")),
            ("월 카드 지출 합계", f"{round(prev_spent_total_krw):,}원", f"{tot_exp_spent_krw:,}원", _fmt_delta_html(tot_exp_spent_krw, prev_spent_total_krw, inverse_good=True, prefix="")),
            ("배당금 − 지출 잔액", f"{round(prev_remain_total_krw):+,}원", f"{tot_exp_remain_krw:+,}원", _fmt_delta_html(tot_exp_remain_krw, prev_remain_total_krw, show_pct=False, prefix="")),
        ]
        # Fix currency sign formatting for USD price diff cleanly
        price_diff = agnc_live_price - prev_agnc_p
        price_diff_str = f"+${abs(price_diff):.2f}" if price_diff > 0 else (f"-${abs(price_diff):.2f}" if price_diff < 0 else "$0.00")
        mom_rows[4] = (
            "AGNC 주가 / 적용 환율",
            f"${prev_agnc_p:.2f} · {prev_fx:,.1f}원",
            f"${agnc_live_price:.2f} · {fx_rate:,.1f}원",
            f'<span style="color: var(--text-muted); font-weight: 600;">{price_diff_str} · {_fmt_signed(fx_rate - prev_fx, unit="원", decimals=1)}</span>',
        )
        mom_rows_html = "".join(
            f"""<tr>
              <td style="font-weight: 600; padding: 10px 14px;">{lbl}</td>
              <td style="text-align: right; color: var(--text-muted); padding: 10px 14px;">{pv}</td>
              <td style="text-align: right; font-weight: 700; padding: 10px 14px;">{cv}</td>
              <td style="text-align: right; padding: 10px 14px;">{dv}</td>
            </tr>"""
            for lbl, pv, cv, dv in mom_rows
        )
        slide_mom_html = f"""
  <!-- SLIDE {mom_slide_num}: 전월 대비 변동 요약 ({edition_title}) -->
  <div class="slide" id="slide-{mom_slide_num}">
    <div>
      <div class="slide-header">
        <div>
          <div style="font-size:14px; color:var(--cyan); font-weight:700; margin-bottom:4px;">MONTH OVER MONTH • {prev_label} → {edition_title}</div>
          <h1 class="slide-title">전월 대비 변동 요약</h1>
        </div>
        <div class="slide-meta" style="text-align: right;">{now_str}</div>
      </div>

      <div class="grid-3" style="margin-bottom: 16px;">
        <div class="card card-highlight">
          <div class="kpi-label">총 자산 증감</div>
          <div class="kpi-value" style="color: {_delta_color(grand_total_eval_krw - prev_tot_eval)};">{_fmt_signed(grand_total_eval_krw - prev_tot_eval)}</div>
          <div class="kpi-sub">{round(prev_tot_eval):,}원 → {round(grand_total_eval_krw):,}원</div>
        </div>
        <div class="card">
          <div class="kpi-label">AGNC 보유수량 증감</div>
          <div class="kpi-value" style="color: {_delta_color(tot_ovs_qty - prev_ovs_qty)};">{_fmt_signed(tot_ovs_qty - prev_ovs_qty, unit=" 주")}</div>
          <div class="kpi-sub">{round(prev_ovs_qty):,}주 → {round(tot_ovs_qty):,}주</div>
        </div>
        <div class="card">
          <div class="kpi-label">배당·지출 잔액 증감</div>
          <div class="kpi-value" style="color: {_delta_color(tot_exp_remain_krw - prev_remain_total_krw)};">{_fmt_signed(tot_exp_remain_krw - prev_remain_total_krw)}</div>
          <div class="kpi-sub">{round(prev_remain_total_krw):+,}원 → {tot_exp_remain_krw:+,}원</div>
        </div>
      </div>

      <div class="card" style="padding: 0; overflow: hidden;">
        <table>
          <thead>
            <tr>
              <th style="padding: 10px 14px;">항목</th>
              <th style="text-align: right; padding: 10px 14px;">전월 ({prev_label})</th>
              <th style="text-align: right; padding: 10px 14px;">당월 ({edition_title})</th>
              <th style="text-align: right; padding: 10px 14px;">전월 대비 증감</th>
            </tr>
          </thead>
          <tbody>
            {mom_rows_html}
          </tbody>
        </table>
      </div>
    </div>

    <div class="deck-nav no-print">
      <div>슬라이드 {mom_slide_num} / {total_slides} (방향키 ← / → 로 전환)</div>
      <div>
        <button class="nav-btn" onclick="goToSlide(3)">◀ 지출 현황 보기</button>
        {mom_next_btn}
      </div>
    </div>
  </div>"""

    slide_4_html = ""
    if has_notes_slide:
        notes_title = str(notes_entry.get('title') or '참고 및 주요 메모')
        notes_subtitle = str(notes_entry.get('subtitle') or f'{edition_title} 추가 참고 정보')
        emp_gross_annual_krw = round(sum(
            (s['quantity'] * monthly_dps * fx_rate) for s in overseas_stocks if s['broker'] == '미래에셋'
        ) * 12)
        dep_kb_annual_krw = round(sum(
            (s['quantity'] * monthly_dps * fx_rate) for s in overseas_stocks if s['broker'] == 'KB증권'
        ) * 12)
        dep_ki_annual_krw = round(sum(
            (s['quantity'] * monthly_dps * fx_rate) for s in overseas_stocks if s['broker'] == '한국투자'
        ) * 12)
        dep_gross_annual_krw = dep_kb_annual_krw + dep_ki_annual_krw

        compact = len(note_items) >= 3
        card_pad = "16px 22px" if compact else "22px 26px"
        li_mb = "6px" if compact else "10px"
        title_fs = "19px" if compact else "22px"
        hl_fs = "15.5px" if compact else "17.5px"
        hl_mb = "10px" if compact else "14px"

        note_cards_html = ""
        for idx, n_item in enumerate(note_items, 1):
            if not isinstance(n_item, dict):
                continue
            cat = str(n_item.get('category') or '메모')
            title = str(n_item.get('title') or '')
            highlight = str(n_item.get('highlight') or '')
            details = n_item.get('details') or []
            details_li = "".join(
                f'<li style="margin-bottom: {li_mb}; line-height: 1.5; color: var(--text-main);">{str(d)}</li>'
                for d in details
            )
            annual_ref_html = ""
            if n_item.get('footer_label') and n_item.get('footer_value'):
                tone = str(n_item.get('footer_tone') or 'cyan')
                tone_map = {
                    'emerald': ("rgba(16, 185, 129, 0.08)", "rgba(16, 185, 129, 0.25)", "var(--emerald)"),
                    'amber': ("rgba(245, 158, 11, 0.08)", "rgba(245, 158, 11, 0.28)", "var(--amber)"),
                    'rose': ("rgba(244, 63, 94, 0.08)", "rgba(244, 63, 94, 0.25)", "var(--rose)"),
                    'cyan': ("rgba(56, 189, 248, 0.08)", "rgba(56, 189, 248, 0.25)", "var(--cyan)"),
                }
                box_bg, box_bd, val_color = tone_map.get(tone, tone_map['cyan'])
                annual_ref_html = f"""
                <div style="margin-top: 14px; padding: 14px 16px; border-radius: 8px; background: {box_bg}; border: 1px solid {box_bd}; display: flex; justify-content: space-between; align-items: center; gap: 12px; font-size: 15px;">
                  <span style="color: var(--text-muted);">{str(n_item['footer_label'])}</span>
                  <span style="font-size: 16.5px; font-weight: 800; color: {val_color};">{str(n_item['footer_value'])}</span>
                </div>"""
            elif n_item.get('show_annual_div_ref'):
                emp_headroom = 20_000_000 - emp_gross_annual_krw
                if emp_headroom >= 0:
                    emp_status = f'한도 여유 {emp_headroom:,}원 · 추가 건보료 0원'
                    box_bg, box_bd, val_color = "rgba(16, 185, 129, 0.08)", "rgba(16, 185, 129, 0.25)", "var(--emerald)"
                else:
                    emp_add_monthly = round(((-emp_headroom) / 12) * 0.0719 * 1.1314)
                    emp_status = f'초과 +{-emp_headroom:,}원 · 월 약 {emp_add_monthly:,}원'
                    box_bg, box_bd, val_color = "rgba(244, 63, 94, 0.08)", "rgba(244, 63, 94, 0.25)", "var(--rose)"
                annual_ref_html = f"""
                <div style="margin-top: 14px; padding: 14px 16px; border-radius: 8px; background: {box_bg}; border: 1px solid {box_bd}; display: flex; flex-direction: column; gap: 4px; font-size: 15px;">
                  <div style="display: flex; justify-content: space-between; align-items: center;">
                    <span style="color: var(--text-muted);">미래에셋증권 세전 연 배당(×12)</span>
                    <span style="font-weight: 800; color: {val_color};">{emp_gross_annual_krw:,}원 / 년</span>
                  </div>
                  <div style="text-align: right; font-size: 13.5px; font-weight: 600; color: var(--text-muted);">{emp_status}</div>
                </div>"""
            elif n_item.get('show_regional_div_ref'):
                dep_headroom = 20_000_000 - dep_gross_annual_krw
                if dep_headroom >= 0:
                    dep_status = f'한도 여유 {dep_headroom:,}원 · 피부양자 유지 (0원)'
                    box_bg, box_bd, val_color = "rgba(16, 185, 129, 0.08)", "rgba(16, 185, 129, 0.25)", "var(--emerald)"
                else:
                    reg_inc_hi = (dep_gross_annual_krw / 12) * 0.0719
                    reg_prop_hi = 559 * 211.5
                    reg_total_monthly = round((reg_inc_hi + reg_prop_hi) * 1.1314)
                    dep_status = f'초과 탈락 예상 · 월 {reg_total_monthly:,}원 (1주택 45%)'
                    box_bg, box_bd, val_color = "rgba(244, 63, 94, 0.08)", "rgba(244, 63, 94, 0.25)", "var(--rose)"
                annual_ref_html = f"""
                <div style="margin-top: 14px; padding: 14px 16px; border-radius: 8px; background: {box_bg}; border: 1px solid {box_bd}; display: flex; flex-direction: column; gap: 4px; font-size: 15px;">
                  <div style="display: flex; justify-content: space-between; align-items: center;">
                    <span style="color: var(--text-muted);">KB({dep_kb_annual_krw:,}원) + 한투({dep_ki_annual_krw:,}원)</span>
                    <span style="font-weight: 800; color: {val_color};">{dep_gross_annual_krw:,}원 / 년</span>
                  </div>
                  <div style="text-align: right; font-size: 13.5px; font-weight: 600; color: var(--text-muted);">{dep_status}</div>
                </div>"""
            highlight_html = (
                f'<div style="font-size: {hl_fs}; font-weight: 700; color: var(--amber); margin-bottom: {hl_mb};">{highlight}</div>'
                if highlight else ""
            )
            full_width_style = " grid-column: 1 / -1;" if n_item.get('full_width') else ""
            ul_fs = "14.5px" if compact else "15.5px"
            note_cards_html += f"""
            <div class="card" style="display: flex; flex-direction: column; justify-content: space-between; padding: {card_pad};{full_width_style}">
              <div>
                <div style="display: flex; align-items: center; gap: 8px; margin-bottom: 10px;">
                  <span style="font-size: 13px; font-weight: 700; color: var(--cyan); background: rgba(56, 189, 248, 0.12); border: 1px solid rgba(56, 189, 248, 0.3); padding: 4px 11px; border-radius: 999px;">{cat}</span>
                  <span style="font-size: 14px; color: var(--text-dim);">#{idx}</span>
                </div>
                <div style="font-size: {title_fs}; font-weight: 800; color: #fff; margin-bottom: 8px;">{title}</div>
                {highlight_html}
                <ul style="padding-left: 20px; font-size: {ul_fs}; color: var(--text-muted);">
                  {details_li}
                </ul>
              </div>
              {annual_ref_html}
            </div>"""

        notes_grid_class = "grid-2" if len(note_items) >= 2 else ""
        notes_grid_style = (
            "flex: 1; min-height: 0; overflow-y: auto; align-content: start; margin-bottom: 16px;"
            if len(note_items) >= 2
            else "flex: 1; min-height: 0; display: flex; flex-direction: column; justify-content: center; gap: 16px; margin-bottom: 16px;"
        )
    notes_prev_num = mom_slide_num if has_mom_slide else 3
    notes_prev_label = "◀ 전월 비교 보기" if has_mom_slide else "◀ 지출 현황 보기"
    slide_4_next_btn = (
        f'<button class="nav-btn" onclick="goToSlide({sim_slide_num})">추가 투자 시뮬레이션 ▶</button>'
        if has_sim_slide else ""
    )
    if has_notes_slide:
        slide_4_html = f"""
  <!-- SLIDE {notes_slide_num}: 참고 및 주요 메모 ({edition_title}) -->
  <div class="slide" id="slide-{notes_slide_num}">
    <div>
      <div class="slide-header">
        <div>
          <div class="slide-title">{notes_title}</div>
          <div class="slide-meta" style="margin-top: 4px;">{notes_subtitle}</div>
        </div>
        <div class="slide-meta" style="text-align: right;">REFERENCE NOTES • {edition_title}<br>{now_str}</div>
      </div>
    </div>

    <div class="{notes_grid_class}" style="{notes_grid_style}">
      {note_cards_html}
    </div>

    <div class="deck-nav no-print">
      <div>슬라이드 {notes_slide_num} / {total_slides} (방향키 ← / → 로 전환)</div>
      <div>
        <button class="nav-btn" onclick="goToSlide({notes_prev_num})">{notes_prev_label}</button>
        {slide_4_next_btn}
      </div>
    </div>
  </div>"""

    slide_5_html = ""
    if has_sim_slide:
        sim_prev_num = notes_slide_num if has_notes_slide else (mom_slide_num if has_mom_slide else 3)
        sim_prev_label = "◀ 참고 메모 보기" if has_notes_slide else ("◀ 전월 비교 보기" if has_mom_slide else "◀ 지출 현황 보기")
        holder_map = {"KB증권": "피부양자", "한국투자": "피부양자", "미래에셋": "직장가입자"}
        unit_krw = agnc_live_price * fx_rate

        def _calc_sim(alloc_map):
            all_rows = []
            for db_broker, display_name in EXPENSE_BROKER_ORDER:
                old_qty = sum(s['quantity'] for s in overseas_stocks if s['broker'] == db_broker)
                add_krw = round(float(alloc_map.get(db_broker, 0) or 0))
                add_qty = int(add_krw / unit_krw) if unit_krw > 0 else 0
                new_qty = old_qty + add_qty
                old_net_m = round(old_qty * monthly_dps * (1 - tax_rate) * fx_rate)
                add_net_m = round(add_qty * monthly_dps * (1 - tax_rate) * fx_rate)
                new_net_m = old_net_m + add_net_m
                new_gross_y = round(new_qty * monthly_dps * 12 * fx_rate)
                all_rows.append({
                    'db_broker': db_broker,
                    'display_name': display_name,
                    'holder': holder_map[db_broker],
                    'add_krw': add_krw,
                    'old_qty': old_qty,
                    'add_qty': add_qty,
                    'new_qty': new_qty,
                    'old_net_m': old_net_m,
                    'add_net_m': add_net_m,
                    'new_net_m': new_net_m,
                    'new_gross_y': new_gross_y,
                })
            # 3개 증권사 모두 표시 (추가 투자 없는 계좌 포함)
            rows = all_rows
            dep_gross_y = sum(r['new_gross_y'] for r in all_rows if r['holder'] == '피부양자')
            emp_gross_y = sum(r['new_gross_y'] for r in all_rows if r['holder'] == '직장가입자')
            dep_fee_m = (
                round(((dep_gross_y / 12) * 0.0719 + 559 * 211.5) * 1.1314)
                if dep_gross_y > 20_000_000 else 0
            )
            dep_fee_m_60 = (
                round(((dep_gross_y / 12) * 0.0719 + 659 * 211.5) * 1.1314)
                if dep_gross_y > 20_000_000 else 0
            )
            emp_fee_m = (
                round(((emp_gross_y - 20_000_000) / 12) * 0.0719 * 1.1314)
                if emp_gross_y > 20_000_000 else 0
            )
            return {
                'rows': rows,
                'tot_add_krw': sum(r['add_krw'] for r in rows),
                'tot_old_qty': sum(r['old_qty'] for r in rows),
                'tot_add_qty': sum(r['add_qty'] for r in rows),
                'tot_new_qty': sum(r['new_qty'] for r in rows),
                'tot_old_net_m': sum(r['old_net_m'] for r in rows),
                'tot_add_net_m': sum(r['add_net_m'] for r in rows),
                'tot_new_net_m': sum(r['new_net_m'] for r in rows),
                'tot_new_gross_y': sum(r['new_gross_y'] for r in rows),
                'all_new_net_m': sum(r['new_net_m'] for r in all_rows),
                'dep_gross_y': dep_gross_y,
                'emp_gross_y': emp_gross_y,
                'dep_fee_m': dep_fee_m,
                'dep_fee_m_60': dep_fee_m_60,
                'emp_fee_m': emp_fee_m,
                'tot_fee_m': dep_fee_m + emp_fee_m,
            }

        sim = _calc_sim(sim_page['allocations'])

        sim_title = str(sim_page.get('title') or '퇴직금 추가 투자 시뮬레이션')
        sim_alloc_sub = " · ".join(
            f"{r['display_name']} {r['add_krw']:,}원"
            for r in sim['rows'] if r['add_krw'] > 0
        )
        sim_spend_map = sim_page.get('spend_mapping') or {}
        sim_cards_html = ""
        for r in sim['rows']:
            has_add = r['add_krw'] > 0
            exp_meta = expense_meta_by_broker.get(r['db_broker'], {})
            sim_meta = sim_spend_map.get(r['db_broker'], {}) if isinstance(sim_spend_map, dict) else {}
            purpose_val = str(sim_meta.get('purpose') or exp_meta.get('purpose') or '').strip()
            sim_purpose_html = _purpose_badge(purpose_val)
            usual_spend_text = str(sim_meta.get('usual_spend') or '').strip()
            header_badge = (
                f'<span style="font-size: 16px; font-weight: 800; color: var(--cyan); white-space: nowrap;">{r["add_krw"]:,}원 추가 투자</span>'
                if has_add
                else '<span style="font-size: 15px; font-weight: 700; color: var(--text-dim); white-space: nowrap;">추가 투자 없음</span>'
            )
            add_amt_html = (
                f'<span style="font-weight: 700; color: var(--cyan);">{r["add_krw"]:,}원</span> <span style="font-size: 13.5px; color: var(--text-dim); font-weight: 500;">(+{r["add_qty"]:,}주)</span>'
                if has_add
                else '<span style="color: var(--text-dim); font-weight: 600;">0원 (유지)</span>'
            )
            add_div_html = (
                f'<span style="font-weight: 700; color: var(--cyan);">+{r["add_net_m"]:,}원</span>'
                if has_add
                else '<span style="color: var(--text-dim); font-weight: 600;">0원</span>'
            )
            usual_row_html = (
                f"""<tr>
                  <td style="color: var(--text-muted); padding: 10px 14px;">예상 지출</td>
                  <td style="text-align: right; font-weight: 700; color: var(--amber); white-space: nowrap; padding: 10px 14px;">{usual_spend_text}</td>
                </tr>"""
                if usual_spend_text else ""
            )
            sim_cards_html += f"""
        <div class="card" style="padding: 0; overflow: hidden; display: flex; flex-direction: column;">
          <div class="panel-header">
            <div class="panel-title" style="display: flex; align-items: center; gap: 8px;">{r['display_name']} {sim_purpose_html}</div>
            {header_badge}
          </div>
          <div style="flex: 1; display: flex; flex-direction: column; justify-content: center;">
            <table>
              <tbody>
                <tr>
                  <td style="color: var(--text-muted); padding: 10px 14px;">추가 투자 금액</td>
                  <td style="text-align: right; white-space: nowrap; padding: 10px 14px;">{add_amt_html}</td>
                </tr>
                <tr>
                  <td style="color: var(--text-muted); padding: 10px 14px;">기존 수량 / 월 배당</td>
                  <td style="text-align: right; white-space: nowrap; padding: 10px 14px;">{r['old_qty']:,.0f}주 · {r['old_net_m']:,}원</td>
                </tr>
                <tr>
                  <td style="color: var(--text-muted); padding: 10px 14px;">추가 예상 월 배당</td>
                  <td style="text-align: right; white-space: nowrap; padding: 10px 14px;">{add_div_html}</td>
                </tr>
                <tr>
                  <td style="color: var(--text-muted); padding: 10px 14px;">투자 후 보유 수량</td>
                  <td style="text-align: right; font-weight: 700; white-space: nowrap; padding: 10px 14px;">{r['new_qty']:,.0f}주</td>
                </tr>
                {usual_row_html}
              </tbody>
            </table>
          </div>
          <div style="border-top: 1px solid var(--border-card); padding: 14px 18px; background: rgba(16, 185, 129, 0.06); display: flex; flex-direction: column; gap: 8px; font-size: 14.5px;">
            <div style="display: flex; justify-content: space-between; color: var(--text-muted);">
              <span>예상 연 배당 (세후 / 세전)</span>
              <span style="font-weight: 600; color: var(--text-main); white-space: nowrap;">{r['new_net_m'] * 12:,}원 / {r['new_gross_y']:,}원</span>
            </div>
            <div style="display: flex; justify-content: space-between; align-items: center;">
              <span style="color: var(--text-muted); font-weight: 700;">예상 월 배당 (실수령)</span>
              <span style="font-size: 24px; font-weight: 800; color: var(--emerald); white-space: nowrap;">{r['new_net_m']:,}원</span>
            </div>
          </div>
        </div>"""

        slide_5_html = f"""
  <!-- SLIDE {sim_slide_num}: {sim_title} ({edition_title}) -->
  <div class="slide" id="slide-{sim_slide_num}">
    <div>
      <div class="slide-header">
        <div>
          <div class="slide-title">{sim_title}</div>
        </div>
        <div class="slide-meta" style="text-align: right;">INVESTMENT SIMULATION • {edition_title}<br>{now_str}</div>
      </div>

      <div class="grid-3" style="margin-bottom: 16px;">
        <div class="card">
          <div class="kpi-label">총 추가 투자금</div>
          <div class="kpi-value">{sim['tot_add_krw']:,}원</div>
          <div class="kpi-sub">{sim_alloc_sub}</div>
        </div>
        <div class="card">
          <div class="kpi-label">추가 월 배당 증가 (실수령)</div>
          <div class="kpi-value" style="color: var(--cyan);">+{sim['tot_add_net_m']:,}원</div>
          <div class="kpi-sub">+{sim['tot_add_qty']:,}주 추가 매수 (15% 세후)</div>
        </div>
        <div class="card card-highlight">
          <div class="kpi-label">투자 후 예상 월 배당 (3계좌 합계)</div>
          <div class="kpi-value" style="color: var(--emerald);">{sim['tot_new_net_m']:,}원</div>
          <div class="kpi-sub">기존 {sim['tot_old_net_m']:,}원 → 총 {sim['tot_new_qty']:,.0f}주 (KB·한투·미래)</div>
        </div>
      </div>
    </div>

    <div class="grid-3" style="flex: 1; min-height: 0; align-items: stretch; margin-bottom: 16px;">
      {sim_cards_html}
    </div>

    <div class="deck-nav no-print">
      <div>슬라이드 {sim_slide_num} / {total_slides} (방향키 ← / → 로 전환)</div>
      <div>
        <button class="nav-btn" onclick="goToSlide({sim_prev_num})">{sim_prev_label}</button>
      </div>
    </div>
  </div>"""

    prev_broker_qty = (prev_snap.get('broker_qty') or {}) if prev_snap else {}
    s1_total_delta = f" · {_fmt_delta_html(grand_total_eval_krw, prev_snap.get('grand_total_eval_krw'))}" if prev_snap else ""
    s1_dom_delta = f" · {_fmt_delta_html(tot_dom_eval, prev_snap.get('tot_dom_eval_krw'))}" if prev_snap else ""
    s1_ovs_delta = f" · {_fmt_delta_html(tot_ovs_eval_krw, prev_snap.get('tot_ovs_eval_krw'))}" if prev_snap else ""
    s1_ovs_qty_delta = (
        f" <span style='font-size:13px;'>({_fmt_delta_html(tot_ovs_qty, prev_snap.get('tot_ovs_qty'), unit='주', show_pct=False, prefix='')})</span>"
        if (prev_snap and prev_snap.get('tot_ovs_qty') is not None and round(tot_ovs_qty - prev_snap.get('tot_ovs_qty')) != 0) else ""
    )

    def _broker_qty_delta_badge(broker_name, cur_q):
        pq = prev_broker_qty.get(broker_name)
        if pq is None or round(cur_q - pq) == 0:
            return ""
        return f'<div style="font-size:12.5px;">{_fmt_delta_html(cur_q, pq, unit=" 주", show_pct=False, prefix="전월 대비 ")}</div>'

    if has_actual_div:
        slide_2_meta = f"AGNC 인베스트먼트 (보유 {tot_ovs_qty:,.0f}주 · {disp_pay_date} 실수령 등록 기준)"
        slide_2_kpi1_label = "이번 달 실수령액 (실제 입금)"
        slide_2_kpi1_val = f"{disp_net_div_krw:,}원"
        slide_2_kpi1_sub = f"${disp_net_div_usd:,.2f}" + (f" · {_fmt_delta_html(disp_net_div_krw, prev_div_total_krw)}" if prev_div_total_krw is not None else " (통장 입금액)")
        slide_2_kpi2_label = "현재 전량 기준 다음 달 예상 (세후)"
        slide_2_kpi2_val = f"{round(net_div_krw):,}원"
        slide_2_kpi2_sub = f"${net_div_usd:,.2f} (배당락 후 매수분 포함 {tot_ovs_qty:,.0f}주)"
        slide_2_thead = """
            <tr>
              <th>증권사 (계좌)</th>
              <th style="text-align:right;">보유수량</th>
              <th style="text-align:right;">적용 환율</th>
              <th style="text-align:right;">실수령액 (USD)</th>
              <th style="text-align:right;">실수령액 (원화)</th>
              <th style="text-align:right;">전월 대비</th>
              <th style="text-align:right;">비중</th>
            </tr>"""
        slide_2_rows_html = ""
        for s in overseas_stocks:
            pb_div = prev_div_map.get(s['broker'], {}).get('net_krw') if prev_div_map else ((prev_snap.get('div_broker_net_krw') or {}).get(s['broker']) if prev_snap else None)
            pb_delta = _fmt_delta_html(s['act_net_krw'], pb_div, prefix="") if pb_div is not None else "-"
            share_pct = (s['act_net_krw'] / disp_net_div_krw * 100) if disp_net_div_krw > 0 else 0
            slide_2_rows_html += f"""
            <tr>
              <td><strong>{s['broker']}</strong></td>
              <td style="text-align:right;">{s['quantity']:,.0f} 주</td>
              <td style="text-align:right;">{s['act_fx']:,.1f}원</td>
              <td style="text-align:right; font-weight:700;">${s['act_net_usd']:,.2f}</td>
              <td style="text-align:right; font-weight:700; color:var(--emerald);">{round(s['act_net_krw']):,}원</td>
              <td style="text-align:right;">{pb_delta}</td>
              <td style="text-align:right; color:var(--text-dim);">{share_pct:.1f}%</td>
            </tr>"""
        tot_div_delta_cell = _fmt_delta_html(disp_net_div_krw, prev_div_total_krw, prefix="") if prev_div_total_krw is not None else "-"
        slide_2_rows_html += f"""
            <tr style="background:rgba(255,255,255,0.03); font-weight:800;">
              <td style="text-align:center;">합 계</td>
              <td style="text-align:right;">{tot_ovs_qty:,.0f} 주</td>
              <td style="text-align:right;">-</td>
              <td style="text-align:right; color:var(--emerald);">${disp_net_div_usd:,.2f}</td>
              <td style="text-align:right; color:var(--emerald); font-size:18px;">{disp_net_div_krw:,}원</td>
              <td style="text-align:right;">{tot_div_delta_cell}</td>
              <td style="text-align:right;">100.0%</td>
            </tr>"""
    else:
        slide_2_meta = f"AGNC 인베스트먼트 (총 {tot_ovs_qty:,.0f} 주)"
        slide_2_kpi1_label = "이번 달 실수령액 (세후 15% 공제)"
        slide_2_kpi1_val = f"{round(net_div_krw):,}원"
        slide_2_kpi1_sub = f"${net_div_usd:,.2f} (통장 입금액)" + (f" · {_fmt_delta_html(net_div_krw, prev_div_total_krw)}" if prev_div_total_krw is not None else "")
        slide_2_kpi2_label = "세전 배당 총액"
        slide_2_kpi2_val = f"{round(gross_div_krw):,}원"
        slide_2_kpi2_sub = f"${gross_div_usd:,.2f} (주당 $0.12 · 3개 계좌 합산)"
        has_prev_div_col = prev_div_total_krw is not None
        prev_col_th = '<th style="text-align:right;">전월 대비</th>' if has_prev_div_col else ""
        slide_2_thead = f"""
            <tr>
              <th>증권사 (계좌)</th>
              <th style="text-align:right;">보유수량</th>
              <th style="text-align:right;">주당 배당금</th>
              <th style="text-align:right;">세전 배당금 (USD)</th>
              <th style="text-align:right;">실수령액 (USD, 15% 공제)</th>
              <th style="text-align:right;">실수령액 (원화 환산)</th>
              {prev_col_th}
              <th style="text-align:right;">비중</th>
            </tr>"""
        slide_2_rows_html = ""
        for s in overseas_stocks:
            pb_div = (prev_snap.get('div_broker_net_krw') or {}).get(s['broker']) if prev_snap else None
            pb_td = f'<td style="text-align:right;">{_fmt_delta_html(s["net_div_krw"], pb_div, prefix="") if pb_div is not None else "-"}</td>' if has_prev_div_col else ""
            slide_2_rows_html += f"""
            <tr>
              <td><strong>{s['broker']}</strong></td>
              <td style="text-align:right;">{s['quantity']:,.0f} 주</td>
              <td style="text-align:right;">${monthly_dps:.2f}</td>
              <td style="text-align:right;">${(s['quantity'] * monthly_dps):,.2f}</td>
              <td style="text-align:right; font-weight:700;">${s['net_div_usd']:,.2f}</td>
              <td style="text-align:right; font-weight:700; color:var(--emerald);">{s['net_div_krw']:,.0f}원</td>
              {pb_td}
              <td style="text-align:right; color:var(--text-dim);">{s['quantity'] / tot_ovs_qty * 100:.1f}%</td>
            </tr>"""
        tot_prev_td = f'<td style="text-align:right;">{_fmt_delta_html(net_div_krw, prev_div_total_krw, prefix="")}</td>' if has_prev_div_col else ""
        slide_2_rows_html += f"""
            <tr style="background:rgba(255,255,255,0.03); font-weight:800;">
              <td style="text-align:center;">합 계</td>
              <td style="text-align:right;">{tot_ovs_qty:,.0f} 주</td>
              <td style="text-align:right;">${monthly_dps:.2f}</td>
              <td style="text-align:right;">${gross_div_usd:,.2f}</td>
              <td style="text-align:right; color:var(--emerald);">${net_div_usd:,.2f}</td>
              <td style="text-align:right; color:var(--emerald); font-size:18px;">{net_div_krw:,.0f}원</td>
              {tot_prev_td}
              <td style="text-align:right;">100.0%</td>
            </tr>"""

    s3_div_sub = f"KB·한투·미래 합산" + (f" · {_fmt_delta_html(tot_exp_div_krw, prev_div_total_krw)}" if prev_div_total_krw is not None else "")
    s3_spent_sub = "등록된 카드 사용 합계" + (f" · {_fmt_delta_html(tot_exp_spent_krw, prev_spent_total_krw, inverse_good=True)}" if prev_spent_total_krw is not None else "")
    s3_remain_sub = "배당금 실수령액 − 지출 합계" + (f" · {_fmt_delta_html(tot_exp_remain_krw, prev_remain_total_krw, show_pct=False)}" if prev_remain_total_krw is not None else "")
    tot_exp_remain_str = f"+{tot_exp_remain_krw:,}원" if tot_exp_remain_krw > 0 else f"{tot_exp_remain_krw:,}원"

    html_content = f"""<!DOCTYPE html>
<html lang="ko">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>보유 자산 및 이번 달 배당금 현황 ({edition_title})</title>
<link rel="stylesheet" href="https://cdn.jsdelivr.net/gh/orioncactus/pretendard/dist/web/static/pretendard.css">
<style>
:root {{
  --bg-main: #0a0e17;
  --bg-card: rgba(18, 24, 38, 0.85);
  --border-card: rgba(255, 255, 255, 0.08);
  --text-main: #f1f5f9;
  --text-muted: #94a3b8;
  --text-dim: #64748b;
  --emerald: #10b981;
  --cyan: #38bdf8;
  --amber: #f59e0b;
  --rose: #f43f5e;
}}

* {{
  box-sizing: border-box;
  margin: 0;
  padding: 0;
  font-family: 'Pretendard', -apple-system, BlinkMacSystemFont, sans-serif;
}}

body {{
  background-color: var(--bg-main);
  color: var(--text-main);
  min-height: 100vh;
  display: flex;
  justify-content: center;
  align-items: center;
  padding: 20px;
}}

.deck-container {{
  width: 100%;
  max-width: 1460px;
  aspect-ratio: 16 / 9;
  max-height: 92vh;
  background: #0f1523;
  border: 1px solid var(--border-card);
  border-radius: 16px;
  box-shadow: 0 20px 40px rgba(0, 0, 0, 0.8);
  position: relative;
  overflow: hidden;
  display: flex;
  flex-direction: column;
}}

.slide {{
  display: none;
  width: 100%;
  height: 100%;
  padding: 32px 46px 24px 46px;
  flex-direction: column;
  justify-content: space-between;
  overflow-y: auto;
}}

.slide.active {{
  display: flex;
}}

.slide-header {{
  display: flex;
  justify-content: space-between;
  align-items: flex-end;
  border-bottom: 1px solid var(--border-card);
  padding-bottom: 14px;
  margin-bottom: 18px;
}}

.slide-title {{
  font-size: 32px;
  font-weight: 800;
  color: #fff;
}}

.slide-meta {{
  font-size: 15px;
  color: var(--text-muted);
}}

.grid-2 {{
  display: grid;
  grid-template-columns: 1fr 1fr;
  gap: 20px;
  align-items: stretch;
}}

.grid-3 {{
  display: grid;
  grid-template-columns: repeat(3, 1fr);
  gap: 16px;
}}

.grid-4 {{
  display: grid;
  grid-template-columns: repeat(4, 1fr);
  gap: 16px;
}}

.panel-header {{
  display: flex;
  justify-content: space-between;
  align-items: center;
  padding: 14px 20px;
  border-bottom: 1px solid var(--border-card);
  background: rgba(255, 255, 255, 0.03);
}}

.panel-title {{
  font-size: 18px;
  font-weight: 700;
  color: #fff;
}}

.card {{
  background: var(--bg-card);
  border: 1px solid var(--border-card);
  border-radius: 10px;
  padding: 18px 22px;
}}

.card-highlight {{
  border-color: rgba(16, 185, 129, 0.4);
  background: rgba(16, 185, 129, 0.05);
}}

.kpi-label {{
  font-size: 14px;
  font-weight: 600;
  color: var(--text-muted);
  margin-bottom: 4px;
}}

.kpi-value {{
  font-size: 30px;
  font-weight: 800;
  color: #fff;
}}

.kpi-sub {{
  font-size: 14px;
  color: var(--text-dim);
  margin-top: 4px;
}}

table {{
  width: 100%;
  border-collapse: collapse;
  font-size: 15px;
}}

th {{
  background: rgba(255, 255, 255, 0.04);
  color: var(--text-muted);
  text-align: left;
  padding: 11px 14px;
  font-size: 14px;
  font-weight: 600;
  border-bottom: 1px solid var(--border-card);
}}

td {{
  padding: 12px 14px;
  border-bottom: 1px solid rgba(255, 255, 255, 0.04);
}}

.deck-nav {{
  display: flex;
  justify-content: space-between;
  align-items: center;
  padding-top: 12px;
  border-top: 1px solid var(--border-card);
  font-size: 14px;
  color: var(--text-dim);
}}

.nav-btn {{
  background: rgba(255, 255, 255, 0.08);
  border: 1px solid var(--border-card);
  color: #fff;
  padding: 8px 16px;
  border-radius: 6px;
  font-size: 14px;
  font-weight: 600;
  cursor: pointer;
}}

.nav-btn:hover {{
  background: rgba(255, 255, 255, 0.15);
}}

@media print {{
  body {{ background: #0a0e17 !important; padding: 0 !important; }}
  .deck-container {{ width: 16in !important; height: auto !important; border: none !important; }}
  .slide {{ display: flex !important; width: 16in !important; height: 9in !important; page-break-after: always; padding: 0.6in !important; }}
  .no-print {{ display: none !important; }}
}}
</style>
</head>
<body>

<div class="deck-container">

  <!-- ==========================================
       SLIDE 1: 현재 주가 & 환율 기준 자산 잔액 현황
       ========================================== -->
  <div class="slide active" id="slide-1">
    <div>
      <div class="slide-header">
        <div>
          <div style="font-size:14px; color:var(--cyan); font-weight:700; margin-bottom:4px;">ASSET BALANCE • {edition_title}</div>
          <h1 class="slide-title">보유 자산 잔액 현황</h1>
        </div>
        <div class="slide-meta">{now_str} (적용 환율: 1$ = {fx_rate:,.1f}원)</div>
      </div>

      <!-- 상단 핵심 잔액 집계 카드 -->
      <div class="grid-3" style="margin-bottom: 20px;">
        <div class="card card-highlight">
          <div class="kpi-label">총 보유 자산 잔액</div>
          <div class="kpi-value" style="color:var(--emerald);">{grand_total_eval_krw:,.0f}원</div>
          <div class="kpi-sub">국내 {dom_ratio:.1f}% · 해외 {ovs_ratio:.1f}%{s1_total_delta}</div>
        </div>
        <div class="card">
          <div class="kpi-label">국내주식 잔액</div>
          <div class="kpi-value" style="color:var(--amber);">{tot_dom_eval:,.0f}원</div>
          <div class="kpi-sub">{len(domestic_stocks)}종목 보유{s1_dom_delta}</div>
        </div>
        <div class="card">
          <div class="kpi-label">해외주식 잔액</div>
          <div class="kpi-value" style="color:var(--cyan);">{tot_ovs_eval_krw:,.0f}원</div>
          <div class="kpi-sub">${tot_ovs_eval_usd:,.2f}{s1_ovs_delta}</div>
        </div>
      </div>

      <!-- 좌(국내주식) / 우(해외주식) 2단 분할 테이블 (평가손익 없이 잔액만 표시) -->
      <div class="grid-2">
        <!-- 왼쪽: 국내주식 -->
        <div class="card" style="padding:0; overflow:hidden; display:flex; flex-direction:column;">
          <div class="panel-header">
            <div class="panel-title"><span style="color:var(--amber);">●</span> 국내주식</div>
            <div style="font-size:18px; font-weight:800; color:var(--amber);">{tot_dom_eval:,.0f}원</div>
          </div>
          <table style="flex:1;">
            <thead>
              <tr>
                <th>종목명</th>
                <th style="text-align:right;">보유수량</th>
                <th style="text-align:right;">현재가</th>
                <th style="text-align:right;">잔액</th>
              </tr>
            </thead>
            <tbody>
              {"".join([f'''
              <tr>
                <td><strong>{s['name']}</strong> <span style="font-size:13px; color:var(--text-dim);">({s['code']})</span></td>
                <td style="text-align:right;">{s['quantity']:,} 주</td>
                <td style="text-align:right;">{s['current_price']:,.0f}원</td>
                <td style="text-align:right; font-weight:700;">{s['eval_value']:,.0f}원</td>
              </tr>
              ''' for s in domestic_stocks])}
            </tbody>
            <tfoot>
              <tr style="background:rgba(255,255,255,0.03); font-weight:800;">
                <td>국내주식 합계</td>
                <td style="text-align:right;">{sum(s['quantity'] for s in domestic_stocks):,} 주</td>
                <td></td>
                <td style="text-align:right; color:var(--amber); font-size:17px;">{tot_dom_eval:,.0f}원</td>
              </tr>
            </tfoot>
          </table>
        </div>

        <!-- 오른쪽: 해외주식 -->
        <div class="card" style="padding:0; overflow:hidden; display:flex; flex-direction:column;">
          <div class="panel-header">
            <div class="panel-title"><span style="color:var(--cyan);">●</span> 해외주식</div>
            <div style="font-size:18px; font-weight:800; color:var(--cyan);">{tot_ovs_eval_krw:,.0f}원</div>
          </div>
          <table style="flex:1;">
            <thead>
              <tr>
                <th>종목 (증권사)</th>
                <th style="text-align:right;">보유수량</th>
                <th style="text-align:right;">현재가</th>
                <th style="text-align:right;">잔액 (KRW / USD)</th>
              </tr>
            </thead>
            <tbody>
              {"".join([f'''
              <tr>
                <td><strong>{s['name']}</strong><div style="font-size:13px; color:var(--text-dim);">{s['broker']}</div></td>
                <td style="text-align:right;">{s['quantity']:,.0f} 주{_broker_qty_delta_badge(s['broker'], s['quantity'])}</td>
                <td style="text-align:right;">${s['current_price']:.2f}</td>
                <td style="text-align:right; font-weight:700;">
                  {s['eval_krw']:,.0f}원
                  <div style="font-size:13px; color:var(--text-dim); font-weight:500;">${s['eval_usd']:,.2f}</div>
                </td>
              </tr>
              ''' for s in overseas_stocks])}
            </tbody>
            <tfoot>
              <tr style="background:rgba(255,255,255,0.03); font-weight:800;">
                <td>해외주식 합계</td>
                <td style="text-align:right;">{tot_ovs_qty:,.0f} 주{s1_ovs_qty_delta}</td>
                <td></td>
                <td style="text-align:right; color:var(--cyan); font-size:17px;">
                  {tot_ovs_eval_krw:,.0f}원
                  <div style="font-size:13px; color:var(--text-dim); font-weight:500;">${tot_ovs_eval_usd:,.2f}</div>
                </td>
              </tr>
            </tfoot>
          </table>
        </div>
      </div>
    </div>

    <div class="deck-nav no-print">
      <div>슬라이드 1 / {total_slides} (방향키 ← / → 로 전환)</div>
      <div>
        <button class="nav-btn" onclick="goToSlide(2)">배당금 현황 보기 ▶</button>
      </div>
    </div>
  </div>

  <!-- ==========================================
       SLIDE 2: 이번 달 배당금 수령 현황
       ========================================== -->
  <div class="slide" id="slide-2">
    <div>
      <div class="slide-header">
        <div>
          <div style="font-size:14px; color:var(--emerald); font-weight:700; margin-bottom:4px;">MONTHLY DIVIDEND • {edition_title}</div>
          <h1 class="slide-title">이번 달 배당금 수령 현황</h1>
        </div>
        <div class="slide-meta">{slide_2_meta}</div>
      </div>

      <!-- 배당 핵심 KPI -->
      <div class="grid-2" style="margin-bottom: 20px;">
        <div class="card card-highlight">
          <div class="kpi-label">{slide_2_kpi1_label}</div>
          <div class="kpi-value" style="color:var(--emerald);">{slide_2_kpi1_val}</div>
          <div class="kpi-sub">{slide_2_kpi1_sub}</div>
        </div>
        <div class="card">
          <div class="kpi-label">{slide_2_kpi2_label}</div>
          <div class="kpi-value">{slide_2_kpi2_val}</div>
          <div class="kpi-sub">{slide_2_kpi2_sub}</div>
        </div>
      </div>

      <!-- 증권사별 계좌 배당 입금 명세 -->
      <div class="card" style="padding:0; overflow:hidden;">
        <table>
          <thead>
            {slide_2_thead}
          </thead>
          <tbody>
            {slide_2_rows_html}
          </tbody>
        </table>
      </div>
    </div>

    <div class="deck-nav no-print">
      <div>슬라이드 2 / {total_slides} (방향키 ← / → 로 전환)</div>
      <div>
        <button class="nav-btn" onclick="goToSlide(1)">◀ 자산 현황 보기</button>
        <button class="nav-btn" onclick="goToSlide(3)">지출 현황 보기 ▶</button>
      </div>
    </div>
  </div>

  <!-- SLIDE 3: 지출 현황 (원화 전용) -->
  <div class="slide" id="slide-3">
    <div>
      <div class="slide-header">
        <div>
          <div class="slide-title">지출 현황</div>
          <div class="slide-meta" style="margin-top: 4px;">계좌별 이번 달 실수령 배당금 대비 지출 및 잔액 (원화 전용)</div>
        </div>
        <div class="slide-meta" style="text-align: right;">EXPENSE STATUS • {edition_title}<br>{now_str}</div>
      </div>

      <div class="grid-3" style="margin-bottom: 16px;">
        <div class="card card-highlight">
          <div class="kpi-label">이번 달 배당금 (실수령 합계)</div>
          <div class="kpi-value" style="color: var(--emerald);">{tot_exp_div_krw:,}원</div>
          <div class="kpi-sub">{s3_div_sub}</div>
        </div>
        <div class="card">
          <div class="kpi-label">지출 합계</div>
          <div class="kpi-value">{tot_exp_spent_krw:,}원</div>
          <div class="kpi-sub">{s3_spent_sub}</div>
        </div>
        <div class="card">
          <div class="kpi-label">잔액</div>
          <div class="kpi-value" style="color: {tot_exp_remain_color};">{tot_exp_remain_str}</div>
          <div class="kpi-sub">{s3_remain_sub}</div>
        </div>
      </div>
    </div>

    <div class="grid-3" style="flex: 1; min-height: 0; align-items: stretch; margin-bottom: 16px;">
      {expense_cols_html}
    </div>

    <div class="deck-nav no-print">
      <div>슬라이드 3 / {total_slides} (방향키 ← / → 로 전환)</div>
      <div>
        <button class="nav-btn" onclick="goToSlide(2)">◀ 배당금 현황 보기</button>
        {slide_3_next_btn}
      </div>
    </div>
  </div>
{slide_mom_html}
{slide_4_html}
{slide_5_html}

</div>

<script>
let currentSlide = 1;
const totalSlides = {total_slides};
function goToSlide(n) {{
  currentSlide = Math.max(1, Math.min(totalSlides, n));
  for (let i = 1; i <= totalSlides; i++) {{
    document.getElementById('slide-' + i).classList.toggle('active', currentSlide === i);
  }}
}}
window.addEventListener('keydown', (e) => {{
  if (e.key === 'ArrowRight' || e.key === ' ' || e.key === 'PageDown') {{
    goToSlide(currentSlide + 1);
  }} else if (e.key === 'ArrowLeft' || e.key === 'PageUp') {{
    goToSlide(currentSlide - 1);
  }}
}});
</script>
</body>
</html>
"""

    os.makedirs(OUTPUT_DIR, exist_ok=True)
    clean_month_str = target_month.replace("-", "_")
    output_filename = f"asset_report_{clean_month_str}.html"
    output_path = os.path.join(OUTPUT_DIR, output_filename)

    with open(output_path, "w", encoding="utf-8") as f:
        f.write(html_content)

    save_snapshot(target_month, {
        "month": target_month,
        "label": edition_title,
        "fx_rate": round(fx_rate, 2),
        "agnc_price": round(agnc_live_price, 4),
        "grand_total_eval_krw": round(grand_total_eval_krw),
        "tot_dom_eval_krw": round(tot_dom_eval),
        "tot_ovs_eval_krw": round(tot_ovs_eval_krw),
        "tot_ovs_eval_usd": round(tot_ovs_eval_usd, 2),
        "tot_ovs_qty": round(tot_ovs_qty),
        "broker_qty": {s['broker']: round(s['quantity']) for s in overseas_stocks},
        "div_net_krw": disp_net_div_krw,
        "div_net_usd": round(disp_net_div_usd, 2),
        "div_broker_net_krw": {
            s['broker']: round(s['act_net_krw'] if has_actual_div else s['net_div_krw'])
            for s in overseas_stocks
        },
        "spent_krw": tot_exp_spent_krw,
        "spent_by_broker": {c['db_broker']: c['spent_krw'] for c in expense_columns},
    })

    print("=" * 60)
    print(f"✅ [{edition_title}] 자산 및 이번 달 배당금 보고서 생성 완료")
    print(f"• 저장 파일: {output_path}")
    print(f"• 총 평가금액: {grand_total_eval_krw:,.0f}원 (손익 {'+' if grand_total_profit_krw >= 0 else ''}{grand_total_profit_krw:,.0f}원 / {grand_total_profit_rate:.2f}%)")
    print(f"• 이번 달 배당금(실수령): {disp_net_div_krw:,}원 (${disp_net_div_usd:,.2f} / 입금일: {disp_pay_date})")
    print("=" * 60)
    return output_path

if __name__ == '__main__':
    parser = argparse.ArgumentParser(description="자산 및 배당금 현황 보고서 생성기")
    parser.add_argument("--month", "-m", type=str, default=None, help="대상 월 (예: 2026-10)")
    parser.add_argument("--force", "-f", action="store_true", help="이미 생성된 과거 월 보고서를 강제로 덮어쓰기")
    parser.add_argument("--actual-div", action="store_true", help="tr_dividend_history에 등록된 실제 입금 배당액 우선 사용")
    args = parser.parse_args()
    run_monthly_report(args.month, force=args.force, use_actual_div=args.actual_div)
