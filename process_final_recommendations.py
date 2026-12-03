# -*- coding: utf-8 -*-
"""
STEP 3 & 4 — 정성 평가 및 최종 1~10위 선발 & DB 적재
역할: pool_context_top20.json 데이터(코스피 50 + 코스닥 50)를 로드하여 뉴스 감성, 공시 가감점, 추세·수급 보정을 반영하고,
      코스피(kospi), 코스닥(kosdaq) 각각 최종 상위 10개 종목(총 20선)을 선발해 DB 및 sector_recommendations.json에 저장한다.
"""
import sys
import os
import json
import sqlite3
from datetime import datetime
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
TRADE_DIR = PROJECT_ROOT / 'trade'
SQLITE_PATH = TRADE_DIR / 'trade.db'

def analyze_news_sentiment(news_list):
    pos_words = ['호재', '수주', '흑자', '성장', '계약', '최고', '상승', '신제품', '개발', '전환', '협약', '인수', '진입', '독점', '상위', '우수', '돌파', '강세', 'M&A']
    neg_words = ['악재', '소송', '적자', '하락', '횡령', '배임', '감소', '감원', '피소', '위험', '논란', '위기', '부진', '약세', '우려', '손실', '취소']
    
    news_score = 50.0
    enriched_news = []
    
    for n in news_list:
        title = n.get('title', '')
        score_change = 0
        sentiment = 'neutral'
        reason = '특이 사항 없는 중립 기사입니다.'
        
        found_pos = [w for w in pos_words if w in title]
        found_neg = [w for w in neg_words if w in title]
        
        if found_pos and not found_neg:
            score_change = 5
            sentiment = 'positive'
            reason = f"긍정 키워드({', '.join(found_pos)})가 감지되었습니다."
        elif found_neg and not found_pos:
            score_change = -5
            sentiment = 'negative'
            reason = f"부정 키워드({', '.join(found_neg)})가 감지되었습니다."
        elif found_pos and found_neg:
            sentiment = 'neutral'
            reason = "긍정/부정 키워드가 동시에 감지되었습니다."
            
        news_score += score_change
        enriched_news.append({
            'title': title,
            'link': n.get('link', ''),
            'source': n.get('source', '네이버 금융'),
            'date': n.get('date', ''),
            'sentiment': sentiment,
            'reason': reason
        })
        
    news_score = max(0.0, min(100.0, news_score))
    return enriched_news, news_score

def analyze_disclosures(disc_list):
    pos_keywords = ['공급계약', '단일판매', '특허', '수익', '흑자', '취득', '합병', '양수', '무상증자']
    neg_keywords = ['소송', '피소', '재해', '파산', '영업정지', '배임', '횡령', '부적정', '의견거절', '범위제한', '벌금', '제재', '유상증자']
    
    impact = 0.0
    enriched_disc = []
    
    for d in disc_list:
        name = d.get('report_nm', '')
        sentiment = 'neutral'
        reason = '일반 규정 준수 또는 정기 공시입니다.'
        
        found_pos = [w for w in pos_keywords if w in name]
        found_neg = [w for w in neg_keywords if w in name]
        
        # 기재정정, 단순 발행결과 등은 노이즈로 보고 영향도를 최소화
        is_minor = any(w in name for w in ['기재정정', '발행결과', '결과보고서', '소유상황'])
        
        if found_pos and not found_neg:
            val = 0.5 if is_minor else 1.5
            impact += val
            sentiment = 'positive'
            reason = f"호재성 공시({', '.join(found_pos)})가 확인되었습니다."
        elif found_neg and not found_pos:
            val = -0.5 if is_minor else -1.5
            impact += val
            sentiment = 'negative'
            reason = f"악재성 공시({', '.join(found_neg)})가 확인되었습니다."
            
        enriched_disc.append({
            'report_nm': name,
            'rcept_dt': d.get('rcept_dt', ''),
            'rcept_no': d.get('rcept_no', ''),
            'flr_nm': d.get('flr_nm', ''),
            'corp_cls': d.get('corp_cls', ''),
            'rm': d.get('rm', ''),
            'sentiment': sentiment,
            'reason': reason
        })
        
    impact = max(-1.5, min(1.5, impact))
    return enriched_disc, impact

# 수급 점수: 5일 순매수 금액을 20일 평균 거래대금으로 나눈 '수급 강도'로 평가한다.
# (11/27 후보 60종목 실측: |강도| 중앙값 약 0.25, 상위 10% 약 0.8~0.9 → 0.8에서 만점)
FLOW_FULL_RATIO = 0.8
FLOW_MAX_PER_INVESTOR = 1.0   # 외국인 ±1.0, 기관 ±1.0 → 수급 합계 ±2.0

def calc_flow_adj(c):
    """수급 보정 점수와 강도(외국인, 기관)를 반환한다. 금액 데이터가 없으면 구 방식(순매수 방향)으로 폴백."""
    avg_tv = float(c.get('avg_trading_value_20d', 0) or 0)
    f_amt = c.get('foreign_5d_amount')
    i_amt = c.get('inst_5d_amount')
    if avg_tv > 0 and f_amt is not None and i_amt is not None:
        f_ratio = float(f_amt) / avg_tv
        i_ratio = float(i_amt) / avg_tv
        def part(r):
            return max(-1.0, min(1.0, r / FLOW_FULL_RATIO)) * FLOW_MAX_PER_INVESTOR
        return round(part(f_ratio) + part(i_ratio), 3), round(f_ratio, 4), round(i_ratio, 4)

    # 폴백: 구형 컨텍스트 파일(금액 미수집) — 순매수 방향만 반영
    foreign_5d = float(c.get('foreign_5d_net', 0) or 0)
    inst_5d = float(c.get('inst_5d_net', 0) or 0)
    if foreign_5d > 0 and inst_5d > 0:
        adj = 2.0
    elif foreign_5d > 0 or inst_5d > 0:
        adj = 0.6
    elif foreign_5d < 0 and inst_5d < 0:
        adj = -1.5
    else:
        adj = 0.0
    return adj, None, None

HISTORY_COLUMNS = [
    ('run_date', 'TEXT', 'VARCHAR(10)'), ('run_at', 'TEXT', 'VARCHAR(20)'), ('data_date', 'TEXT', 'VARCHAR(50)'),
    ('rec_type', 'TEXT', 'VARCHAR(20)'), ('code', 'TEXT', 'VARCHAR(20)'), ('name', 'TEXT', 'VARCHAR(255)'),
    ('sector', 'TEXT', 'VARCHAR(255)'), ('base_rank', 'INTEGER', 'INT'), ('final_rank', 'INTEGER', 'INT'),
    ('selected', 'INTEGER', 'INT'), ('excluded_reason', 'TEXT', 'VARCHAR(255)'),
    ('price_at_pick', 'REAL', 'DOUBLE'), ('base_score', 'REAL', 'DOUBLE'), ('news_adj', 'REAL', 'DOUBLE'),
    ('disc_adj', 'REAL', 'DOUBLE'), ('trend_adj', 'REAL', 'DOUBLE'), ('flow_adj', 'REAL', 'DOUBLE'),
    ('final_score', 'REAL', 'DOUBLE'), ('foreign_flow_ratio', 'REAL', 'DOUBLE'), ('inst_flow_ratio', 'REAL', 'DOUBLE'),
    ('ma5_diff', 'REAL', 'DOUBLE'), ('ma20_diff', 'REAL', 'DOUBLE'),
    ('score_source', 'TEXT', 'VARCHAR(10)'),   # 뉴스·공시 점수 출처: keyword(자동 집계) / ai(대화 선정) / ai-kw(대화 선정 중 AI 점수 누락→키워드 대체)
]

def build_history_rows(candidates, scored, excluded, run_date, run_at, run_source='keyword'):
    """후보 전체(시장별 50종목, 선정·탈락·제외)를 기록용 행으로 만든다. 이후 실제 수익률과 대조해 가중치를 검증하기 위함."""
    rows = []
    for mkt in ('kospi', 'kosdaq'):
        pool = sorted([c for c in candidates if c['rec_type'] == mkt], key=lambda x: -float(x.get('score', 0) or 0))
        base_rank = {c['code']: i + 1 for i, c in enumerate(pool)}
        ranked = sorted([s for s in scored if s['rec_type'] == mkt], key=lambda x: -x['final_score'])
        final_rank = {s['code']: i + 1 for i, s in enumerate(ranked)}
        for c in pool:
            s = next((x for x in ranked if x['code'] == c['code']), None)
            fr = final_rank.get(c['code'])
            rows.append({
                'run_date': run_date, 'run_at': run_at, 'data_date': c.get('data_date'),
                'rec_type': mkt, 'code': c['code'], 'name': c['name'], 'sector': c.get('sector'),
                'base_rank': base_rank[c['code']], 'final_rank': fr,
                'selected': 1 if (fr is not None and fr <= 10) else 0,
                'excluded_reason': excluded.get(c['code']),
                'price_at_pick': c.get('current_price'),
                'base_score': round(float(c.get('score', 0) or 0), 3),
                'news_adj': s['news_adj'] if s else None, 'disc_adj': s['disc_adj'] if s else None,
                'trend_adj': s['trend_adj'] if s else None, 'flow_adj': s['flow_adj'] if s else None,
                'final_score': round(s['final_score'], 3) if s else None,
                'foreign_flow_ratio': s['foreign_flow_ratio'] if s else None,
                'inst_flow_ratio': s['inst_flow_ratio'] if s else None,
                'ma5_diff': c.get('ma5_diff'), 'ma20_diff': c.get('ma20_diff'),
                'score_source': s['score_source'] if s else run_source,
            })
    return rows

def save_history(cursor, rows, run_date, mysql=False, run_source='keyword'):
    """tr_audit_recommendation_history에 저장. 같은 날 같은 방식(keyword/ai)으로 재실행 시 그 기록만 교체한다.
    자동 집계(keyword)와 대화 선정(ai) 기록은 같은 날에도 따로 남아 서로 비교할 수 있다."""
    ph = '%s' if mysql else '?'
    col_defs = ', '.join(f"{n} {(my if mysql else lite)}" for n, lite, my in HISTORY_COLUMNS)
    pk = 'id INT AUTO_INCREMENT PRIMARY KEY' if mysql else 'id INTEGER PRIMARY KEY AUTOINCREMENT'
    cursor.execute(f"CREATE TABLE IF NOT EXISTS tr_audit_recommendation_history ({pk}, {col_defs})")
    try:
        cursor.execute(f"ALTER TABLE tr_audit_recommendation_history ADD COLUMN score_source {'VARCHAR(10)' if mysql else 'TEXT'}")
    except Exception:
        pass  # 이미 존재
    cursor.execute(f"DELETE FROM tr_audit_recommendation_history WHERE run_date = {ph} AND (score_source = {ph} OR score_source = {ph} OR score_source IS NULL)",
                   (run_date, run_source, f"{run_source}-kw"))
    names = [n for n, _, _ in HISTORY_COLUMNS]
    sql = f"INSERT INTO tr_audit_recommendation_history ({', '.join(names)}) VALUES ({', '.join([ph] * len(names))})"
    for r in rows:
        cursor.execute(sql, tuple(r[n] for n in names))

def load_ai_scores(path):
    """대화 선정 시 AI가 작성한 뉴스·공시 정성 점수 파일을 읽는다.
    형식: {"analyzed_at": "...", "scores": {"종목코드": {"news_adj": -1.5~1.5, "disc_adj": -1.5~1.5,
           "one_liner": "선택", "reason": "선택"}}}"""
    with open(path, 'r', encoding='utf-8') as f:
        data = json.load(f)
    scores = data.get('scores', data)
    print(f"[*] AI 정성 점수 파일 로드: {path} ({len(scores)}종목)")
    return scores

def main():
    import argparse
    parser = argparse.ArgumentParser(description='공략주 3·4단계 점수화 및 적재')
    parser.add_argument('--ai_scores', type=str, default=None,
                        help='대화 선정 시 AI가 작성한 뉴스·공시 정성 점수 JSON. 없으면 키워드 점수(자동 집계)')
    parser.add_argument('--history_only', action='store_true',
                        help='화면용 결과(JSON·추천 테이블)는 건드리지 않고 선정 이력만 기록 (그날 대화 선정 결과 보호용)')
    args, _ = parser.parse_known_args()
    ai_scores = load_ai_scores(args.ai_scores) if args.ai_scores else {}
    run_source = 'ai' if args.ai_scores else 'keyword'
    print(f"[*] Starting Step 3 & 4 Qualitative Re-ranking... (뉴스·공시 점수: {'AI 대화 분석' if ai_scores else '키워드'})")
    results_dir = TRADE_DIR / 'results'
    context_file = results_dir / 'pool_context_top20.json'
    
    if not context_file.exists():
        print(f"[오류] 컨텍스트 파일({context_file})이 존재하지 않습니다.")
        sys.exit(1)
        
    with open(context_file, 'r', encoding='utf-8') as f:
        candidates = json.load(f)
        
    kospi_list = []
    kosdaq_list = []
    scored = []      # 이력 기록용: 점수 산정된 후보의 보정 항목별 점수
    excluded = {}    # 이력 기록용: 하드 필터로 제외된 후보 {code: 사유}

    for c in candidates:
        name = c['name']
        code = c['code']
        rec_type = c['rec_type']

        # Hard Filter 1: 매매거래정지 종목 즉시 제외
        if c.get('is_halted'):
            print(f"  [제외] {name}({code}): 매매거래정지 종목")
            excluded[code] = '매매거래정지'
            continue

        # Hard Filter 2: 중대 공시 리스크 (오탐 방지를 위해 감사의견 비적정·횡령·배임·거래정지 키워드 정밀 매칭)
        has_critical_risk = False
        for d in c.get('disclosures', []):
            rpt = d.get('report_nm', '')
            if any(t in rpt for t in ['의견거절', '부적정', '감사의견한정', '의견한정', '감사범위제한', '비적정', '배임', '횡령', '매매거래정지', '상장적격성실질심사', '상장폐지']):
                has_critical_risk = True
                break
        if has_critical_risk:
            print(f"  [제외] {name}({code}): 중대 공시 리스크 감지")
            excluded[code] = '중대 공시 리스크'
            continue

        # 뉴스 및 공시 감성 분석
        enriched_news, news_score = analyze_news_sentiment(c.get('news', []))
        enriched_disc, disc_impact = analyze_disclosures(c.get('disclosures', []))

        # 추세(5일선/20일선 이격도) 및 5일 외국인/기관 수급 보정 (최대 ±3.0점)
        ma5_diff = float(c.get('ma5_diff', 0.0) or 0.0)
        ma20_diff = float(c.get('ma20_diff', 0.0) or 0.0)

        trend_adj = 0.0
        if ma20_diff > 25.0:
            trend_adj = -1.0  # 단기 급등 과열 견제
        elif ma5_diff > 0 and ma20_diff > 0:
            trend_adj = 1.0   # 5일·20일선 상방 추세 양호
        elif ma5_diff < -3.0 and ma20_diff < -5.0:
            trend_adj = -1.0  # 단기·중기 역배열 하락 추세

        # 수급: 5일 순매수 금액 ÷ 20일 평균 거래대금 (외국인·기관 각 ±1.0, 강도 0.8에서 만점)
        flow_adj, f_ratio, i_ratio = calc_flow_adj(c)

        trend_flow_adj = max(-3.0, min(3.0, trend_adj + flow_adj))

        # 최종 점수 계산: 1단계 정량점수 + 뉴스(±1.5) + 공시(±1.5) + 추세·수급(±3.0)
        step1_score = c['score']
        news_adj = (news_score - 50.0) * 0.03
        score_source = run_source            # 'keyword' 또는 'ai'
        ai = ai_scores.get(code)
        if ai is not None:
            # 대화 선정: AI가 뉴스·공시를 읽고 매긴 점수로 대체 (각 ±1.5 한도)
            news_adj = max(-1.5, min(1.5, float(ai.get('news_adj', 0.0) or 0.0)))
            disc_impact = max(-1.5, min(1.5, float(ai.get('disc_adj', 0.0) or 0.0)))
            score_source = 'ai'
        elif ai_scores:
            print(f"  [!] {name}({code}): AI 점수 누락 → 키워드 점수 사용")
            score_source = 'ai-kw'           # 대화 선정 중 AI 점수가 없어 키워드로 대체된 종목
        final_score = step1_score + news_adj + disc_impact + trend_flow_adj
        scored.append({
            'code': code, 'rec_type': rec_type, 'final_score': round(final_score, 2),
            'news_adj': round(news_adj, 3), 'disc_adj': round(disc_impact, 3),
            'trend_adj': trend_adj, 'flow_adj': flow_adj,
            'foreign_flow_ratio': f_ratio, 'inst_flow_ratio': i_ratio,
            'score_source': score_source,
        })

        opinion = "적극매수" if final_score >= 80 else ("매수" if final_score >= 60 else "보유")
        kor_type = {'kospi': '코스피', 'kosdaq': '코스닥'}.get(rec_type, rec_type)
        
        # 최근 공시 및 뉴스 정보 추출 (중복 템플릿 제거)
        recent_discs = [d['report_nm'].strip() for d in c.get('disclosures', []) if d.get('report_nm')]
        recent_news = [n['title'].strip() for n in c.get('news', []) if n.get('title')]
        
        if recent_discs:
            one_liner = f"최근 공시: {recent_discs[0]}"
        elif recent_news:
            one_liner = f"최근 뉴스: {recent_news[0]}"
        else:
            one_liner = f"[{c['sector']}] 재무 밸런스가 돋보이는 {kor_type} 우량 추천주"
            
        desc_parts = []
        if recent_discs:
            desc_parts.append(f"최근 공시로 '{recent_discs[0]}'" + (f" 외 {len(recent_discs)-1}건" if len(recent_discs) > 1 else "") + "이 발표되었습니다.")
        if recent_news:
            desc_parts.append(f"최근 관련 보도로 '{recent_news[0]}'" + (f" 외 {len(recent_news)-1}건" if len(recent_news) > 1 else "") + " 뉴스 등이 확인됩니다.")
            
        prep_val = float(c.get('prepayments', 0.0) or 0.0)
        prep_g = float(c.get('prep_growth', 0.0) or 0.0)
        adj_debt = float(c.get('adjusted_debt', c['debt']) if c.get('adjusted_debt') is not None else c['debt'])
        if prep_val >= 1e10 and abs(c['debt'] - adj_debt) >= 1.0:
            prep_str = f"{prep_val/1e12:.1f}조" if prep_val >= 1e12 else f"{prep_val/1e8:,.0f}억"
            desc_parts.append(f"선수금(계약부채) {prep_str}({prep_g:+.1f}%) 차감 시 실질부채비율 {adj_debt:.1f}%(명목 {c['debt']:.1f}%)로 재무건전성이 우수합니다.")

        if desc_parts:
            reason = f"[{c['sector']}] " + " ".join(desc_parts)
        else:
            reason = f"[{c['sector']}] 특이 공시 및 시장 노이즈가 최소화된 안정적인 펀더멘털 집중 구간입니다."
        
        # 대화 선정: AI가 작성한 한 줄 요약·분석 사유가 있으면 우선 사용
        if ai is not None:
            if ai.get('one_liner'):
                one_liner = str(ai['one_liner']).strip()
            if ai.get('reason'):
                reason = f"[{c['sector']}] " + str(ai['reason']).strip()

        result_item = {
            'code': code,
            'name': name,
            'sector': c['sector'],
            'current_price': c['current_price'],
            'target_price': c['target_price'],
            'upside': c['upside'],
            'roe': c['roe'],
            'debt': c['debt'],
            'adjusted_debt': adj_debt,
            'prepayments': prep_val,
            'prep_growth': prep_g,
            'operating_margin': round(float(c.get('operating_margin', 0.0) or 0.0), 2),
            'base_score': round(float(c.get('score', 0.0) or 0.0), 2),
            'pbr': c.get('pbr', 0.0),
            'op_profit': c.get('op_profit', 0.0),
            'operating_growth': c.get('op_growth', 0.0),
            'revenue_growth': c.get('rev_growth', 0.0),
            'score': round(final_score, 2),
            'reason': reason,
            'news_summary': json.dumps(enriched_news, ensure_ascii=False),
            'disc_json': json.dumps(enriched_disc, ensure_ascii=False),
            'rec_type': rec_type,
            'one_liner': one_liner,
            'opinion': opinion,
            'data_date': c['data_date'],
            'score_source': score_source
        }
        
        if rec_type == 'kospi':
            kospi_list.append(result_item)
        elif rec_type == 'kosdaq':
            kosdaq_list.append(result_item)

    # 정렬 및 시장별 Top 10 선정 (총 20선)
    kospi_list.sort(key=lambda x: x['score'], reverse=True)
    kosdaq_list.sort(key=lambda x: x['score'], reverse=True)

    top10_kospi = kospi_list[:10]
    top10_kosdaq = kosdaq_list[:10]

    print(f"[+] Selected KOSPI Top 10: {[s['name'] for s in top10_kospi]}")
    print(f"[+] Selected KOSDAQ Top 10: {[s['name'] for s in top10_kosdaq]}")

    combined = top10_kospi + top10_kosdaq
    
    # 1. 파일 저장
    rec_json_file = results_dir / 'sector_recommendations.json'
    if args.history_only:
        print("[*] --history_only: 화면용 결과는 유지하고 선정 이력만 기록합니다.")
    else:
        with open(rec_json_file, 'w', encoding='utf-8') as f:
            json.dump(combined, f, ensure_ascii=False, indent=2)
        print(f"[+] Saved sector_recommendations.json")
    
    # 2. SQLite DB 적재
    print(f"[*] Writing to local SQLite DB: {SQLITE_PATH}")
    conn = sqlite3.connect(SQLITE_PATH)
    cursor = conn.cursor()
    
    # tr_audit_recommendations 테이블에 컬럼이 없을 경우를 대비해 ALTER TABLE 자동 실행
    extra_cols = ['operating_growth', 'revenue_growth', 'pbr', 'op_profit', 'adjusted_debt', 'prepayments', 'prep_growth', 'operating_margin', 'base_score']
    for col in extra_cols:
        try:
            cursor.execute(f"ALTER TABLE tr_audit_recommendations ADD COLUMN {col} REAL")
        except sqlite3.OperationalError:
            pass
    try:
        cursor.execute("ALTER TABLE tr_audit_recommendations ADD COLUMN score_source TEXT")
    except sqlite3.OperationalError:
        pass
    
    # 기존 시장별/구 트랙 데이터 일괄 삭제 후 재적재
    now_str = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
    if not args.history_only:
        cursor.execute("DELETE FROM tr_audit_recommendations WHERE rec_type IN ('kospi', 'kosdaq', 'large_cap', 'mid_cap', 'small_cap', 'value', 'momentum')")
    for r in ([] if args.history_only else combined):
        cursor.execute("""
            INSERT INTO tr_audit_recommendations
            (code, name, sector, current_price, target_price, upside, opinion, data_date, created_at,
             score, roe, debt, reason, news_summary, rec_type, one_liner, disc_json,
             operating_growth, revenue_growth, pbr, op_profit,
             adjusted_debt, prepayments, prep_growth, operating_margin, base_score, score_source)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """, (
            r['code'], r['name'], r['sector'], r['current_price'], r['target_price'], r['upside'],
            r['opinion'], r['data_date'], now_str, r['score'], r['roe'], r['debt'], r['reason'],
            r['news_summary'], r['rec_type'], r['one_liner'], r['disc_json'],
            r['operating_growth'], r['revenue_growth'], r['pbr'], r['op_profit'],
            r['adjusted_debt'], r['prepayments'], r['prep_growth'], r['operating_margin'], r['base_score'], r['score_source']
        ))
    run_dt = datetime.now()
    run_date = run_dt.strftime('%Y-%m-%d')
    history_rows = build_history_rows(candidates, scored, excluded, run_date, now_str, run_source)
    save_history(cursor, history_rows, run_date, run_source=run_source)
    conn.commit()
    conn.close()
    print(f"[+] DB Load Successful! (선정 이력 {len(history_rows)}건 → tr_audit_recommendation_history, {run_date})")

    # 3. MySQL DB 적재 (설정되어 있을 경우)
    from dotenv import load_dotenv
    load_dotenv(TRADE_DIR / '.env')
    db_url = os.getenv('DATABASE_URL', '')
    if db_url and db_url.startswith('mysql'):
        try:
            import pymysql
            from urllib.parse import urlparse
            u = urlparse(db_url)
            m_conn = pymysql.connect(
                host=u.hostname or '127.0.0.1',
                port=u.port or 3306,
                user=u.username or 'root',
                password=u.password or '',
                database=u.path.lstrip('/') or 'trade',
                charset='utf8mb4'
            )
            m_cursor = m_conn.cursor()
            for col in extra_cols:
                try:
                    m_cursor.execute(f"ALTER TABLE tr_audit_recommendations ADD COLUMN {col} DOUBLE")
                except Exception:
                    pass
            try:
                m_cursor.execute("ALTER TABLE tr_audit_recommendations ADD COLUMN score_source VARCHAR(10)")
            except Exception:
                pass
            if not args.history_only:
                m_cursor.execute("DELETE FROM tr_audit_recommendations WHERE rec_type IN ('kospi', 'kosdaq', 'large_cap', 'mid_cap', 'small_cap', 'value', 'momentum')")
            for r in ([] if args.history_only else combined):
                m_cursor.execute("""
                    INSERT INTO tr_audit_recommendations
                    (code, name, sector, current_price, target_price, upside, opinion, data_date, created_at,
                     score, roe, debt, reason, news_summary, rec_type, one_liner, disc_json,
                     operating_growth, revenue_growth, pbr, op_profit,
                     adjusted_debt, prepayments, prep_growth, operating_margin, base_score, score_source)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                """, (
                    r['code'], r['name'], r['sector'], r['current_price'], r['target_price'], r['upside'],
                    r['opinion'], r['data_date'], now_str, r['score'], r['roe'], r['debt'], r['reason'],
                    r['news_summary'], r['rec_type'], r['one_liner'], r['disc_json'],
                    r['operating_growth'], r['revenue_growth'], r['pbr'], r['op_profit'],
                    r['adjusted_debt'], r['prepayments'], r['prep_growth'], r['operating_margin'], r['base_score'], r['score_source']
                ))
            save_history(m_cursor, history_rows, run_date, mysql=True, run_source=run_source)
            m_conn.commit()
            m_conn.close()
            print("[+] MySQL DB Load Successful!")
        except Exception as me:
            print(f"[!] MySQL DB Load Failed: {me}")

if __name__ == '__main__':
    main()
