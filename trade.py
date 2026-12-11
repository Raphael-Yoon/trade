# -*- coding: utf-8 -*-
import sys
import os

# Windows 콘솔 UTF-8 설정
if os.name == 'nt':
    os.system('chcp 65001 > nul')
    sys.stdout.reconfigure(encoding='utf-8')
    sys.stderr.reconfigure(encoding='utf-8')

from flask import Flask, render_template, jsonify, send_file, request, g, session, redirect, url_for
from pathlib import Path
import threading
import tempfile
import uuid
from datetime import datetime, timedelta
import subprocess
import json
import psutil

import sqlite3
import pymysql
import pymysql.cursors
import requests
from bs4 import BeautifulSoup
import re
from concurrent.futures import ThreadPoolExecutor, as_completed
from get_all_naver_data import get_all_naver_data

from db_init import init_db
import overseas_service

import time
from datetime import date as _date

app = Flask(__name__)
init_db()  # [김선화] uwsgi/gunicorn 기동 환경에서도 DB 초기화 및 컬럼 마이그레이션 자동 실행 보장

# [김정음] 리포트 API 인메모리 캐시 (period → (timestamp, response_dict))
_report_cache: dict = {}
_REPORT_CACHE_TTL = 300  # 5분

def _week_key_to_range(week_key: str):
    """'YYYY-WXX' → (start_date, end_date) 문자열 — ISO-8601 주차 기준 (월요일 시작).
    MySQL DATE_FORMAT(..., '%x-W%v')와 동일한 ISO 주차 체계를 따라야 한다."""
    year_str, w_str = week_key.split('-W')
    iso_year, week_num = int(year_str), int(w_str)
    start = _date.fromisocalendar(iso_year, week_num, 1)
    end = _date.fromisocalendar(iso_year, week_num, 7)
    return str(start), str(end)

# Flask 앱의 모든 응답에 ngrok 경고창 패스 헤더를 강제로 심어주는 코드
@app.after_request
def bypass_ngrok_warning(response):
    response.headers['ngrok-skip-browser-warning'] = 'true'
    return response

@app.before_request
def check_auth():
    if request.endpoint in ('login', 'logout', 'static'):
        return
    if not session.get('authenticated'):
        if request.path.startswith('/api/'):
            return jsonify({'success': False, 'error': 'Unauthorized', 'message': '로그인 세션이 만료되었습니다. 페이지를 새로고침하여 다시 로그인해 주세요.'}), 401
        return redirect(url_for('login'))
    login_time = session.get('login_time')
    if login_time and datetime.fromisoformat(login_time) + timedelta(days=1) < datetime.utcnow():
        session.clear()
        if request.path.startswith('/api/'):
            return jsonify({'success': False, 'error': 'Unauthorized', 'message': '로그인 세션이 만료되었습니다. 페이지를 새로고침하여 다시 로그인해 주세요.'}), 401
        return redirect(url_for('login'))

@app.route('/login', methods=['GET', 'POST'])
def login():
    error = None
    if request.method == 'POST':
        if request.form.get('password') == APP_PASSWORD:
            session.permanent = False
            session['authenticated'] = True
            session['login_time'] = datetime.utcnow().isoformat()
            return redirect(url_for('index'))
        error = '비밀번호가 올바르지 않습니다.'
    return render_template('login.html', error=error)

@app.route('/logout')
def logout():
    session.pop('authenticated', None)
    return redirect(url_for('login'))

# 작업 상태 저장
tasks = {}

# 결과 파일 저장 디렉토리
RESULTS_DIR = os.path.join(os.path.dirname(__file__), 'results')
if not os.path.exists(RESULTS_DIR):
    os.makedirs(RESULTS_DIR)

# MySQL(Local Docker) 연결 문자열
from dotenv import load_dotenv as _load_dotenv
from urllib.parse import urlparse
_load_dotenv(os.path.join(os.path.dirname(__file__), '.env'))
DATABASE_URL = os.getenv('DATABASE_URL')
SQLITE_PATH = os.path.join(os.path.dirname(__file__), 'trade.db')
app.secret_key = os.getenv('SECRET_KEY', 'fallback-secret-key')
app.permanent_session_lifetime = timedelta(hours=12)
APP_PASSWORD = os.getenv('APP_PASSWORD', '150606')

# [김선화] PostgreSQL 또는 SQLite일 경우 ON CONFLICT 구문을 사용하도록 처리
_IS_POSTGRES = not (DATABASE_URL and DATABASE_URL.startswith('mysql'))



class _DictRow(dict):
    """딕셔너리를 SQLite Row처럼 사용 가능하게 하는 래퍼"""
    def __getitem__(self, key):
        if isinstance(key, int):
            return list(self.values())[key]
        return super().__getitem__(key)


class _AdaptedCursor:
    """sqlite3 ? 플레이스홀더를 pymysql %s로 변환하는 커서 래퍼."""

    def __init__(self, cursor):
        self._cur = cursor

    @staticmethod
    def _adapt(query, has_params):
        if has_params:
            return query.replace('%', '%%').replace('?', '%s')
        return query

    def execute(self, query, params=None):
        if query.strip().upper().startswith('PRAGMA'):
            return self
        adapted = self._adapt(query, params is not None)
        if params is not None:
            if not isinstance(params, (tuple, list, dict)):
                params = (params,)
            self._cur.execute(adapted, params)
        else:
            self._cur.execute(adapted)
        return self

    def executemany(self, query, seq_of_params):
        adapted = self._adapt(query, True)
        self._cur.executemany(adapted, seq_of_params)
        return self

    @staticmethod
    def _conv_row(row):
        from decimal import Decimal
        return _DictRow({k: float(v) if isinstance(v, Decimal) else v for k, v in row.items()})

    def fetchone(self):
        row = self._cur.fetchone()
        return self._conv_row(row) if row else None

    def fetchall(self):
        rows = self._cur.fetchall()
        return [self._conv_row(r) for r in rows] if rows else []

    @property
    def rowcount(self):
        return self._cur.rowcount

    @property
    def description(self):
        return self._cur.description


class _PyMySQLAdapter:
    """sqlite3 Connection 인터페이스를 흉내내는 pymysql 연결 래퍼."""

    def __init__(self, dsn):
        self._dsn = dsn
        parsed = urlparse(dsn)
        db_opts = {
            'host': parsed.hostname or '127.0.0.1',
            'port': parsed.port or 3306,
            'user': parsed.username or 'root',
            'password': parsed.password or '150606',
            'database': parsed.path.lstrip('/') if parsed.path else 'trade',
            'charset': 'utf8mb4',
        }
        self._conn = pymysql.connect(**db_opts, cursorclass=pymysql.cursors.DictCursor, autocommit=True)

    @property
    def row_factory(self):
        return None

    @row_factory.setter
    def row_factory(self, value):
        pass

    def cursor(self):
        return _AdaptedCursor(self._conn.cursor())

    def execute(self, query, params=None):
        if query.strip().upper().startswith('PRAGMA'):
            return _AdaptedCursor(self._conn.cursor())
        cur = self.cursor()
        cur.execute(query, params)
        return cur

    def executemany(self, query, seq_of_params):
        cur = self.cursor()
        cur.executemany(query, seq_of_params)
        return cur

    def commit(self):
        self._conn.commit()

    def ping(self):
        try:
            self._conn.ping(reconnect=True)
            return True
        except Exception as e:
            print(f"[DB Pool] MySQL ping failed: {e}")
            return False

    def close(self):
        if hasattr(self, '_pool') and self._pool is not None:
            self._pool.release(self)
        else:
            self.real_close()

    def real_close(self):
        try:
            self._conn.close()
        except:
            pass


class _SQLiteCursor:
    def __init__(self, cursor):
        self._cur = cursor

    def execute(self, query, params=None):
        if params is not None:
            self._cur.execute(query, params)
        else:
            self._cur.execute(query)
        return self

    def executemany(self, query, seq_of_params):
        self._cur.executemany(query, seq_of_params)
        return self

    def fetchone(self):
        row = self._cur.fetchone()
        return dict(row) if row else None

    def fetchall(self):
        rows = self._cur.fetchall()
        return [dict(r) for r in rows] if rows else []

    @property
    def rowcount(self):
        return self._cur.rowcount

    @property
    def description(self):
        return self._cur.description


class _SQLiteAdapter:
    def __init__(self):
        self._conn = sqlite3.connect(SQLITE_PATH, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row

    @property
    def row_factory(self):
        return self._conn.row_factory

    @row_factory.setter
    def row_factory(self, value):
        self._conn.row_factory = value

    def cursor(self):
        return _SQLiteCursor(self._conn.cursor())

    def execute(self, query, params=None):
        cur = self.cursor()
        cur.execute(query, params)
        return cur

    def executemany(self, query, seq_of_params):
        cur = self.cursor()
        cur.executemany(query, seq_of_params)
        return cur

    def commit(self):
        self._conn.commit()

    def ping(self):
        return True

    def close(self):
        if hasattr(self, '_pool') and self._pool is not None:
            self._pool.release(self)
        else:
            self.real_close()

    def real_close(self):
        try:
            self._conn.close()
        except:
            pass


from queue import Queue, Empty

class _DbConnectionPool:
    """스레드 안전한 데이터베이스 커넥션 풀 (MySQL / PostgreSQL 겸용)"""
    def __init__(self, creator_fn, minconn=3, maxconn=15):
        self._creator = creator_fn
        self._pool = Queue(maxsize=maxconn)
        self._lock = threading.Lock()
        self._active_connections = 0
        
        # 최소 커넥션 수만큼 미리 생성하여 적재
        for _ in range(minconn):
            try:
                conn = self._create_connection()
                self._pool.put(conn)
            except Exception as e:
                print(f"[DB Pool] 초기 커넥션 생성 실패: {e}")

    def _create_connection(self):
        conn = self._creator()
        conn._pool = self  # 커넥션 객체에 풀 참조 주입
        with self._lock:
            self._active_connections += 1
        return conn

    def acquire(self):
        """커넥션 대여 및 헬스 체크"""
        conn = None
        # 1. 풀에서 우선 획득 시도
        try:
            conn = self._pool.get_nowait()
        except Empty:
            # 2. 풀이 비어있고 최대 커넥션에 도달하지 않은 경우 새로 생성
            with self._lock:
                can_create = self._active_connections < self._pool.maxsize
            if can_create:
                try:
                    conn = self._create_connection()
                except Exception as e:
                    print(f"[DB Pool] 신규 커넥션 생성 실패: {e}")
            # 3. 새로 생성하지 못했다면 대기 (최대 5초)
            if conn is None:
                try:
                    conn = self._pool.get(timeout=5)
                except Empty:
                    raise Exception("[DB Pool] 커넥션 풀 대여 시간 초과 (Timeout)")

        # 헬스 체크: 실패 시 풀 카운트 차감 후 신규 커넥션으로 교체
        if conn and not conn.ping():
            with self._lock:
                self._active_connections -= 1
            try:
                conn = self._create_connection()
            except Exception as e:
                print(f"[DB Pool] 커넥션 교체 실패: {e}")
                raise

        return conn

    def release(self, conn):
        """커넥션을 풀로 반환"""
        if conn is None:
            return
        try:
            self._pool.put_nowait(conn)
        except Exception:
            # 풀이 가득 차 반환 불가능한 경우 소켓을 완전히 닫음
            try:
                conn.real_close()
            except:
                pass
            with self._lock:
                self._active_connections -= 1


_DB_POOL = None

def _make_db_conn():
    """DATABASE_URL 스킴에 따라 적절한 DB 어댑터 반환."""
    if DATABASE_URL and DATABASE_URL.startswith('mysql'):
        return _PyMySQLAdapter(DATABASE_URL)
    return _SQLiteAdapter()


def init_db_pool():
    global _DB_POOL
    if _DB_POOL is None:
        _DB_POOL = _DbConnectionPool(_make_db_conn, minconn=3, maxconn=15)


def _new_db_conn():
    """백그라운드 스레드용 DB 연결 (커넥션 풀에서 대여)"""
    return _DB_POOL.acquire()


def get_db():
    """Flask 요청별 DB 연결 관리 (커넥션 풀 적용)"""
    if 'db' not in g:
        g.db = _DB_POOL.acquire()
    return g.db

@app.teardown_appcontext
def close_db(e=None):
    """요청 종료 시 DB 연결을 풀로 반환"""
    db = g.pop('db', None)
    if db is not None:
        db.close()  # 커넥션 객체의 close()는 자동으로 풀에 반환합니다.

# DB 초기화 실행
init_db()

# 커넥션 풀 초기화
init_db_pool()

# 실시간 모니터링 관리 (정규장/시간외 분리)
monitor_active_market = False
monitor_active_ah = False
monitor_thread_market = None
monitor_thread_ah = None
# [김선화] 정규장 및 시간외 설정 분리
monitor_threshold = 7.0 # 정규장 임계치
monitor_min_volume = 50000 # 정규장 최소 거래량
monitor_threshold_ah = 2.0 # 시간외 임계치 (낮게 설정)
monitor_min_volume_ah = 1000 # 시간외 최소 거래량 (낮게 설정)

# [김선화] ETF 필터링용 캐시
etf_cache = {'codes': [], 'last_updated': 0}

# [김정음] 급등주 알림 메모리 저장소 (DB 미사용 — 세션 내 실시간 데이터만 유지)
# 구조: {code: {code, name, type, change_rate, price, volume, industry, ...}}
price_alerts_store = {}

# [김선화] 감사팀 재무 데이터 캐시
financial_cache = {}
industry_cache = {}

# [김선화] 보유 기간 중 최고가(Trailing Stop 기준) 캐시
# 형식: {code: {'high': 0, 'high_date': '', 'high_kospi': 0, 'date': '', 'weighted': False}}
holding_high_cache_file = os.path.join(RESULTS_DIR, 'holding_high_cache.json')
_holding_high_cache_mtime = 0.0
try:
    if os.path.exists(holding_high_cache_file):
        with open(holding_high_cache_file, 'r', encoding='utf-8') as f:
            holding_high_cache = json.load(f)
        _holding_high_cache_mtime = os.path.getmtime(holding_high_cache_file)
    else:
        holding_high_cache = {}
except Exception as e:
    print(f"Error loading holding_high_cache: {e}")
    holding_high_cache = {}

# [김정음] 종목 시가총액 및 코스피 전체 시총 캐시 (24h TTL)
market_cap_cache = {}           # {code: {'cap_억': float, 'ts': float}}
kospi_total_cap_cache = {'cap_억': 0, 'ts': 0}
market_total_cap_cache = {}     # {'KOSPI'|'KOSDAQ': {'cap_억': int, 'ts': float}}
stock_market_cache = {}         # {code: 'KOSPI'|'KOSDAQ'} (상장 시장은 변하지 않으므로 영구 캐시)

# [김정음] 일별 시세 캐시 — 1시간 TTL, 과거 데이터라 빈번한 갱신 불필요
# 형식: {code: {'data': [...], 'ts': float}}
daily_prices_cache = {}

# [김정음] KOSPI 일별 시세 캐시 — 30분 TTL
kospi_daily_cache = {'data': [], 'ts': 0.0}
market_daily_cache = {}         # {'KOSPI'|'KOSDAQ': {'data': [...], 'ts': float}}

# [김정음] 투자자별 순매수 캐시 및 히스토리 관리
investor_trend_cache = {}
market_investor_history = {}
market_investor_prev = {}
market_investor_date = {}

def load_financial_health(force=False):
    """[김선화] 감사팀의 재무 보고서(Excel)를 구글 드라이브 또는 로컬에서 로드하여 주요 지표를 캐싱합니다."""
    global financial_cache
    if not force and financial_cache: return financial_cache
    
    # [김선화] 강제 로드 시 기존 캐시 초기화
    if force: financial_cache = {}
    
    # 1. 로컬 데이터 우선 로드 (results 및 Report 폴더의 최신 엑셀 탐색)
    try:
        import pandas as pd
        candidate_files = []
        base_dir = os.path.dirname(__file__)
        search_dirs = [RESULTS_DIR, os.path.join(base_dir, 'Report')]
        
        for s_dir in search_dirs:
            if os.path.exists(s_dir):
                for f in os.listdir(s_dir):
                    if f.endswith('.xlsx') and not f.startswith('~$'):
                        f_path = os.path.join(s_dir, f)
                        candidate_files.append((os.path.getmtime(f_path), f_path))
                        
        if candidate_files:
            candidate_files.sort(key=lambda x: x[0], reverse=True)
            latest_file = candidate_files[0][1]
            print(f"📂 로컬 최신 재무 데이터 로드: {latest_file}")
            
            df = pd.read_excel(latest_file)
            if '종목코드' in df.columns:
                df['종목코드'] = df['종목코드'].astype(str).str.zfill(6)
                for _, row in df.iterrows():
                    code = row['종목코드']
                    financial_cache[code] = {
                        'audit': str(row.get('회계감사의견', 'N/A')),
                        'internal': str(row.get('내부통제의견', 'N/A')),
                        'roe': float(row.get('ROE', 0)),
                        'debt_ratio': float(row.get('부채비율', 0))
                    }
                print(f"✅ 로컬 재무 데이터 로드 완료 ({len(financial_cache)} 종목)")
                return financial_cache
    except Exception as e:
        print(f"⚠️ 로컬 재무 데이터 로드 중 오류: {e}")

    print("ℹ️ 로컬 재무 데이터 파일(results/ 또는 Report/ 내 .xlsx)이 없어 기본 캐시를 반환합니다.")
    return financial_cache

def get_etf_codes():
    """네이버 API에서 전체 ETF 리스트 가져오기 (1시간 캐싱)"""
    global etf_cache
    import time
    if time.time() - etf_cache['last_updated'] > 3600:
        try:
            url = "https://finance.naver.com/api/sise/etfItemList.nhn"
            res = requests.get(url, headers={'User-Agent': 'Mozilla/5.0'}, timeout=5)
            data = res.json()
            etf_cache['codes'] = [item['itemcode'] for item in data['result']['etfItemList']]
            etf_cache['last_updated'] = time.time()
        except: pass
    return etf_cache['codes']

def get_current_price_naver(code):
    """[김정음] 네이버 금융에서 현재가 가져오기 (실시간 Polling API 연동)"""
    try:
        d = get_detailed_price(code)
        if d.get('current_price', 0) > 0:
            return d['current_price']
    except Exception as e:
        print(f"가격 수집 오류 ({code}): {e}")
    return None

def get_industry_naver(code):
    """[김선화] WiseReport WICS 연동으로 해당 종목의 업종(Sector) 정보를 가져옵니다."""
    try:
        url = f"https://navercomp.wisereport.co.kr/v2/company/c1010001.aspx?cmp_cd={code}"
        res = requests.get(url, headers={'User-Agent': 'Mozilla/5.0'}, timeout=5)
        soup = BeautifulSoup(res.text, 'html.parser')
        for dt in soup.find_all('dt'):
            text = dt.get_text(strip=True)
            if 'WICS' in text and ':' in text:
                industry = text.split(':', 1)[1].strip()
                if industry:
                    return industry
        for td in soup.find_all('td'):
            text = td.get_text(strip=True)
            if 'WICS :' in text:
                m = re.search(r'WICS\s*:\s*([가-힣A-Za-z0-9\s]+)', text)
                if m:
                    return m.group(1).strip()
    except Exception as e:
        print(f"업종 수집 오류 ({code}): {e}")
    return "기타"

def get_industry_leaders(industry_id):
    """[김선화] 해당 업종의 상위 등락률 종목 3개를 가져옵니다."""
    if not industry_id: return "[]"
    try:
        url = f"https://finance.naver.com/sise/sise_group_detail.naver?type=upjong&no={industry_id}"
        res = requests.get(url, headers={'User-Agent': 'Mozilla/5.0'}, timeout=5)
        soup = BeautifulSoup(res.text, 'html.parser')
        
        leaders = []
        table = soup.select_one("table.type_5")
        if table:
            rows = table.select("tbody tr")
            for row in rows:
                name_tag = row.select_one("td a")
                if not name_tag: continue
                
                name = name_tag.get_text(strip=True)
                code = name_tag['href'].split('=')[-1]
                
                # 등락률 추출
                rate_tag = row.select_one("td.number span")
                rate = rate_tag.get_text(strip=True).replace('%', '') if rate_tag else "0.0"
                
                leaders.append({'name': name, 'code': code, 'rate': rate})
                if len(leaders) >= 3: break
        
        return json.dumps(leaders, ensure_ascii=False)
    except Exception as e:
        print(f"업종 리더 수집 오류: {e}")
        return "[]"

def fetch_stock_market_movers_api(is_after_hours=False, threshold=None, min_volume=None):
    """[김선화] 네이버 신규 실시간 주식 API 기반 급등주/수급주 수집 (정규장 KRX 및 애프터마켓 NXT 지원)"""
    headers = {
        'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36',
        'Referer': 'https://stock.naver.com/'
    }
    trade_type = 'NXT' if is_after_hours else 'KRX'
    order_types = ['up', 'quantTop'] if is_after_hours else ['up', 'quantTop', 'marketSum']
    
    cur_threshold = monitor_threshold_ah if is_after_hours else monitor_threshold
    if threshold is not None:
        cur_threshold = threshold
    cur_min_vol = monitor_min_volume_ah if is_after_hours else monitor_min_volume
    if min_volume is not None:
        cur_min_vol = min_volume

    etf_codes = get_etf_codes()
    seen_codes = set()
    movers = []
    
    for ot in order_types:
        try:
            url = f'https://stock.naver.com/api/domestic/market/stock/default?tradeType={trade_type}&marketType=ALL&orderType={ot}&startIdx=0&pageSize=50'
            res = requests.get(url, headers=headers, timeout=5)
            if res.status_code == 200:
                items = res.json()
                for s in items:
                    code = str(s.get('itemcode', '')).zfill(6)
                    name = s.get('itemname', '')
                    if not code or code in seen_codes:
                        continue
                    if code in etf_codes or any(x in name.upper() for x in ['ETF', 'ETN', '스팩', 'SPAC']):
                        continue
                    try:
                        price = int(s.get('nowPrice') or 0)
                        change_rate = float(s.get('prevChangeRate') or 0.0)
                        volume = int(s.get('tradeVolume') or 0)
                        if change_rate >= cur_threshold and volume >= cur_min_vol:
                            seen_codes.add(code)
                            movers.append({
                                'code': code,
                                'name': name,
                                'price': price,
                                'change_rate': change_rate,
                                'volume': volume,
                                'type': 'after_hours' if is_after_hours else 'spike'
                            })
                    except (ValueError, TypeError):
                        continue
        except Exception as e:
            print(f"API 수집 오류 ({trade_type}/{ot}): {e}")
    return movers

def get_market_movers():
    """시장 전체에서 급등/급락 종목 가져오기 (정규장 KRX 및 16:00~20:00 애프터마켓 NXT 자동 대응)"""
    now = datetime.now()
    is_after_hours = now.hour >= 16 and now.hour < 20
    api_movers = fetch_stock_market_movers_api(is_after_hours=is_after_hours)
    if api_movers:
        return api_movers

    # Fallback to legacy scraping
    movers = []
    try:
        # [김선화] 시간대에 따라 스캔 대상 조정 (16:00~20:00 애프터마켓 스캔)
        if is_after_hours:
            targets = [f'sise_low_up.naver?menu=danjiga&sosok={sosok}' for sosok in [0, 1]]
        else:
            targets = [
                'sise_quant.naver?sosok=0', 'sise_quant.naver?sosok=1', # 거래량 상위
                'sise_rise.naver?sosok=0', 'sise_rise.naver?sosok=1',   # 상승 상위
                'sise_market_sum.naver?sosok=0', 'sise_market_sum.naver?sosok=1' # 시가총액 상위
            ]
        
        etf_codes = get_etf_codes()
        for t_url in targets:
            try:
                url = f"https://finance.naver.com/sise/{t_url}"
                res = requests.get(url, headers={'User-Agent': 'Mozilla/5.0'}, timeout=5)
                res.raise_for_status()
                soup = BeautifulSoup(res.text, 'html.parser')
                rows = soup.select("table.type_2 tr")

                for row in rows:
                    cols = row.select("td")
                    if len(cols) < 6: continue

                    # [김선화] 시간대별 컬럼 인덱스 대응
                    if is_after_hours:
                        name = cols[2].text.strip()
                        code_el = cols[2].find('a')
                        price_str = cols[3].text.strip().replace(",", "")
                        change_rate_str = cols[1].text.strip().replace("%", "").replace("+", "")
                        volume_str = cols[9].text.strip().replace(",", "") if len(cols) > 9 else "0"
                    else:
                        name = cols[1].text.strip()
                        code_el = cols[1].find('a')
                        price_str = cols[2].text.strip().replace(",", "")
                        change_rate_str = cols[4].text.strip().replace("%", "").replace("+", "")
                        volume_str = cols[5].text.strip().replace(",", "")

                    if not code_el: continue
                    code = code_el['href'].split('=')[-1]

                    # [김선화] ETF, ETN, 스팩 제외 로직 강화 (노이즈 제거)
                    if code in etf_codes or any(x in name.upper() for x in ['ETF', 'ETN', '스팩', 'SPAC']):
                        continue

                    try:
                        price = int(price_str)
                        change_rate = float(change_rate_str)
                        volume = int(volume_str)

                        # [김선화] 시간대에 맞는 설정값 적용
                        current_threshold = monitor_threshold_ah if is_after_hours else monitor_threshold
                        current_min_volume = monitor_min_volume_ah if is_after_hours else monitor_min_volume

                        # [김선화] 임계치 이상 && 최소 거래량 이상일 때만 포착
                        if change_rate >= current_threshold and volume >= current_min_volume:
                            movers.append({
                                'code': code,
                                'name': name,
                                'price': price,
                                'change_rate': change_rate,
                                'volume': volume,
                                'type': 'after_hours' if is_after_hours else 'spike'
                            })
                    except ValueError as e:
                        print(f"파싱 오류 ({t_url} / {name}): {e}")
                        continue
            except Exception as e:
                print(f"시장 모니터링 오류 ({t_url}): {e}")
                continue
    except Exception as e:
        print(f"시장 모니터링 오류: {e}")
    return movers

def is_market_open():
    """장 운영 시간 확인 (정규장 09:00~15:30 + 애프터마켓 16:00~20:00)"""
    now = datetime.now()
    if now.weekday() >= 5: # 토, 일
        return False
    start_time = now.replace(hour=9, minute=0, second=0, microsecond=0)
    end_time = now.replace(hour=20, minute=0, second=0, microsecond=0) # [김선화] 애프터마켓 종료(20:00)까지 연장
    return start_time <= now <= end_time

def run_market_monitor():
    """[김선화] 정규장 실시간 급등주 탐지 엔진 (09:00 - 15:30)"""
    global monitor_active_market, industry_cache
    print("🚀 정규장 모니터링 엔진 가동 시작...")
    
    while monitor_active_market:
        try:
            now = datetime.now()
            if now.hour < 9 or (now.hour >= 15 and now.minute > 30) or now.hour >= 16:
                if now.minute % 10 == 0 and now.second < 10:
                    print(f"💤 장 운영 시간이 아닙니다. (현재 {now.strftime('%H:%M')})")
                time.sleep(10)
                continue

            # 1. 시장 전체 급등주 스캔
            movers = get_market_movers()
            mover_codes = {m['code'] for m in movers}
            
            # 2. 오늘 이미 포착된 종목들 목록 가져오기
            today_str = now.strftime('%Y-%m-%d')
            today_alerts = [a for a in price_alerts_store.values() if a.get('created_at', '').startswith(today_str)]

            # 캐시 업데이트
            for alert in today_alerts:
                code, ind = alert['code'], alert.get('industry', '기타')
                if code not in industry_cache: industry_cache[code] = ind

            # 포착된 종목 중 Movers에 없는 종목 업데이트 대상 포함
            for alert in today_alerts:
                alert_code, alert_name = alert['code'], alert['name']
                if alert_code not in mover_codes:
                    det = get_detailed_price(alert_code)
                    if det['current_price'] > 0:
                        movers.append({
                            'code': alert_code, 'name': alert_name, 'price': det['current_price'],
                            'change_rate': det['change_rate'], 'volume': 0, 'is_update_only': True
                        })

            print(f"📊 [SCAN] 정규장 스캔 중... (대상: {len(movers)} 종목)")

            # 3. 상세 정보 수집 (병렬 처리)
            def fetch_market_detail(m):
                details = get_all_naver_data(m['code'])
                industry = details.get('industry_name', industry_cache.get(m['code'], '기타'))
                industry_cache[m['code']] = industry
                return {
                    'm': m, 'industry': industry,
                    'intensity': details.get('intensity', 0.0),
                    'prev_change_rate': details.get('prev_change_rate', 0.0),
                    'foreign_net_buy': details.get('foreign_net_buy_today', 0)
                }

            with ThreadPoolExecutor(max_workers=8) as executor:
                update_data = list(executor.map(fetch_market_detail, movers))

            # 4. 메모리 업데이트
            for item in update_data:
                m = item['m']
                fin = load_financial_health().get(m['code'], {'audit': 'N/A'})
                score = 10.0
                if item['prev_change_rate'] < 0: score += 5
                if item['intensity'] > 100: score += min((item['intensity'] - 100) / 5, 10)
                if fin['audit'] == '적정의견': score += 5
                f_buy = item.get('foreign_net_buy', 0)
                if f_buy > 0: score += 5
                if f_buy > 100000000: score += 5
                recommend_score = round(score, 2)

                if m['code'] in price_alerts_store:
                    a = price_alerts_store[m['code']]
                    a['change_rate'] = m['change_rate']
                    a['price'] = m['price']
                    if m['volume'] > 0: a['volume'] = m['volume']
                    a['intensity'] = item['intensity']
                    a['recommend_score'] = recommend_score
                    a['prev_change_rate'] = item['prev_change_rate']
                    a['foreign_net_buy'] = f_buy
                    a['created_at'] = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
                elif not m.get('is_update_only'):
                    print(f"📡 [SPIKE] {m['name']}({m['code']}) [{item['industry']}] {m['price']:,}원 {m['change_rate']}% (외인: {f_buy:,}원) 탐지!")
                    price_alerts_store[m['code']] = {
                        'code': m['code'], 'name': m['name'], 'type': 'spike',
                        'change_rate': m['change_rate'], 'price': m['price'], 'volume': m['volume'],
                        'industry': item['industry'], 'intensity': item['intensity'],
                        'recommend_score': recommend_score, 'prev_change_rate': item['prev_change_rate'],
                        'foreign_net_buy': f_buy, 'created_at': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
                    }
            time.sleep(180)
        except Exception as e:
            print(f"정규장 모니터링 오류: {e}")
            time.sleep(30)

def run_ah_monitor():
    """[김선화] 애프터마켓 급등주 탐지 엔진 (16:00 - 20:00)"""
    global monitor_active_ah, industry_cache
    print("🌙 애프터마켓 탐지 엔진 가동 시작...")
    
    while monitor_active_ah:
        try:
            now = datetime.now()
            if now.hour < 16 or now.hour >= 20:
                if now.minute % 10 == 0 and now.second < 10:
                    print(f"💤 애프터마켓 운영 시간이 아닙니다. (현재 {now.strftime('%H:%M')})")
                time.sleep(10)
                continue

            print(f"🔍 [SCAN] 애프터마켓 시장 스캔 시작... ({now.strftime('%H:%M:%S')})")

            # 1. 시간외/애프터마켓 급등주 스캔
            movers = get_market_movers_filtered(is_after_hours=True)
            mover_codes = {m['code'] for m in movers}

            # 2. 오늘 이미 포착된 종목들 목록 가져오기
            today_str = now.strftime('%Y-%m-%d')
            today_alerts = [a for a in price_alerts_store.values() if a.get('type') == 'after_hours' and a.get('created_at', '').startswith(today_str)]

            # 오늘 포착된 종목 중 Movers에 없는 종목 업데이트 대상 포함
            for alert in today_alerts:
                alert_code, alert_name = alert['code'], alert['name']
                ind = alert.get('industry', '기타')
                if alert_code not in industry_cache: industry_cache[alert_code] = ind
                if alert_code not in mover_codes:
                    det = get_detailed_price(alert_code)
                    if det['current_price'] > 0:
                        movers.append({
                            'code': alert_code, 'name': alert_name, 'price': det['current_price'],
                            'change_rate': det['change_rate'], 'volume': 0, 'is_update_only': True
                        })

            print(f"📊 [DATA] 상세 정보 수집 중... (대상: {len(movers)} 종목)")

            # 3. 상세 정보 수집 (병렬 처리)
            def fetch_ah_detail(m):
                details = get_all_naver_data(m['code'])
                industry = details.get('industry_name', industry_cache.get(m['code'], '기타'))
                industry_cache[m['code']] = industry
                return {
                    'm': m, 'industry': industry,
                    'intensity': details.get('intensity', 0.0),
                    'prev_change_rate': details.get('prev_change_rate', 0.0),
                    'foreign_net_buy': details.get('foreign_net_buy_today', 0)
                }

            with ThreadPoolExecutor(max_workers=8) as executor:
                update_data = list(executor.map(fetch_ah_detail, movers))

            # 4. 메모리 업데이트
            for item in update_data:
                m = item['m']
                fin = load_financial_health().get(m['code'], {'audit': 'N/A'})
                score = 10.0
                if item['prev_change_rate'] < 0: score += 3
                if fin['audit'] == '적정의견': score += 2
                f_buy = item.get('foreign_net_buy', 0)
                if f_buy > 0: score += 3
                recommend_score = round(score, 2)

                if m['code'] in price_alerts_store:
                    a = price_alerts_store[m['code']]
                    a['change_rate'] = m['change_rate']
                    a['price'] = m['price']
                    if m['volume'] > 0: a['volume'] = m['volume']
                    a['intensity'] = item['intensity']
                    a['recommend_score'] = recommend_score
                    a['prev_change_rate'] = item['prev_change_rate']
                    a['foreign_net_buy'] = f_buy
                    a['created_at'] = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
                elif not m.get('is_update_only'):
                    print(f"📡 [AFTER_HOURS] {m['name']}({m['code']}) [{item['industry']}] {m['price']:,}원 {m['change_rate']}% (외인: {f_buy:,}원) 탐지!")
                    price_alerts_store[m['code']] = {
                        'code': m['code'], 'name': m['name'], 'type': 'after_hours',
                        'change_rate': m['change_rate'], 'price': m['price'], 'volume': m['volume'],
                        'industry': item['industry'], 'intensity': item['intensity'],
                        'recommend_score': recommend_score, 'prev_change_rate': item['prev_change_rate'],
                        'foreign_net_buy': f_buy, 'created_at': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
                    }
            print(f"✅ [DONE] 애프터마켓 업데이트 완료. 3분 뒤 재스캔합니다.")
            time.sleep(180)
        except Exception as e:
            print(f"애프터마켓 모니터링 오류: {e}")
            time.sleep(30)

def get_market_movers_filtered(is_after_hours=False):
    """[김선화] 조건에 맞는 시장 급등주 목록 수집 (정규장 KRX 및 16:00~20:00 애프터마켓 NXT 자동 대응)"""
    api_movers = fetch_stock_market_movers_api(is_after_hours=is_after_hours)
    if api_movers:
        return api_movers

    # Fallback to legacy scraping
    movers = []
    try:
        if is_after_hours:
            targets = [f'sise_low_up.naver?menu=danjiga&sosok={sosok}' for sosok in [0, 1]]
        else:
            targets = ['sise_quant.naver?sosok=0', 'sise_quant.naver?sosok=1', 'sise_rise.naver?sosok=0', 'sise_rise.naver?sosok=1']

        etf_codes = get_etf_codes()
        for t_url in targets:
            try:
                url = f"https://finance.naver.com/sise/{t_url}"
                res = requests.get(url, headers={'User-Agent': 'Mozilla/5.0'}, timeout=5)
                res.raise_for_status()
                soup = BeautifulSoup(res.text, 'html.parser')
                rows = soup.select("table.type_2 tr")

                for row in rows:
                    cols = row.select("td")
                    if len(cols) < 6: continue

                    if is_after_hours:
                        name = cols[2].text.strip()
                        code_el = cols[2].find('a')
                        price_str = cols[3].text.strip().replace(",", "")
                        change_rate_str = cols[1].text.strip().replace("%", "").replace("+", "")
                        volume_str = cols[9].text.strip().replace(",", "") if len(cols) > 9 else "0"
                    else:
                        name = cols[1].text.strip()
                        code_el = cols[1].find('a')
                        price_str = cols[2].text.strip().replace(",", "")
                        change_rate_str = cols[4].text.strip().replace("%", "").replace("+", "")
                        volume_str = cols[5].text.strip().replace(",", "")

                    if not code_el: continue
                    code = code_el['href'].split('=')[-1]
                    if code in etf_codes or any(x in name.upper() for x in ['ETF', 'ETN', '스팩', 'SPAC']): continue

                    try:
                        price = int(price_str)
                        change_rate = float(change_rate_str)
                        volume = int(volume_str)

                        threshold = monitor_threshold_ah if is_after_hours else monitor_threshold
                        min_vol = monitor_min_volume_ah if is_after_hours else monitor_min_volume

                        if change_rate >= threshold and volume >= min_vol:
                            movers.append({'code': code, 'name': name, 'price': price, 'change_rate': change_rate, 'volume': volume, 'type': 'after_hours' if is_after_hours else 'spike'})
                    except ValueError as e:
                        print(f"파싱 오류 ({t_url} / {name}): {e}")
                        continue
            except Exception as e:
                print(f"시장 모니터링(filtered) 오류 ({t_url}): {e}")
                continue
    except Exception as e:
        print(f"시장 모니터링(filtered) 오류: {e}")
    return movers

@app.route('/api/monitor/toggle', methods=['POST'])
def api_toggle_monitor():
    """모니터링 토글 (target: market/ah)"""
    global monitor_active_market, monitor_active_ah, monitor_thread_market, monitor_thread_ah
    data = request.get_json() or {}
    target = data.get('target', 'market')
    
    if target == 'market':
        monitor_active_market = not monitor_active_market
        if monitor_active_market:
            # [김선화] 즉시 응답을 위해 DB 초기화 및 쓰레드 시작을 비동기화 고민했으나, 
            # 쓰레드 내부에서 초기화하도록 구조 변경하여 API 지연 해소
            monitor_thread_market = threading.Thread(target=run_market_monitor, daemon=True)
            monitor_thread_market.start()
        return jsonify({"active": monitor_active_market, "target": "market"})
    else:
        monitor_active_ah = not monitor_active_ah
        if monitor_active_ah:
            monitor_thread_ah = threading.Thread(target=run_ah_monitor, daemon=True)
            monitor_thread_ah.start()
        return jsonify({"active": monitor_active_ah, "target": "ah"})

@app.route('/api/monitor/status')
def api_monitor_status():
    now = datetime.now()
    is_weekday = now.weekday() < 5
    market_open = is_weekday and now.replace(hour=9, minute=0, second=0, microsecond=0) <= now <= now.replace(hour=15, minute=30, second=0, microsecond=0)
    ah_open = is_weekday and now.replace(hour=16, minute=0, second=0, microsecond=0) <= now <= now.replace(hour=20, minute=0, second=0, microsecond=0)

    market_alive = monitor_active_market and (monitor_thread_market is not None) and monitor_thread_market.is_alive()
    ah_alive = monitor_active_ah and (monitor_thread_ah is not None) and monitor_thread_ah.is_alive()

    return jsonify({
        "market_active": market_alive,
        "ah_active": ah_alive,
        "market_open": market_open,
        "ah_open": ah_open,
    })

@app.route('/api/monitor/threshold', methods=['GET', 'POST'])
def api_monitor_threshold():
    """[김선화] 탐지 임계치 조회 및 설정 (정규장/시간외 분리)"""
    global monitor_threshold, monitor_threshold_ah
    if request.method == 'POST':
        try:
            data = request.get_json()
            if 'threshold' in data: monitor_threshold = float(data['threshold'])
            if 'threshold_ah' in data: monitor_threshold_ah = float(data['threshold_ah'])
            return jsonify({
                "status": "success", 
                "message": "임계치 설정이 변경되었습니다.",
                "threshold": monitor_threshold,
                "threshold_ah": monitor_threshold_ah
            })
        except Exception as e:
            return jsonify({"status": "error", "message": str(e)}), 400
    return jsonify({"threshold": monitor_threshold, "threshold_ah": monitor_threshold_ah})

@app.route('/api/monitor/min_volume', methods=['GET', 'POST'])
def api_monitor_min_volume():
    """[김선화] 최소 거래량 필터 조회 및 설정 (정규장/시간외 분리)"""
    global monitor_min_volume, monitor_min_volume_ah
    if request.method == 'POST':
        try:
            data = request.get_json()
            if 'min_volume' in data: monitor_min_volume = int(data['min_volume'])
            if 'min_volume_ah' in data: monitor_min_volume_ah = int(data['min_volume_ah'])
            return jsonify({
                "status": "success", 
                "message": "거래량 필터 설정이 변경되었습니다.",
                "min_volume": monitor_min_volume,
                "min_volume_ah": monitor_min_volume_ah
            })
        except Exception as e:
            return jsonify({"status": "error", "message": str(e)}), 400
    return jsonify({"min_volume": monitor_min_volume, "min_volume_ah": monitor_min_volume_ah})


@app.route('/api/alerts')
def get_alerts():
    """최근 알림 목록 조회 (필터링 조건 최적화 및 안정화)"""
    sort_by = request.args.get('sort', 'change_rate')
    try:
        now = datetime.now()
        is_after_hours = now.hour >= 16 and now.hour < 20
        current_threshold = float(monitor_threshold_ah if is_after_hours else monitor_threshold)
        current_min_volume = int(monitor_min_volume_ah if is_after_hours else monitor_min_volume)

        alerts = [
            a for a in price_alerts_store.values()
            if a['change_rate'] >= current_threshold and a.get('volume', 0) >= current_min_volume
        ]

        sort_key = {
            'recommend': lambda x: x.get('recommend_score', 0),
            'foreign_net_buy': lambda x: x.get('foreign_net_buy', 0),
            'time': lambda x: x.get('created_at', ''),
        }.get(sort_by, lambda x: x.get('change_rate', 0))

        alerts.sort(key=sort_key, reverse=True)
        return jsonify(alerts[:100])
    except Exception as e:
        print(f"API 오류(get_alerts): {e}")
        return jsonify([])

@app.route('/api/stock/<code>/disclosures')
def get_stock_disclosures(code):
    """특정 종목의 공시 목록 — 스코어링 시점에 저장된 DB 데이터 반환."""
    try:
        import json as _json
        conn = _new_db_conn()
        cursor = conn.cursor()
        cursor.execute("SELECT disc_json FROM tr_audit_recommendations WHERE code = ? LIMIT 1", (code,))
        row = cursor.fetchone()
        conn.close()
        if row and row['disc_json']:
            return jsonify(_json.loads(row['disc_json']))
        return jsonify([])
    except Exception as e:
        app.logger.warning(f"Disclosures DB fetch failed ({code}): {e}")
        return jsonify([])

@app.route('/api/targets/live-prices')
def get_live_prices():
    """[김정음] 종목코드 목록의 실시간 현재가·등락률을 병렬 조회하여 반환합니다."""
    codes_str = request.args.get('codes', '')
    if not codes_str:
        return jsonify({})
    codes = [c.strip() for c in codes_str.split(',') if c.strip()]

    result = {}
    # 1. 일괄(Batch) Polling API 호출로 초고속 조회
    try:
        url = f"https://polling.finance.naver.com/api/realtime/domestic/stock/{','.join(codes)}"
        headers = {'User-Agent': 'Mozilla/5.0'}
        res = requests.get(url, headers=headers, timeout=5)
        if res.status_code == 200:
            datas = res.json().get('datas', [])
            for d in datas:
                item_code = d.get('itemCode')
                close_raw = int(d.get('closePriceRaw') or 0)
                diff_raw = int(d.get('compareToPreviousClosePriceRaw') or 0)
                rate_raw = float(d.get('fluctuationsRatioRaw') or 0.0)
                if close_raw > 0 and item_code:
                    result[item_code] = {'price': close_raw, 'change_rate': round(rate_raw, 2), 'change': diff_raw}
    except Exception as e:
        print(f"Batch live-prices error: {e}")

    # 2. 누락된 종목 개별 fallback
    missing = [c for c in codes if c not in result]
    if missing:
        def fetch_one(code):
            return code, get_detailed_price(code)
        with ThreadPoolExecutor(max_workers=min(10, len(missing))) as executor:
            futures = {executor.submit(fetch_one, code): code for code in missing}
            for future in as_completed(futures):
                code, d = future.result()
                if d.get('current_price', 0) > 0:
                    result[code] = {'price': d['current_price'], 'change_rate': d['change_rate'], 'change': d['change']}
    return jsonify(result)

@app.route('/api/targets/migrate', methods=['POST'])
def migrate_targets():
    """섹터별 추천 데이터(results/sector_recommendations.json)를 읽어 활성 DB(MySQL 또는 로컬 SQLite)로 이관합니다."""
    if not check_is_prod():
        return jsonify({
            'success': False,
            'message': '데이터 이관 기능은 운영 서버 환경(IS_PROD=true)에서만 사용할 수 있습니다.'
        }), 403

    sector_json_path = os.path.join(RESULTS_DIR, 'sector_recommendations.json')

    records = []

    # 1. JSON 파일 로드 (audit_logic.md 지침에 따라 Claude 세션이 생성한 섹터별 추천 결과)
    if os.path.exists(sector_json_path):
        try:
            with open(sector_json_path, 'r', encoding='utf-8') as f:
                data = json.load(f)
                if isinstance(data, list):
                    records = data
        except Exception as read_err:
            return jsonify({
                'success': False,
                'message': f'{sector_json_path} 읽기 실패: {str(read_err)}'
            }), 500

    if not records:
        return jsonify({
            'success': False,
            'message': '이관할 추천 종목 JSON 데이터가 존재하지 않거나 비어 있습니다.'
        }), 400

    try:
        # 2. 연결할 대상 DB 결정 및 연결 획득
        is_mysql = DATABASE_URL is not None and DATABASE_URL.startswith('mysql')
        conn = _new_db_conn()
        db_label = "운영 MySQL DB" if is_mysql else "로컬 SQLite DB"
            
        cursor = conn.cursor()
        
        # 신규 재무/성장성 컬럼 자동 추가 (운영 MySQL 및 로컬 SQLite 대응)
        for col in ['operating_growth', 'revenue_growth', 'pbr', 'op_profit']:
            try:
                col_type = "DOUBLE" if is_mysql else "REAL"
                cursor.execute(f"ALTER TABLE tr_audit_recommendations ADD COLUMN {col} {col_type}")
            except Exception:
                pass
        try:
            cursor.execute(f"ALTER TABLE tr_audit_recommendations ADD COLUMN score_source {'VARCHAR(10)' if is_mysql else 'TEXT'}")
        except Exception:
            pass
                
        # 3. SQLite 테이블이 존재하지 않는 경우 자동 생성 보장
        if not is_mysql:
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS tr_audit_recommendations (
                    code TEXT PRIMARY KEY,
                    name TEXT,
                    sector TEXT,
                    current_price REAL,
                    target_price REAL,
                    upside REAL,
                    opinion TEXT,
                    data_date TEXT,
                    created_at TEXT,
                    score REAL,
                    roe REAL,
                    debt REAL,
                    reason TEXT,
                    news_summary TEXT,
                    rec_type TEXT,
                    one_liner TEXT,
                    disc_json TEXT,
                    operating_growth REAL,
                    revenue_growth REAL,
                    pbr REAL,
                    op_profit REAL
                )
            """)

        # 기존 데이터 초기화
        cursor.execute("DELETE FROM tr_audit_recommendations")

        insert_sql = """
            INSERT INTO tr_audit_recommendations
                (code, name, current_price, target_price, upside, opinion, data_date, created_at,
                 score, roe, debt, reason, news_summary, rec_type, one_liner, disc_json, sector, operating_growth, revenue_growth, pbr, op_profit, score_source)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """
        
        now_str = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
        
        def _get_sector(r):
            sector_val = r.get('sector')
            if not sector_val:
                reason_str = r.get('reason', '')
                if reason_str and reason_str.startswith('['):
                    m = re.match(r'^\[(.*?)\]', reason_str)
                    if m:
                        sector_val = m.group(1)
            return sector_val or '기타'
        
        insert_data = [
            (
                r['code'], r['name'], float(r['current_price']) if r.get('current_price') is not None else 0.0,
                float(r['target_price']) if r.get('target_price') is not None else 0.0,
                float(r['upside']) if r.get('upside') is not None else 0.0,
                r.get('opinion', ''),
                r.get('data_date', ''), now_str,
                float(r['score']) if r.get('score') is not None else 0.0,
                float(r['roe']) if r.get('roe') is not None else 0.0,
                float(r['debt']) if r.get('debt') is not None else 0.0, r.get('reason', ''),
                r.get('news_summary') if isinstance(r.get('news_summary'), str) else json.dumps(r.get('news_summary', []), ensure_ascii=False),
                r.get('rec_type', 'sector'), r.get('one_liner', ''),
                r.get('disc_json') if isinstance(r.get('disc_json'), str) else json.dumps(r.get('disc_json', []), ensure_ascii=False),
                _get_sector(r),
                float(r['operating_growth']) if r.get('operating_growth') is not None else 0.0,
                float(r['revenue_growth']) if r.get('revenue_growth') is not None else 0.0,
                float(r['pbr']) if r.get('pbr') is not None else 0.0,
                float(r['op_profit']) if r.get('op_profit') is not None else 0.0,
                r.get('score_source')
            )
            for r in records
        ]

        cursor.executemany(insert_sql, insert_data)
        conn.commit()
        conn.close()

        return jsonify({
            'success': True,
            'message': f'섹터별 추천 종목 {len(records)}건이 {db_label}로 성공적으로 이관되었습니다.'
        })
        
    except Exception as e:
        return jsonify({
            'success': False,
            'message': f'데이터 이관 중 오류 발생: {str(e)}'
        }), 500



@app.route('/api/pool')
def get_stock_pool():
    """투자적격 종목 풀 조회 (8대 주요 섹터 + 기타 그룹화 반환)"""
    try:
        conn = _new_db_conn()
        cursor = conn.cursor()
        
        # 1. 최신 source_file 조회
        source_file = request.args.get('source_file')
        if not source_file:
            cursor.execute("""
                SELECT source_file FROM tr_stock_pool
                ORDER BY data_date DESC, updated_at DESC LIMIT 1
            """)
            latest_row = cursor.fetchone()
            source_file = latest_row['source_file'] if latest_row else None
            
        # 2. 8대 주요 섹터 식별 (is_sector_leader = 1인 고유 섹터들)
        # sector_category: 'scale'(영업이익 규모 대표) / 'growth'(성장 대표) — 화면 탭 구분용
        top_sectors = []
        sector_categories = {}
        if source_file:
            cursor.execute("""
                SELECT DISTINCT sector, sector_category FROM tr_stock_pool
                WHERE source_file = ? AND is_sector_leader = 1
            """, (source_file,))
            for row in cursor.fetchall():
                top_sectors.append(row['sector'])
                sector_categories[row['sector']] = row['sector_category'] or 'scale'
            
        # 3. tr_audit_recommendations 테이블에서 추천 종목 조회
        cursor.execute("SELECT * FROM tr_audit_recommendations")
        rec_rows = [dict(r) for r in cursor.fetchall()]
        
        # 4. tr_stock_pool 조회
        if source_file:
            cursor.execute("""
                SELECT code, name, sector, roe, pbr, per, debt_ratio, operating_margin, target_price, pool_score, data_date, source_file
                FROM tr_stock_pool
                WHERE source_file = ?
            """, (source_file,))
        else:
            cursor.execute("""
                SELECT code, name, sector, roe, pbr, per, debt_ratio, operating_margin, target_price, pool_score, data_date, source_file
                FROM tr_stock_pool
            """)
        pool_rows = [dict(r) for r in cursor.fetchall()]
        conn.close()
        
        pool_dict = {r['code']: r for r in pool_rows}
        results = []
        rec_codes = set()
        
        # 추천 종목 매핑
        for rec in rec_rows:
            code = rec.get('code')
            if not code:
                continue
            rec_codes.add(code)
            pool_info = pool_dict.get(code, {})
            
            sector_val = rec.get('sector') or pool_info.get('sector') or '기타'
            mapped_sector = sector_val if sector_val in top_sectors else '기타'
            
            results.append({
                "code": code,
                "name": rec.get('name') or pool_info.get('name', ''),
                "sector": sector_val,
                "mapped_sector": mapped_sector,
                "roe": rec.get('roe') or pool_info.get('roe', 0.0),
                "pbr": rec.get('pbr') if rec.get('pbr') is not None else pool_info.get('pbr'),
                "per": pool_info.get('per'),
                "debt_ratio": rec.get('debt') or pool_info.get('debt_ratio', 0.0),
                "adjusted_debt": rec.get('adjusted_debt') if rec.get('adjusted_debt') is not None else (rec.get('debt') or pool_info.get('debt_ratio', 0.0)),
                "prepayments": rec.get('prepayments') if rec.get('prepayments') is not None else 0.0,
                "prep_growth": rec.get('prep_growth') if rec.get('prep_growth') is not None else 0.0,
                "operating_margin": rec.get('operating_margin') if rec.get('operating_margin') is not None else pool_info.get('operating_margin'),
                "target_price": rec.get('target_price') or pool_info.get('target_price', 0.0),
                "pool_score": rec.get('base_score') if rec.get('base_score') is not None else pool_info.get('pool_score', 0.0),
                "priority_score": rec.get('score', 0.0),
                "ai_summary": rec.get('reason', ''),
                "news_summary": rec.get('news_summary', '[]'),
                "disc_json": rec.get('disc_json', '[]'),
                "upside": rec.get('upside', 0.0),
                "current_price": rec.get('current_price', 0.0),
                "is_rec": 1,  # 추천 종목 표시
                "rec_type": rec.get('rec_type') or 'sector',
                "one_liner": rec.get('one_liner', ''),
                "opinion": rec.get('opinion', ''),
                "operating_growth": rec.get('operating_growth') if rec.get('operating_growth') is not None else 0.0,
                "revenue_growth": rec.get('revenue_growth') if rec.get('revenue_growth') is not None else 0.0,
                "op_profit": rec.get('op_profit') if rec.get('op_profit') is not None else 0.0,
                "score_source": rec.get('score_source')
            })
            
        # 추천이 아닌 일반 풀 종목 추가
        other_stocks = []
        for r in pool_rows:
            if r['code'] not in rec_codes:
                sector_val = r['sector'] or '기타'
                mapped_sector = sector_val if sector_val in top_sectors else '기타'
                other_stocks.append({
                    "code": r['code'],
                    "name": r['name'],
                    "sector": sector_val,
                    "mapped_sector": mapped_sector,
                    "roe": r['roe'],
                    "pbr": r['pbr'],
                    "per": r['per'],
                    "debt_ratio": r['debt_ratio'],
                    "operating_margin": r['operating_margin'],
                    "target_price": r['target_price'],
                    "pool_score": r['pool_score'],
                    "priority_score": None,
                    "ai_summary": None,
                    "news_summary": None,
                    "upside": None,
                    "current_price": None,
                    "is_rec": 0,
                    "rec_type": None
                })
                
        # 일반 종목 스코어 순 정렬
        other_stocks.sort(key=lambda x: x['pool_score'] or 0.0, reverse=True)
        # 추천 종목 우선순위 순 정렬
        results.sort(key=lambda x: x['priority_score'] or 0.0, reverse=True)
        
        combined = results + other_stocks

        # 선정 방식 표시: 대화 선정(AI) / 자동 집계(키워드) 및 선정 시각
        sources = [r.get('score_source') for r in rec_rows if r.get('rec_type') in ('kospi', 'kosdaq')]
        if any(src in ('ai', 'ai-kw') for src in sources):
            sel_source = 'ai'
        elif any(src == 'keyword' for src in sources):
            sel_source = 'keyword'
        else:
            sel_source = None
        created = [str(r.get('created_at')) for r in rec_rows if r.get('rec_type') in ('kospi', 'kosdaq') and r.get('created_at')]
        selection = {
            'source': sel_source,
            'selected_at': max(created) if created else None,
            'fallback_count': sum(1 for src in sources if src == 'ai-kw')
        }
        return jsonify({
            "selection": selection,
            "ranked_by": "sector",
            "top_sectors": top_sectors,
            "stocks": combined
        })
        
    except Exception as e:
        print(f"pool 조회 오류: {e}")
        return jsonify({"ranked_by": "score", "top_sectors": [], "stocks": []})


def run_data_collection(task_id, stock_count=100, fields=None, market='KOSPI', year=None, report_types=None):
    """백그라운드에서 데이터 수집 실행"""
    try:
        tasks[task_id]['status'] = 'running'
        tasks[task_id]['progress'] = 0
        tasks[task_id]['message'] = f'{market} 데이터 수집 시작...'
        tasks[task_id]['logs'] = []

        script_path = os.path.join(os.path.dirname(__file__), 'data_collect.py')
        python_cmd = sys.executable
        if 'uwsgi' in python_cmd.lower():
            python_cmd = 'python'

        timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
        count_label = 'all' if stock_count == 0 else f'top{stock_count}'
        result_filename = f'{market.lower()}_{count_label}_{timestamp}.xlsx'
        result_path = os.path.join(RESULTS_DIR, result_filename)

        cmd = [python_cmd, script_path, '--count', str(stock_count), '--market', market, '--output', result_path]
        
        if year:
            cmd.extend(['--year', str(year)])
        if report_types:
            cmd.extend(['--report_types', ','.join(report_types)])

        if fields:
            cmd.extend(['--fields', ','.join(fields)])

        process = subprocess.Popen(
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            encoding='utf-8',
            cwd=os.path.dirname(__file__)
        )
        
        tasks[task_id]['process'] = process

        for line in process.stdout:
            line = line.strip()
            if line:
                tasks[task_id]['message'] = line
                tasks[task_id]['logs'].append(line)
                if len(tasks[task_id]['logs']) > 100:
                    tasks[task_id]['logs'].pop(0)
                
                if '진행률:' in line:
                    try:
                        start_idx = line.find('[')
                        end_idx = line.find(']')
                        if start_idx != -1 and end_idx != -1:
                            bracket_content = line[start_idx+1:end_idx]
                            if '/' in bracket_content:
                                current, total = map(int, bracket_content.split('/'))
                                tasks[task_id]['progress'] = int((current / total) * 100)
                        elif '%' in line:
                            percent_val = line.split('%')[0].split()[-1]
                            tasks[task_id]['progress'] = int(percent_val)
                    except:
                        pass

        process.wait()

        if 'process' in tasks[task_id]:
            del tasks[task_id]['process']

        if tasks[task_id].get('status') == 'cancelled':
            return

        if process.returncode == 0:
            if os.path.exists(result_path):
                tasks[task_id]['status'] = 'completed'
                tasks[task_id]['progress'] = 100
                tasks[task_id]['message'] = f'데이터 수집 완료! (로컬 저장: {result_filename})'
                tasks[task_id]['result_file'] = result_filename
                
                # 메타데이터 JSON 로컬 저장
                try:
                    meta_path = result_path.replace('.xlsx', '.json')
                    meta_data = {
                        'filename': result_filename,
                        'market': market,
                        'stock_count': stock_count,
                        'created_at': datetime.now().isoformat(),
                        'size': os.path.getsize(result_path)
                    }
                    with open(meta_path, 'w', encoding='utf-8') as f:
                        json.dump(meta_data, f, ensure_ascii=False, indent=2)
                except Exception as meta_err:
                    print(f"메타데이터 저장 오류: {meta_err}")
            else:
                tasks[task_id]['status'] = 'error'
                tasks[task_id]['message'] = '결과 파일을 찾을 수 없습니다.'
        else:
            error_msg = process.stderr.read()
            tasks[task_id]['status'] = 'error'
            tasks[task_id]['message'] = f'오류 발생: {error_msg}'

    except Exception as e:
        tasks[task_id]['status'] = 'error'
        tasks[task_id]['message'] = f'오류 발생: {str(e)}'

def check_is_local():
    return os.name == 'nt' or 'PYTHONANYWHERE_DOMAIN' not in os.environ

def check_is_prod():
    return (os.getenv('RUN_MODE') == 'prod') or (os.getenv('FLASK_ENV') == 'production') or (os.getenv('IS_PROD') == 'true')

ASSET_REPORT_OUTPUTS_DIR = Path(__file__).resolve().parent / 'asset_report' / 'outputs'
_ASSET_REPORT_FILE_RE = re.compile(r'^asset_report_(\d{4}_\d{2})\.html$')


def _list_asset_report_months():
    """outputs 디렉토리에 존재하는 월별 자산 보고서 목록([(ym, Path), ...], 최신순)을 반환한다."""
    if not ASSET_REPORT_OUTPUTS_DIR.is_dir():
        return []
    items = []
    for p in ASSET_REPORT_OUTPUTS_DIR.iterdir():
        if not p.is_file():
            continue
        m = _ASSET_REPORT_FILE_RE.match(p.name)
        if m:
            items.append((m.group(1), p))
    items.sort(key=lambda x: x[0], reverse=True)
    return items


def _resolve_asset_report_path(ym=None):
    """월별 자산 보고서 HTML 경로를 검증해 반환한다 (ym 생략 시 최신 파일)."""
    items = _list_asset_report_months()
    if not items:
        return None
    if ym is not None:
        if not re.fullmatch(r'\d{4}_\d{2}', ym):
            return None
        for item_ym, p in items:
            if item_ym == ym:
                return p
        return None
    return items[0][1]


def _inject_asset_report_month_bar(html_text, active_ym, available_months):
    """월별 보고서 HTML 상단에 월 전환 네비게이션 바를 주입한다 (원본 HTML 파일 무수정)."""
    if not available_months:
        return html_text

    def _fmt_ym(ym_str):
        y, m = ym_str.split('_')
        return f"{y}년 {int(m)}월"

    if len(available_months) <= 8:
        controls_html = "".join(
            f'<a href="/asset-report/{ym_val}" class="ar-month-pill{" active" if ym_val == active_ym else ""}">{_fmt_ym(ym_val)}</a>'
            for ym_val in available_months
        )
    else:
        options_html = "".join(
            f'<option value="{ym_val}"{" selected" if ym_val == active_ym else ""}>{_fmt_ym(ym_val)}</option>'
            for ym_val in available_months
        )
        controls_html = f'<select class="ar-month-select" onchange="if(this.value)location.href=\'/asset-report/\'+this.value;">{options_html}</select>'

    style_block = """
<style id="ar-month-bar-style">
body { flex-direction: column !important; gap: 10px !important; padding: 12px 20px !important; }
.deck-container { max-height: calc(95vh - 52px) !important; }
.ar-month-bar {
  width: 100%; max-width: 1460px; display: flex; justify-content: space-between;
  align-items: center; gap: 12px; flex-wrap: wrap; padding: 8px 16px;
  border-radius: 12px; background: rgba(15, 21, 35, 0.94);
  border: 1px solid rgba(255, 255, 255, 0.1); box-shadow: 0 8px 20px rgba(0, 0, 0, 0.35);
}
.ar-month-left { display: flex; align-items: center; gap: 12px; font-size: 13.5px; color: #94a3b8; font-weight: 600; }
.ar-home-btn {
  text-decoration: none; color: #f1f5f9; background: rgba(255, 255, 255, 0.08);
  border: 1px solid rgba(255, 255, 255, 0.12); padding: 5px 12px; border-radius: 8px;
  font-size: 13px; font-weight: 600;
}
.ar-home-btn:hover { background: rgba(255, 255, 255, 0.16); }
.ar-month-pills { display: flex; align-items: center; gap: 6px; flex-wrap: wrap; }
.ar-month-pill {
  text-decoration: none; color: #94a3b8; background: rgba(255, 255, 255, 0.04);
  border: 1px solid rgba(255, 255, 255, 0.1); padding: 5px 13px; border-radius: 999px;
  font-size: 13.5px; font-weight: 600; transition: all 0.15s ease;
}
.ar-month-pill:hover { color: #fff; background: rgba(56, 189, 248, 0.14); border-color: rgba(56, 189, 248, 0.35); }
.ar-month-pill.active {
  color: #10b981; background: rgba(16, 185, 129, 0.15);
  border-color: rgba(16, 185, 129, 0.45); font-weight: 800;
}
.ar-month-select {
  background: #0f1523; color: #f1f5f9; border: 1px solid rgba(255, 255, 255, 0.18);
  border-radius: 8px; padding: 5px 12px; font-size: 13.5px; font-weight: 600;
}
@media print { .ar-month-bar { display: none !important; } }
</style>"""

    bar_html = f"""
<div class="ar-month-bar no-print">
  <div class="ar-month-left">
    <a href="/" class="ar-home-btn">← 커피하우스</a>
    <span>📊 월별 자산보고서</span>
  </div>
  <div class="ar-month-pills">
    {controls_html}
  </div>
</div>"""

    if '</head>' in html_text:
        html_text = html_text.replace('</head>', f'{style_block}\n</head>', 1)
    if '<body>' in html_text:
        html_text = html_text.replace('<body>', f'<body>\n{bar_html}', 1)
    return html_text


@app.route('/')
def index():
    is_prod = check_is_prod()
    return render_template('index.html', is_local=check_is_local(), is_prod=is_prod)


@app.route('/asset-report')
@app.route('/asset-report/<ym>')
def view_asset_report(ym=None):
    """생성된 독립형 월별 자산/배당금/지출 HTML 보고서를 로그인 세션 내에서 반환한다."""
    report_path = _resolve_asset_report_path(ym)
    if not report_path:
        return "생성된 자산 보고서가 없습니다.", 404
    m = _ASSET_REPORT_FILE_RE.match(report_path.name)
    active_ym = m.group(1) if m else (ym or '')
    available_months = [item_ym for item_ym, _ in _list_asset_report_months()]
    html_text = report_path.read_text(encoding='utf-8')
    return _inject_asset_report_month_bar(html_text, active_ym, available_months), 200, {'Content-Type': 'text/html; charset=utf-8'}

@app.route('/api/collect', methods=['POST'])
def start_collection():
    if not check_is_local():
        return jsonify({'success': False, 'message': '서버 환경에서는 데이터 수집 기능을 사용할 수 없습니다.'}), 403
        
    data = request.get_json() or {}
    stock_count = data.get('stock_count', 100)
    fields = data.get('fields', [])
    market = data.get('market', 'KOSPI')
    tickers = data.get('tickers', [])
    year = data.get('year')
    report_types = data.get('report_types', [])

    task_id = str(uuid.uuid4())
    tasks[task_id] = {
        'status': 'pending',
        'progress': 0,
        'message': '대기 중...',
        'stock_count': stock_count,
        'market': market,
        'tickers': tickers,
        'created_at': datetime.now().isoformat()
    }

    thread = threading.Thread(target=run_data_collection, args=(task_id, stock_count, fields, market, year, report_types))
    thread.start()

    return jsonify({
        'success': True,
        'task_id': task_id,
        'message': '데이터 수집이 시작되었습니다.'
    })

def run_calibrate_and_rebuild(task_id, filename):
    try:
        tasks[task_id]['status'] = 'running'
        tasks[task_id]['progress'] = 10
        tasks[task_id]['message'] = '최신 수집 엑셀 데이터 파일 검증 중...'
        
        results_dir = os.path.join(os.path.dirname(__file__), 'results')
        file_path = os.path.join(results_dir, filename)
        if not os.path.exists(file_path):
            tasks[task_id]['status'] = 'failed'
            tasks[task_id]['message'] = f"보정할 엑셀 수집 파일이 존재하지 않습니다: {filename}"
            return
            
        tasks[task_id]['message'] = f"대상 파일 발견: {filename}. 실시간 시가총액 보정 시작..."
        tasks[task_id]['progress'] = 20
        
        # 1. 시가총액 보정 실행
        base_trade_dir = os.path.dirname(os.path.abspath(__file__))
        py_exe = sys.executable
        res = subprocess.run(
            [py_exe, os.path.join(base_trade_dir, 'calibrate_market_cap.py'), '--source_file', file_path],
            capture_output=True, text=True, encoding='utf-8', cwd=base_trade_dir
        )
        if res.returncode != 0:
            tasks[task_id]['status'] = 'failed'
            tasks[task_id]['message'] = f"시가총액 보정 실패: {res.stderr or res.stdout}"
            return
            
        tasks[task_id]['progress'] = 60
        tasks[task_id]['message'] = 'KOSPI/KOSDAQ 2대 시장 트랙 정량 필터링 및 파이프라인 분석 가동 중...'
        
        # 2. 통합 파이프라인 실행
        res = subprocess.run(
            [py_exe, os.path.join(base_trade_dir, 'run_pipeline.py'), '--source_file', file_path],
            capture_output=True, text=True, encoding='utf-8', cwd=base_trade_dir
        )
        if res.returncode != 0:
            tasks[task_id]['status'] = 'failed'
            tasks[task_id]['message'] = f"파이프라인 실행 실패: {res.stderr or res.stdout}"
            return
            
        tasks[task_id]['progress'] = 85
        tasks[task_id]['message'] = '정성적 분석 코멘트(One-liner/Reason) 적재 중...'
        
        # 3. 정성 요약 적재 실행
        res = subprocess.run(
            [py_exe, os.path.join(base_trade_dir, 'enrich_recommendations.py')],
            capture_output=True, text=True, encoding='utf-8', cwd=base_trade_dir
        )
        if res.returncode != 0:
            tasks[task_id]['status'] = 'failed'
            tasks[task_id]['message'] = f"코멘트 적재 실패: {res.stderr or res.stdout}"
            return
            
        tasks[task_id]['progress'] = 100
        tasks[task_id]['status'] = 'completed'
        tasks[task_id]['message'] = '시가총액 보정 및 KOSPI/KOSDAQ 트랙 재집계 완료! 대시보드를 새로고침하세요.'
        
    except Exception as e:
        tasks[task_id]['status'] = 'failed'
        tasks[task_id]['message'] = f"오류 발생: {str(e)}"

@app.route('/api/calibrate_and_rebuild', methods=['POST'])
def start_calibration_and_rebuild():
    if not check_is_local():
        return jsonify({'success': False, 'message': '서버 환경에서는 이 기능을 사용할 수 없습니다.'}), 403
        
    data = request.get_json() or {}
    filename = data.get('filename')
    if not filename:
        return jsonify({'success': False, 'message': '보정할 파일명이 누락되었습니다.'}), 400
        
    task_id = str(uuid.uuid4())
    tasks[task_id] = {
        'status': 'pending',
        'progress': 0,
        'message': '대기 중...',
        'created_at': datetime.now().isoformat()
    }
    
    thread = threading.Thread(target=run_calibrate_and_rebuild, args=(task_id, filename))
    thread.start()
    
    return jsonify({
        'success': True,
        'task_id': task_id,
        'message': '시가총액 보정 및 재집계 작업이 백그라운드에서 시작되었습니다.'
    })

@app.route('/api/status/<task_id>', methods=['GET'])
def get_status(task_id):
    if task_id not in tasks:
        return jsonify({'error': '작업을 찾을 수 없습니다.'}), 404
    task_info = {k: v for k, v in tasks[task_id].items() if k != 'process'}
    return jsonify(task_info)

@app.route('/api/cancel/<task_id>', methods=['POST'])
def cancel_collection(task_id):
    if task_id not in tasks:
        return jsonify({'error': '작업을 찾을 수 없습니다.'}), 404
    
    task = tasks[task_id]
    if task['status'] == 'running' and 'process' in task:
        try:
            process = task['process']
            parent = psutil.Process(process.pid)
            for child in parent.children(recursive=True):
                child.terminate()
            parent.terminate()
            task['status'] = 'cancelled'
            return jsonify({'success': True})
        except Exception as e:
            return jsonify({'success': False, 'message': str(e)}), 500
    return jsonify({'success': False, 'message': '취소할 수 없습니다.'})

def get_portfolio_details(ticker):
    """
    네이버 금융에서 모든 가능한 데이터를 수집합니다.

    get_all_naver_data 함수를 래핑하여 기존 인터페이스 유지 + 추가 데이터 제공
    """
    # 새로운 전체 데이터 수집 함수 사용
    all_data = get_all_naver_data(ticker)

    # 기존 코드 호환성을 위한 필드 매핑
    data = {
        'code': all_data.get('code', ticker),
        'name': all_data.get('name', ''),
        'current_price': all_data.get('current_price', 0),
        'market_cap': all_data.get('market_cap', 'N/A'),
        'opinion': all_data.get('opinion', 'N/A'),
        'target_price': all_data.get('target_price', 0),
        'high_52w': all_data.get('high_52w', 0),
        'low_52w': all_data.get('low_52w', 0),
        'per': all_data.get('per', 0),
        'pbr': all_data.get('pbr', 0),
        'dividend_yield': all_data.get('dividend_yield', 0),
        'revenue_growth': all_data.get('revenue_growth', 'N/A'),
        'profit_growth': all_data.get('profit_growth', 'N/A'),
        'foreign_net_buy': all_data.get('foreign_net_buy_today', 0),
        'inst_net_buy': all_data.get('inst_net_buy_today', 0),
        'rsi': all_data.get('rsi', 0),
    }

    # 새로 추가된 데이터도 포함
    data.update({
        # 기본 시세
        'prev_price': all_data.get('prev_price', 0),
        'open_price': all_data.get('open_price', 0),
        'high_price': all_data.get('high_price', 0),
        'low_price': all_data.get('low_price', 0),
        'volume': all_data.get('volume', 0),
        'trading_value': all_data.get('trading_value', 0),

        # 시가총액 상세
        'market_cap_rank': all_data.get('market_cap_rank', 'N/A'),
        'outstanding_shares': all_data.get('outstanding_shares', 0),

        # 외국인
        'foreign_ownership_ratio': all_data.get('foreign_ownership_ratio', 0),
        'foreign_exhaustion_ratio': all_data.get('foreign_exhaustion_ratio', 0),

        # 투자의견 상세
        'opinion_score': all_data.get('opinion_score', 0),

        # PER/PBR 상세
        'eps': all_data.get('eps', 0),
        'estimated_per': all_data.get('estimated_per', 0),
        'estimated_eps': all_data.get('estimated_eps', 0),
        'bps': all_data.get('bps', 0),

        # 업종 비교
        'sector_per': all_data.get('sector_per', 0),
        'sector_change_rate': all_data.get('sector_change_rate', 0),

        # 재무 상세
        'revenue': all_data.get('revenue', 'N/A'),
        'operating_profit': all_data.get('operating_profit', 'N/A'),
        'net_profit': all_data.get('net_profit', 'N/A'),
        'roe': all_data.get('roe', 0),
        'debt_ratio': all_data.get('debt_ratio', 0),
        'current_ratio': all_data.get('current_ratio', 0),

        # 기술적
         'price_position_52w': all_data.get('price_position_52w', 0),
         
         # 추가 데이터 (뉴스, 수급 추세)
         'news': all_data.get('news', []),
         'foreign_5d_net': all_data.get('foreign_5d_net', 0),
         'foreign_20d_net': all_data.get('foreign_20d_net', 0),
         'inst_5d_net': all_data.get('inst_5d_net', 0),
         'inst_20d_net': all_data.get('inst_20d_net', 0),
         'ma5': all_data.get('ma5', 0),
         'ma20': all_data.get('ma20', 0),
         'treasury_shares': all_data.get('treasury_shares', 0),
         'treasury_ratio': all_data.get('treasury_ratio', 0),
     })

    return data


def get_detailed_price(ticker):
    """[김정음] 네이버 금융 실시간 Polling API에서 현재가, 전일종가, 고가, 저가, 등락 정보를 상세히 가져옵니다."""
    try:
        url = f"https://polling.finance.naver.com/api/realtime/domestic/stock/{ticker}"
        headers = {
            'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36',
            'Referer': 'https://finance.naver.com/'
        }
        res = requests.get(url, headers=headers, timeout=5)
        if res.status_code == 200:
            data = res.json()
            datas = data.get('datas', [])
            if datas:
                d = datas[0]
                close_raw = int(d.get('closePriceRaw') or 0)
                diff_raw = int(d.get('compareToPreviousClosePriceRaw') or 0)
                high_raw = int(d.get('highPriceRaw') or 0)
                low_raw = int(d.get('lowPriceRaw') or 0)
                rate_raw = float(d.get('fluctuationsRatioRaw') or 0.0)
                prev_close = close_raw - diff_raw if close_raw > 0 else 0

                return {
                    'current_price': close_raw,
                    'prev_close': prev_close,
                    'high_price': high_raw,
                    'low_price': low_raw,
                    'change': diff_raw,
                    'change_rate': round(rate_raw, 2)
                }
    except Exception as e:
        print(f"Polling error for {ticker}: {e}")

    # Fallback to mobile basic API
    try:
        url = f"https://m.stock.naver.com/api/stock/{ticker}/basic"
        headers = {'User-Agent': 'Mozilla/5.0'}
        res = requests.get(url, headers=headers, timeout=5)
        if res.status_code == 200:
            d = res.json()
            close_price = int(re.sub(r'[^0-9]', '', str(d.get('closePrice', '0'))))
            diff_str = str(d.get('compareToPreviousClosePrice', '0'))
            is_minus = '-' in diff_str
            diff = int(re.sub(r'[^0-9]', '', diff_str)) * (-1 if is_minus else 1)
            prev_close = close_price - diff if close_price > 0 else 0
            rate = float(d.get('fluctuationsRatio', 0.0))
            return {
                'current_price': close_price,
                'prev_close': prev_close,
                'high_price': 0,
                'low_price': 0,
                'change': diff,
                'change_rate': round(rate, 2)
            }
    except Exception as e:
        print(f"Fallback mobile error for {ticker}: {e}")

    return {'current_price': 0, 'prev_close': 0, 'high_price': 0, 'low_price': 0, 'change': 0, 'change_rate': 0}

analyst_target_cache = {}

def get_analyst_target_price(ticker, force=False):
    """[김정음] 네이버 모바일 통합 API에서 증권사 목표주가 및 투자의견을 가져옵니다."""
    global analyst_target_cache
    entry = analyst_target_cache.get(ticker)
    if not force and entry and time.time() - entry['ts'] < 1800:
        return entry['data']
    result = {'target_price': 0, 'opinion': ''}
    try:
        url = f"https://m.stock.naver.com/api/stock/{ticker}/integration"
        headers = {'User-Agent': 'Mozilla/5.0'}
        res = requests.get(url, headers=headers, timeout=5)
        if res.status_code == 200:
            data = res.json()
            cns = data.get('consensusInfo')
            if cns:
                target_str = str(cns.get('priceTargetMean', '0'))
                target_nums = re.findall(r'[\d,]+', target_str)
                if target_nums:
                    result['target_price'] = int(target_nums[0].replace(',', ''))
                recomm = cns.get('recommMean')
                if recomm:
                    try:
                        r_score = float(recomm)
                        if r_score >= 4.0:
                            result['opinion'] = '매수'
                        elif r_score >= 3.0:
                            result['opinion'] = '중립'
                        else:
                            result['opinion'] = '매도'
                    except:
                        result['opinion'] = str(recomm)
        analyst_target_cache[ticker] = {'data': result, 'ts': time.time()}
    except Exception as e:
        print(f"Error fetching analyst target price {ticker}: {e}")
    return result

@app.route('/api/analyst_target_prices', methods=['POST'])
def get_analyst_target_prices():
    """[김정음] 여러 종목의 증권사 목표주가를 병렬로 조회합니다."""
    try:
        data = request.get_json() or {}
        codes = data.get('codes', [])
        force = bool(data.get('force', False))
        results = {}
        with ThreadPoolExecutor(max_workers=10) as executor:
            future_to_code = {executor.submit(get_analyst_target_price, code, force): code for code in codes}
            for future in as_completed(future_to_code):
                code = future_to_code[future]
                try:
                    results[code] = future.result()
                except Exception:
                    results[code] = {'target_price': 0, 'opinion': ''}
        return jsonify(results)
    except Exception as e:
        return jsonify({'error': str(e)}), 500

watchlist_entry_cache = {}
_sector_map_cache = {'key': None, 'map': {}}

def get_sector_map():
    """[김정음] 최신 원본 엑셀(results/kospi,kosdaq_all_*.xlsx)의 업종 컬럼으로 {종목코드: 업종} 맵을 만든다. 파일이 바뀔 때만 다시 읽는다."""
    try:
        files = sorted((Path(__file__).resolve().parent / 'results').glob('kospi,kosdaq_all_*.xlsx'), key=lambda f: f.stem, reverse=True)
        if not files:
            return {}
        src = files[0]
        key = (str(src), src.stat().st_mtime)
        if _sector_map_cache['key'] != key:
            import pandas as pd
            df = pd.read_excel(src, usecols=['종목코드', '업종'], dtype={'종목코드': str})
            _sector_map_cache['map'] = {
                str(c).strip().zfill(6): str(sec).strip()
                for c, sec in zip(df['종목코드'], df['업종']) if str(sec).strip() not in ('', 'nan')
            }
            _sector_map_cache['key'] = key
        return _sector_map_cache['map']
    except Exception as e:
        print(f"Error loading sector map: {e}")
        return _sector_map_cache.get('map', {})

def get_flow_intensity(ticker, headers):
    """[김도희] 5일 순매수 금액 ÷ 20일 평균 거래대금 (외국인, 기관). 공략주 파이프라인 수급 강도와 같은 계산."""
    try:
        res = requests.get(f"https://m.stock.naver.com/api/stock/{ticker}/trend?pageSize=20&page=1", headers=headers, timeout=5)
        items = res.json() if res.status_code == 200 else []
        if not isinstance(items, list) or not items:
            return None, None
        def num(v):
            raw = re.sub(r'[^0-9\-]', '', str(v or '0'))
            return int(raw) if raw not in ('', '-') else 0
        tv, f_amt, i_amt = [], 0, 0
        for idx, it in enumerate(items[:20]):
            close, vol = num(it.get('closePrice')), num(it.get('accumulatedTradingVolume'))
            if close > 0 and vol > 0:
                tv.append(close * vol)
            if idx < 5:
                f_amt += num(it.get('foreignerPureBuyQuant')) * close
                i_amt += num(it.get('organPureBuyQuant')) * close
        avg_tv = sum(tv) / len(tv) if tv else 0
        if avg_tv <= 0:
            return None, None
        return round(f_amt / avg_tv, 2), round(i_amt / avg_tv, 2)
    except Exception:
        return None, None

def get_entry_zones(ticker, force=False):
    """[김도희] 네이버 모바일 일봉 API 기반 1·2차 진입 구간 계산.
    1차 = MA5·MA20 중 낮은 금액, 2차 = 높은 금액 (상승 추세면 1차 MA20·2차 MA5, 하락 추세면 반대).
    추세(MA5 vs MA20)와 최근 5거래일 내 골든/데드크로스 발생 여부도 함께 반환한다."""
    entry = watchlist_entry_cache.get(ticker)
    if not force and entry and time.time() - entry['ts'] < 600:
        return entry['data']

    result = {
        'current_price': 0,
        'ma5': 0,
        'ma20': 0,
        'regime': 'unknown',
        'entry1_price': 0,
        'entry1_label': '1차 구간',
        'entry2_price': 0,
        'entry2_label': '2차 구간',
        'entry1_diff_pct': 0.0,
        'entry2_diff_pct': 0.0,
        'status': 'unknown',
        'status_label': '-',
        'trend': 'unknown',          # uptrend(5일선 > 20일선) / downtrend(5일선 < 20일선)
        'cross': None,               # golden / dead / None (최근 5거래일 내 교차)
        'cross_days_ago': None,      # 0 = 오늘(최근 거래일) 교차
        'entry1_ma': '',             # 'MA5' 또는 'MA20'
        'entry2_ma': '',
        'foreign_flow_ratio': None,  # 5일 순매수 금액 ÷ 20일 평균 거래대금
        'inst_flow_ratio': None,
        'updated_at': datetime.now().strftime('%H:%M')
    }
    try:
        headers = {'User-Agent': 'Mozilla/5.0'}
        url = f"https://m.stock.naver.com/api/stock/{ticker}/price?pageSize=25&page=1"
        res = requests.get(url, headers=headers, timeout=5)
        if res.status_code == 200:
            items = res.json()
            if isinstance(items, list) and items:
                prices = []
                for it in items:
                    raw = str(it.get('closePrice', '')).replace(',', '').strip()
                    if raw:
                        try:
                            prices.append(int(float(raw)))
                        except Exception:
                            continue
                if prices:
                    cur = prices[0]
                    # 장중 실시간 현재가 보정 (Polling API)
                    try:
                        p_res = requests.get(f"https://polling.finance.naver.com/api/realtime/domestic/stock/{ticker}", headers=headers, timeout=3)
                        if p_res.status_code == 200:
                            p_datas = p_res.json().get('datas', [])
                            if p_datas and int(p_datas[0].get('closePriceRaw') or 0) > 0:
                                cur = int(p_datas[0]['closePriceRaw'])
                    except Exception:
                        pass

                    ma5 = int(round(sum(prices[:5]) / min(5, len(prices))))
                    ma20 = int(round(sum(prices[:20]) / min(20, len(prices))))
                    f_flow, i_flow = get_flow_intensity(ticker, headers)
                    regime = 'reversal' if ma5 < ma20 else 'uptrend'

                    # 최근 5거래일 내 골든/데드크로스: i일 전 MA5-MA20 부호가 그 전날과 바뀐 가장 최근 시점
                    cross, cross_days_ago = None, None
                    def _gap(i):
                        w5, w20 = prices[i:i + 5], prices[i:i + 20]
                        if len(w20) < 20:
                            return None
                        return sum(w5) / 5 - sum(w20) / 20
                    for i in range(5):
                        g_now, g_prev = _gap(i), _gap(i + 1)
                        if g_now is None or g_prev is None:
                            break
                        if g_prev <= 0 < g_now:
                            cross, cross_days_ago = 'golden', i
                            break
                        if g_prev >= 0 > g_now:
                            cross, cross_days_ago = 'dead', i
                            break

                    # 항상 낮은 금액을 1차 구간, 높은 금액을 2차 구간으로 정렬
                    if ma5 <= ma20:
                        e1_price, e1_label = ma5, '1차 구간'
                        e2_price, e2_label = ma20, '2차 구간'
                    else:
                        e1_price, e1_label = ma20, '1차 구간'
                        e2_price, e2_label = ma5, '2차 구간'

                    e1_diff = round((cur - e1_price) / e1_price * 100, 1) if e1_price > 0 else 0.0
                    e2_diff = round((cur - e2_price) / e2_price * 100, 1) if e2_price > 0 else 0.0

                    if regime == 'reversal':
                        # 하락 추세(MA5 < MA20): 5일선 아래 이탈 중이거나 최근 5일 내 데드크로스면 매수 구간 제외
                        if cur >= e2_price and cross != 'dead':
                            st, st_lbl = 'breakout', '🚀 2차 돌파'
                        elif cross == 'dead' or cur < e1_price:
                            st, st_lbl = 'caution', '📉 하락 관망'
                        elif e1_diff <= 2.5:
                            st, st_lbl = 'entry1', '🟢 1차 구간'
                        else:
                            st, st_lbl = 'wait', '⏳ 1~2차 관망'
                    else:
                        # 상승 추세(MA5 >= MA20): 20일선(-2.5% 초과) 이탈 시 하락 관망, 부근 지지 시 1차 구간
                        if e1_diff < -2.5:
                            st, st_lbl = 'caution', '📉 하락 관망'
                        elif e1_diff <= 2.5:
                            st, st_lbl = 'entry1', '🟢 1차 구간'
                        elif cur >= e2_price:
                            if e2_diff <= 2.5:
                                st, st_lbl = 'entry2', '💎 2차 구간'
                            else:
                                st, st_lbl = 'over', '⏸️ 이격 관망'
                        else:
                            st, st_lbl = 'wait', '⏳ 1~2차 관망'

                    result.update({
                        'current_price': cur,
                        'ma5': ma5,
                        'ma20': ma20,
                        'regime': regime,
                        'entry1_price': e1_price,
                        'entry1_label': e1_label,
                        'entry2_price': e2_price,
                        'entry2_label': e2_label,
                        'entry1_diff_pct': e1_diff,
                        'entry2_diff_pct': e2_diff,
                        'status': st,
                        'status_label': st_lbl,
                        'trend': 'downtrend' if ma5 < ma20 else 'uptrend',
                        'cross': cross,
                        'cross_days_ago': cross_days_ago,
                        'entry1_ma': 'MA5' if e1_price == ma5 else 'MA20',
                        'entry2_ma': 'MA20' if e1_price == ma5 else 'MA5',
                        'foreign_flow_ratio': f_flow,
                        'inst_flow_ratio': i_flow,
                        'updated_at': datetime.now().strftime('%H:%M')
                    })
                    watchlist_entry_cache[ticker] = {'data': result, 'ts': time.time()}
    except Exception as e:
        print(f"Error fetching entry zones {ticker}: {e}")
    return result

@app.route('/api/watchlist/entry_zones', methods=['POST'])
def get_watchlist_entry_zones():
    """[김정음] 관심종목 1차(MA5)·2차(MA20) 진입 구간을 병렬로 조회합니다. force=True 시 캐시 무시."""
    try:
        data = request.get_json() or {}
        codes = data.get('codes', [])
        force = bool(data.get('force', False))
        results = {}
        with ThreadPoolExecutor(max_workers=10) as executor:
            future_to_code = {executor.submit(get_entry_zones, code, force): code for code in codes}
            for future in as_completed(future_to_code):
                code = future_to_code[future]
                try:
                    results[code] = future.result()
                except Exception:
                    results[code] = {'current_price': 0, 'entry1_price': 0, 'entry2_price': 0, 'status': 'unknown', 'status_label': '-'}

        # 업종·종목명 부가 (캐시 원본은 건드리지 않도록 복사본에 추가)
        sector_map = get_sector_map()
        names = {}
        etf_codes = set()
        try:
            conn = _new_db_conn()
            cur = conn.cursor()
            cur.execute("SELECT code, name FROM tr_my_stocks")
            names = {dict(r)['code']: dict(r)['name'] for r in cur.fetchall()}
            cur.execute("SELECT code FROM tr_stocks_master WHERE market = 'ETF'")
            etf_codes = {dict(r)['code'] for r in cur.fetchall()}
            conn.close()
        except Exception:
            pass
        etf_name_re = re.compile(r'(?:^|\s)(KODEX|TIGER|KBSTAR|RISE|ACE|SOL|HANARO|ARIRANG|KOSEF|PLUS|TIMEFOLIO|WOORI|KIWOOM|BNK|TREX|HK|1Q)\b|ETF|ETN|인버스|레버리지', re.I)
        for code in list(results.keys()):
            results[code] = dict(results[code])
            stock_name = names.get(code, code)
            results[code]['sector'] = sector_map.get(code) or '기타·ETF'
            results[code]['name'] = stock_name
            results[code]['is_etf'] = (code in etf_codes) or bool(etf_name_re.search(str(stock_name)))
        return jsonify({
            'zones': results,
            'updated_at': datetime.now().strftime('%H:%M:%S')
        })
    except Exception as e:
        return jsonify({'error': str(e)}), 500

def get_market_index(ticker):
    """[김정음] 네이버 모바일 API에서 코스피, 코스닥 지수를 가져옵니다."""
    headers = {
        'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36'
    }
    # 1차: m.stock.naver.com 기본 지수 API
    try:
        url = f"https://m.stock.naver.com/api/index/{ticker}/basic"
        res = requests.get(url, headers=headers, timeout=5)
        if res.status_code == 200:
            d = res.json()
            price = float(str(d.get('closePrice', '0')).replace(',', ''))
            change = float(str(d.get('compareToPreviousClosePrice', '0')).replace(',', '').replace('+', ''))
            rate = float(str(d.get('fluctuationsRatio', '0')).replace(',', '').replace('+', '').replace('%', ''))
            
            dir_code = str(d.get('compareToPreviousPrice', {}).get('code', ''))
            dir_text = d.get('compareToPreviousPrice', {}).get('text', '')
            if (dir_code in ('4', '5') or '하락' in dir_text) and change > 0:
                change = -change
                rate = -rate
            elif dir_code == '3' or '보합' in dir_text:
                change = 0.0
                rate = 0.0

            return {
                'name': d.get('stockName') or ('코스피' if ticker == 'KOSPI' else '코스닥'),
                'code': ticker,
                'price': price,
                'change': change,
                'rate': rate
            }
    except Exception as e:
        print(f"Primary fetch failed for index {ticker}: {e}")

    # 2차: polling.finance.naver.com 실시간 API (Fallback)
    try:
        url = f"https://polling.finance.naver.com/api/realtime/domestic/index/{ticker}"
        res = requests.get(url, headers=headers, timeout=5)
        if res.status_code == 200:
            d = res.json()
            datas = d.get('datas', [])
            if datas:
                item = datas[0]
                price = float(item.get('closePriceRaw') or str(item.get('closePrice', '0')).replace(',', ''))
                change = float(item.get('compareToPreviousClosePriceRaw') or str(item.get('compareToPreviousClosePrice', '0')).replace(',', '').replace('+', ''))
                rate = float(item.get('fluctuationsRatioRaw') or str(item.get('fluctuationsRatio', '0')).replace(',', '').replace('+', '').replace('%', ''))
                
                dir_code = str(item.get('compareToPreviousPrice', {}).get('code', ''))
                dir_text = item.get('compareToPreviousPrice', {}).get('text', '')
                if (dir_code in ('4', '5') or '하락' in dir_text) and change > 0:
                    change = -change
                    rate = -rate
                elif dir_code == '3' or '보합' in dir_text:
                    change = 0.0
                    rate = 0.0

                return {
                    'name': item.get('stockName') or ('코스피' if ticker == 'KOSPI' else '코스닥'),
                    'code': ticker,
                    'price': price,
                    'change': change,
                    'rate': rate
                }
    except Exception as e:
        print(f"Fallback fetch failed for index {ticker}: {e}")

    return {'name': '코스피' if ticker == 'KOSPI' else '코스닥', 'code': ticker, 'price': 0, 'change': 0, 'rate': 0}

def get_market_investor_trend(ticker):
    """[김정음] 네이버 모바일 API에서 투자자별 순매수 및 추세(이전 대비 증감, 시계열)를 가져옵니다. (단위: 억원)"""
    global investor_trend_cache, market_investor_history, market_investor_prev, market_investor_date
    entry = investor_trend_cache.get(ticker)
    if entry and time.time() - entry['ts'] < 10:
        return entry['data']
    empty = {
        'bizdate': None,
        'is_pre_market': True,
        'foreign': None, 'institution': None, 'individual': None,
        'diff': {'foreign': 0, 'institution': 0, 'individual': 0, 'etc': 0},
        'history': []
    }
    try:
        url = f"https://m.stock.naver.com/api/index/{ticker}/trend"
        res = requests.get(url, headers={'User-Agent': 'Mozilla/5.0'}, timeout=5)
        d = res.json()
        bizdate = d.get('bizdate')

        # [김정음] 영업일자(bizdate) 변경 감지 시 전일 수급 히스토리 및 직전값 캐시 즉시 리셋
        if bizdate:
            prev_date = market_investor_date.get(ticker)
            if prev_date and prev_date != bizdate:
                market_investor_history[ticker] = []
                market_investor_prev[ticker] = {}
            market_investor_date[ticker] = bizdate

        def _parse(s):
            try:
                return int(str(s).replace(',', '').replace('+', ''))
            except Exception:
                return None
        
        curr_foreign = _parse(d.get('foreignValue'))
        curr_inst_pure = _parse(d.get('institutionalValue'))
        curr_indiv = _parse(d.get('personalValue'))
        curr_etc = None
        curr_inst_total = curr_inst_pure
        if curr_foreign is not None or curr_inst_pure is not None or curr_indiv is not None:
            curr_etc = -((curr_foreign or 0) + (curr_inst_pure or 0) + (curr_indiv or 0))
            curr_inst_total = (curr_inst_pure or 0) + curr_etc
        
        if ticker not in market_investor_history:
            market_investor_history[ticker] = []
        if ticker not in market_investor_prev:
            market_investor_prev[ticker] = {}

        now_dt = datetime.now()
        now_str = now_dt.strftime('%H:%M')
        # [김정음] 장 개장 전(09:00 이전 또는 당일 수급 수치가 모두 0인 상태) 판정
        is_pre_market = (now_dt.hour < 9) or (curr_foreign == 0 and curr_inst_pure == 0 and curr_indiv == 0)

        if is_pre_market:
            # 장 개장 전에는 전일 잔상과의 차감 계산을 방지하여 0/빈값으로 유지
            market_investor_history[ticker] = [{
                'time': now_str,
                'foreign': curr_foreign or 0,
                'institution': curr_inst_total or 0,
                'institution_pure': curr_inst_pure or 0,
                'individual': curr_indiv or 0,
                'etc': curr_etc or 0
            }]
            market_investor_prev[ticker] = {}
            diff = {'foreign': 0, 'institution': 0, 'individual': 0, 'etc': 0}
            hist = market_investor_history[ticker]
        else:
            hist = market_investor_history[ticker]
            if curr_foreign is not None or curr_inst_pure is not None or curr_indiv is not None:
                # 히스토리가 비어있거나 수급 데이터에 변화가 생긴 경우
                if not hist or (hist[-1].get('foreign') != curr_foreign or hist[-1].get('institution') != curr_inst_total or hist[-1].get('individual') != curr_indiv):
                    if hist:
                        market_investor_prev[ticker] = {
                            'foreign': hist[-1].get('foreign'),
                            'institution': hist[-1].get('institution'),
                            'institution_pure': hist[-1].get('institution_pure'),
                            'individual': hist[-1].get('individual'),
                            'etc': hist[-1].get('etc')
                        }
                    hist.append({
                        'time': now_str,
                        'foreign': curr_foreign,
                        'institution': curr_inst_total,
                        'institution_pure': curr_inst_pure,
                        'individual': curr_indiv,
                        'etc': curr_etc
                    })
                    if len(hist) > 60:
                        hist.pop(0)

            # 직전 값과의 차이 계산
            p = market_investor_prev.get(ticker, {})
            diff = {
                'foreign': (curr_foreign - p.get('foreign')) if (curr_foreign is not None and p.get('foreign') is not None) else 0,
                'institution': (curr_inst_total - p.get('institution')) if (curr_inst_total is not None and p.get('institution') is not None) else 0,
                'individual': (curr_indiv - p.get('individual')) if (curr_indiv is not None and p.get('individual') is not None) else 0,
                'etc': (curr_etc - p.get('etc')) if (curr_etc is not None and p.get('etc') is not None) else 0
            }

        result = {
            'bizdate': bizdate,
            'is_pre_market': is_pre_market,
            'foreign': curr_foreign,
            'institution': curr_inst_total,
            'institution_pure': curr_inst_pure,
            'individual': curr_indiv,
            'etc': curr_etc,
            'diff': diff,
            'history': hist[-30:]
        }
        investor_trend_cache[ticker] = {'data': result, 'ts': time.time()}
        return result
    except Exception as e:
        print(f"Error fetching investor trend {ticker}: {e}")
        if ticker in investor_trend_cache:
            return investor_trend_cache[ticker]['data']
    return empty

def get_stock_investor_trend(ticker):
    """[김정음] 네이버 모바일 API에서 개별 종목의 당일 투자자별 순매수를 가져옵니다. (단위: 주)"""
    global investor_trend_cache
    cache_key = f"stock_{ticker}"
    entry = investor_trend_cache.get(cache_key)
    if entry and time.time() - entry['ts'] < 300:
        return entry['data']
    empty = {'foreign': None, 'institution': None, 'individual': None}
    try:
        url = f"https://m.stock.naver.com/api/stock/{ticker}/trend"
        res = requests.get(url, headers={'User-Agent': 'Mozilla/5.0'}, timeout=5)
        d = res.json()
        if not d:
            return empty
        today = d[0]
        def _parse(s):
            try:
                return int(str(s).replace(',', '').replace('+', ''))
            except Exception:
                return None
        result = {
            'foreign':     _parse(today.get('foreignerPureBuyQuant')),
            'institution': _parse(today.get('organPureBuyQuant')),
            'individual':  _parse(today.get('individualPureBuyQuant')),
        }
        investor_trend_cache[cache_key] = {'data': result, 'ts': time.time()}
        return result
    except Exception as e:
        print(f"Error fetching stock investor trend {ticker}: {e}")
    return empty


futures_index_cache = {}
futures_intraday_cache = {}  # {'NQcv1': {'data': {...}, 'ts': float}}


def get_nasdaq_futures_kr_intraday():
    """[김도희] 네이버 해외선물 1분봉(NQcv1)을 우선 조회해 한국 정규장(09:00~15:30 KST) 공백 없는 시계열을 추출한다.
    네이버 당일 분봉에 정규장 구간이 아직 없는 시간대(장전·주말 등)에는 Yahoo 5분봉(5일)으로 폴백한다. (60초 캐시)"""
    now = time.time()
    cached = futures_intraday_cache.get('NQcv1')
    if cached and now - cached['ts'] < 60:
        return dict(cached['data'])

    empty = {'date': '', 'open_0900': 0.0, 'points': []}
    headers = {'User-Agent': 'Mozilla/5.0'}

    # 1차: 네이버 CME NQcv1 당일 1분봉 (공백 없음, 서머타임 자동 반영)
    try:
        from zoneinfo import ZoneInfo
        n_res = requests.get(
            'https://m.stock.naver.com/front-api/chart/pricesByPeriod'
            '?reutersCode=NQcv1&category=major&chartInfoType=futures&scriptChartScope=day&scriptChartType=day',
            headers=headers,
            timeout=5
        )
        if n_res.status_code == 200:
            n_body = (n_res.json().get('result') or {})
            infos = n_body.get('priceInfos') or []
            tz_src = ZoneInfo('America/Chicago')
            tz_kst = ZoneInfo('Asia/Seoul')
            by_date = {}
            for x in infos:
                dt_str = str(x.get('localDateTime') or '')
                p = x.get('currentPrice')
                if p is None:
                    p = x.get('closePrice')
                if len(dt_str) < 12 or p is None:
                    continue
                dt_kst = datetime.strptime(dt_str[:12], '%Y%m%d%H%M').replace(tzinfo=tz_src).astimezone(tz_kst)
                hhmm = dt_kst.hour * 100 + dt_kst.minute
                if 900 <= hhmm <= 1530:
                    d_str = dt_kst.strftime('%Y-%m-%d')
                    min_from_open = (dt_kst.hour * 60 + dt_kst.minute) - 540
                    by_date.setdefault(d_str, []).append({
                        'm': min_from_open,
                        'p': round(float(p), 2),
                        't': dt_kst.strftime('%H:%M'),
                    })
            if by_date:
                latest_date = sorted(by_date.keys())[-1]
                raw_pts = sorted(by_date[latest_date], key=lambda x: x['m'])
                # SVG 경량화: 2분 간격으로 간추리되 시작점·끝점은 항상 보존
                pts = [pt for idx_p, pt in enumerate(raw_pts) if idx_p == 0 or idx_p == len(raw_pts) - 1 or pt['m'] % 2 == 0]
                data = {
                    'date': latest_date,
                    'open_0900': pts[0]['p'] if pts else 0.0,
                    'points': pts,
                }
                futures_intraday_cache['NQcv1'] = {'data': data, 'ts': now}
                return dict(data)
    except Exception as e:
        print(f"Error fetching Naver NQcv1 KR intraday: {e}")

    # 2차 폴백: Yahoo Finance 5분봉(NQ=F, 최근 5일)
    try:
        from datetime import timezone
        res = requests.get(
            'https://query1.finance.yahoo.com/v8/finance/chart/NQ=F?interval=5m&range=5d',
            headers=headers,
            timeout=5
        )
        if res.status_code != 200:
            return cached['data'] if cached else empty
        chart = (res.json().get('chart') or {}).get('result') or []
        if not chart:
            return cached['data'] if cached else empty

        d0 = chart[0]
        ts_list = d0.get('timestamp') or []
        quotes = ((d0.get('indicators') or {}).get('quote') or [{}])[0]
        closes = quotes.get('close') or []

        kst = timezone(timedelta(hours=9))
        by_date = {}
        for ts, c in zip(ts_list, closes):
            if c is None:
                continue
            dt_kst = datetime.fromtimestamp(ts, kst)
            hhmm = dt_kst.hour * 100 + dt_kst.minute
            if 900 <= hhmm <= 1530:
                d_str = dt_kst.strftime('%Y-%m-%d')
                min_from_open = (dt_kst.hour * 60 + dt_kst.minute) - 540  # 09:00 = 0, 15:30 = 390
                by_date.setdefault(d_str, []).append({
                    'm': min_from_open,
                    'p': round(float(c), 2),
                    't': dt_kst.strftime('%H:%M'),
                })

        if not by_date:
            return cached['data'] if cached else empty

        latest_date = sorted(by_date.keys())[-1]
        pts = sorted(by_date[latest_date], key=lambda x: x['m'])
        data = {
            'date': latest_date,
            'open_0900': pts[0]['p'] if pts else 0.0,
            'points': pts,
        }
        futures_intraday_cache['NQcv1'] = {'data': data, 'ts': now}
        return dict(data)
    except Exception as e:
        print(f"Error fetching NQ=F KR intraday: {e}")
        return cached['data'] if cached else empty

# [김정음] 장중 신호용 시계열을 Gunicorn 워커·signal_recorder.py 간 공유하기 위한 파일 저장소 (워커별 전역 변수 대신 사용)
# 키별로 파일을 분리해(trade_intraday_signal_<키>.json) 서로 다른 시계열의 동시 쓰기 충돌을 막는다
INTRADAY_SIGNAL_DIR = Path(tempfile.gettempdir())
FOREIGN_FLOW_WINDOW_SEC = 600      # 외국인 '최근 흐름' 비교 구간 (10분)
FOREIGN_FLOW_MIN_SPAN_SEC = 300    # 구간이 덜 찼을 때 최소 5분 이상 쌓여야 판정
FOREIGN_FLOW_THRESHOLD = 300       # 최근 구간 순매수 변화 ±300억 이상일 때만 매수/매도로 판정


def _shared_series_update(key, now_ts, value, keep_sec, min_gap_sec=15, day_tag=None):
    """[김정음] 공유 파일에 (ts, value)를 추가하고 keep_sec 이내 시계열을 돌려준다.
    day_tag가 바뀌면(영업일 변경) 해당 시계열을 초기화한다. 같은 키를 여러 프로세스가 동시에 쓰면 표본 1개가 빠질 수 있으나 다음 틱에 복구된다."""
    store_path = INTRADAY_SIGNAL_DIR / f'trade_intraday_signal_{key}.json'
    try:
        entry = json.loads(store_path.read_text(encoding='utf-8'))
        if not isinstance(entry, dict):
            entry = {}
    except Exception:
        entry = {}
    series = entry.get('series') or []
    if day_tag is not None and entry.get('day') != day_tag:
        series = []
    series = [(t, v) for t, v in series if t >= now_ts - keep_sec]
    if value is not None and (not series or now_ts - series[-1][0] >= min_gap_sec):
        series.append((now_ts, value))
        try:
            tmp = store_path.with_name(f"{store_path.name}.{os.getpid()}.tmp")
            tmp.write_text(json.dumps({'day': day_tag, 'series': series}), encoding='utf-8')
            os.replace(tmp, store_path)
        except Exception as e:
            print(f"[intraday signal store] write failed: {e}")
    return series


def _record_and_calc_futures_delta(now_ts, rate):
    """최근 15분(900초) 이내 고점 대비 낙폭(drop, <=0)과 저점 대비 반등폭(rise, >=0)을 계산한다. (워커 공유 시계열)"""
    series = _shared_series_update('NQ_RATE', now_ts, rate, keep_sec=1200)
    in_win = [r for t, r in series if t >= now_ts - 900 and t < now_ts]
    if not in_win:
        return None, None
    return round(rate - max(in_win), 2), round(rate - min(in_win), 2)


def _calc_recent_foreign_flow(now_ts, f_val, bizdate):
    """[김정음] 코스피 외국인 누적 순매수(억원)의 최근 10분 변화량을 시간 기준으로 계산한다.
    반환: (delta_억원 또는 None, 실제 비교 구간 분). 표본이 5분 미만이면 None(판정 보류)."""
    series = _shared_series_update('KOSPI_FOREIGN', now_ts, f_val,
                                   keep_sec=FOREIGN_FLOW_WINDOW_SEC + 300, day_tag=bizdate)
    if f_val is None or not series:
        return None, 0
    target = now_ts - FOREIGN_FLOW_WINDOW_SEC
    older = [(t, v) for t, v in series if t <= target]
    base_t, base_v = older[-1] if older else series[0]
    span = now_ts - base_t
    if span < FOREIGN_FLOW_MIN_SPAN_SEC:
        return None, 0
    return f_val - base_v, int(round(span / 60))


def _evaluate_nasdaq_divergence(kospi_data, kosdaq_data, nq_data):
    """[김도희] 국내 정규장(평일 09:00~15:30 KST) 양방향 실전 신호 판정.
    외국인 매수/매도는 누적 부호가 아니라 '최근 10분 순매수 변화'(±300억 이상)로 판정한다.
    1) 부분 매도 검토: 나스닥 선물 하락 + 코스피 외국인 최근 순매도 (코스피 등락 무관, 문구만 분기)
    2) 역행·동반 하락 주의: 나스닥 선물 하락 + 외국인 순매도 미확인 (코스피·코스닥 등락 무관, 문구만 분기)
    3) 재매수 검토: 나스닥 선물 상승 또는 15분 저점 대비 반등 + 코스피 외국인 최근 순매수 (코스피 등락 무관)
    """
    now_dt = datetime.now()
    hhmm = now_dt.hour * 100 + now_dt.minute
    is_kr_open = (now_dt.weekday() < 5) and (900 <= hhmm <= 1530)

    k_rate = float(kospi_data.get('rate') or 0.0)
    q_rate = float(kosdaq_data.get('rate') or 0.0)
    nq_rate = float(nq_data.get('rate') or 0.0)
    nq_price = float(nq_data.get('price') or 0.0)
    delta_drop = nq_data.get('delta_15m')
    delta_rise = nq_data.get('delta_15m_rise')

    # 코스피 외국인 실시간 수급 (단위: 억원, 당일 누적)
    inv = kospi_data.get('investor') or {}
    f_val = inv.get('foreign')
    is_pre = bool(inv.get('is_pre_market'))
    recent_f_delta, span_min = (None, 0)
    if is_kr_open and not is_pre and f_val is not None:
        recent_f_delta, span_min = _calc_recent_foreign_flow(time.time(), f_val, inv.get('bizdate'))

    foreign_selling = recent_f_delta is not None and recent_f_delta <= -FOREIGN_FLOW_THRESHOLD
    foreign_buying = recent_f_delta is not None and recent_f_delta >= FOREIGN_FLOW_THRESHOLD

    if is_pre or f_val is None:
        f_txt = '집계 전'
    elif recent_f_delta is None:
        f_txt = f"최근 흐름 집계 중 (누적 {int(round(f_val)):+,}억)"
    else:
        f_txt = f"최근 {span_min}분 {int(round(recent_f_delta)):+,}억, 누적 {int(round(f_val)):+,}억"

    base_resp = {
        'active': False,
        'mode': 'none',
        'level': 'none',
        'badge': '',
        'show_rebuy_btn': False,
        'is_kr_market_hours': is_kr_open,
        'nq_rate': nq_rate,
        'delta_15m': delta_drop,
        'delta_15m_rise': delta_rise,
        'kospi_rate': k_rate,
        'kosdaq_rate': q_rate,
        'kospi_foreign': f_val,
        'kospi_foreign_recent': recent_f_delta,
        'title': '',
        'message': '',
    }
    if not (is_kr_open and nq_price > 0):
        return base_resp

    # 상승·횡보(-0.2% 이상) 중인 지수만 문구에 표기
    holding = []
    if k_rate >= -0.2:
        holding.append(f"코스피({k_rate:+.2f}%)")
    if q_rate >= -0.2:
        holding.append(f"코스닥({q_rate:+.2f}%)")
    kr_holding_up = bool(holding)
    # 조사: 마지막 지수가 코스닥(받침 ㄱ)이면 '은', 코스피면 '는'
    holding_txt = '·'.join(holding) + ('은' if holding and holding[-1].startswith('코스닥') else '는')

    # 재매수 판정용 (1번 블록에서도 참조)
    nq_up = nq_rate >= 0.5
    nq_rebound = delta_rise is not None and delta_rise >= 0.4

    # 1) 부분 매도 / 하락 역행 체크
    nq_drop_strong = (nq_rate <= -1.2) or (delta_drop is not None and delta_drop <= -0.6)
    nq_drop_warn = (nq_rate <= -0.7) or (delta_drop is not None and delta_drop <= -0.4)

    if nq_drop_strong or nq_drop_warn:
        delta_txt = f", 15분 고점 대비 {delta_drop:+.2f}%p" if (delta_drop is not None and delta_drop <= -0.4) else ""
        nq_txt = f"나스닥 선물({nq_rate:+.2f}%{delta_txt})"
        if foreign_selling:
            if kr_holding_up:
                msg = (
                    f"{holding_txt} 상승·횡보 중이나 {nq_txt} 하락과 "
                    f"코스피 외국인 순매도({f_txt})가 동반됐습니다. 대형주(삼전·하이닉스) 20~30% 부분 매도 후 리로드 시뮬을 검토하세요."
                )
            elif k_rate <= -3.5:
                msg = (
                    f"코스피({k_rate:+.2f}%)·{nq_txt} 동반 급락과 외국인 순매도({f_txt})가 이어지고 있습니다. "
                    f"이미 낙폭이 큰 구간이므로 바닥 추격 투매는 주의하고 손절선·비중 원칙에 따라 대응하세요."
                )
            else:
                msg = (
                    f"코스피({k_rate:+.2f}%) 하락과 함께 {nq_txt} 하락·코스피 외국인 순매도({f_txt})가 동반됐습니다. "
                    f"추가 하락 대비 대형주 20~30% 부분 매도 후 리로드 시뮬을 검토하세요."
                )
            base_resp.update({
                'active': True,
                'mode': 'sell_warn',
                'level': 'danger',
                'badge': '🔴 부분 매도 검토',
                'show_rebuy_btn': True,
                'title': '🔴 부분 매도 검토 (나스닥 하락 + 외인 순매도)',
                'message': msg,
            })
            return base_resp
        elif not (nq_rebound and foreign_buying):
            # 나스닥이 아직 -0.7% 이하라도 15분 저점 대비 반등 + 외인 순매수면 ⚠️를 건너뛰고 아래 🟢 재매수 판정으로 넘긴다
            # ⚠️ 경고는 코스피·코스닥 등락과 무관하게 표시 (2026-12-04 매니저님 지시). 지수 상태에 따라 문구만 분기
            if kr_holding_up:
                badge, title = '⚠️ 역행 주의', '⚠️ 나스닥 선물 하락 역행 주의 (외인 순매도 미확인)'
                head = f"{holding_txt} 상승·횡보 중이나 {nq_txt}이 하락 중입니다. "
            else:
                badge, title = '⚠️ 동반 하락 주의', '⚠️ 나스닥 선물·국내 지수 동반 하락 주의 (외인 순매도 미확인)'
                head = f"코스피({k_rate:+.2f}%)·코스닥({q_rate:+.2f}%)이 {nq_txt}과 함께 하락 중입니다. "
            base_resp.update({
                'active': True,
                'mode': 'sell_warn',
                'level': 'warn',
                'badge': badge,
                'show_rebuy_btn': False,
                'title': title,
                'message': head + f"코스피 외국인은 {f_txt} 상태로, 순매도 전환 여부를 확인하며 신규 매수는 보류하세요.",
            })
            return base_resp

    # 2) 재매수 / 반등 신호 체크 (코스피 등락 무관: 나스닥 상승·반등 + 코스피 외국인 순매수 동반 시)

    if (nq_up or nq_rebound) and foreign_buying:
        rise_txt = f", 15분 저점 대비 {delta_rise:+.2f}%p" if nq_rebound else ""
        nq_word = '상승' if nq_up else '반등'
        nq_txt = f"나스닥 선물({nq_rate:+.2f}%{rise_txt})"
        if k_rate >= 2.5:
            buy_msg = (
                f"코스피({k_rate:+.2f}%)·{nq_txt} 동반 강세와 외국인 순매수({f_txt})가 이어지고 있습니다. "
                f"이미 지수가 많이 오른 구간이므로 리로드 시뮬의 목표 단가 이하인지 확인 후 대응하세요."
            )
        else:
            buy_msg = (
                f"코스피({k_rate:+.2f}%) 구간에서 {nq_txt} {nq_word}과 "
                f"코스피 외국인 순매수({f_txt})가 동반됐습니다. 리로드 시뮬의 목표 단가 이하인지 확인 후 분할 리로드를 검토하세요."
            )
        base_resp.update({
            'active': True,
            'mode': 'rebuy_opp',
            'level': 'opportunity',
            'badge': '🟢 리로드 검토',
            'show_rebuy_btn': True,
            'title': f'🟢 리로드 검토 (나스닥 {nq_word} + 외인 순매수)',
            'message': buy_msg,
        })
        return base_resp

    return base_resp


_signal_record_last_check = {'ts': 0.0}


def _record_market_signal(db, alert, kospi_data):
    """[김정음/권보성] 장중 양방향 신호를 tr_market_signal_history에 기록한다.
    - 정규장(09:00~15:30) 중 신호(배지)가 바뀔 때만 1건 추가. 신호가 꺼지면 mode='none' 종료 행을 남긴다.
    - 신호 발생 30~40분 뒤 호출 시 kospi_rate_30m·nq_rate_30m, 15:30 이후 호출 시 kospi_rate_close를 채운다.
    - 호출은 signal_recorder.py(평일 08:58 crontab, 20초 간격)만 담당하므로 화면 열림 여부와 무관하게 기록된다."""
    now_ts = time.time()
    if now_ts - _signal_record_last_check['ts'] < 10:  # 워커당 10초에 1회만 DB 확인
        return
    _signal_record_last_check['ts'] = now_ts
    now_dt = datetime.now()
    if now_dt.weekday() >= 5:
        return
    hhmm = now_dt.hour * 100 + now_dt.minute
    today = now_dt.strftime('%Y-%m-%d')
    inv = kospi_data.get('investor') or {}
    bizdate = inv.get('bizdate')
    if bizdate and bizdate != now_dt.strftime('%Y%m%d'):
        return  # 휴장일(지난 영업일 데이터)에는 기록하지 않음
    k_rate = alert.get('kospi_rate')
    try:
        cur = db.cursor()
        if 900 <= hhmm <= 1530:
            cur.execute(
                "SELECT mode, badge FROM tr_market_signal_history WHERE signal_date = ? ORDER BY id DESC LIMIT 1",
                (today,))
            last = cur.fetchone()
            last_badge = (last['badge'] if last else None) or ''
            last_mode = (last['mode'] if last else None) or 'none'
            cur_badge = alert.get('badge') or ''
            cur_mode = alert.get('mode') or 'none'
            changed = (cur_badge != last_badge) and not (cur_mode == 'none' and last_mode == 'none')
            if changed:
                cur.execute(
                    "INSERT INTO tr_market_signal_history (signal_date, signal_time, mode, level, badge, kospi_price, kospi_rate, "
                    "kosdaq_rate, nq_rate, nq_drop_15m, nq_rise_15m, foreign_cum, foreign_recent, message, created_at) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (today, now_dt.strftime('%H:%M:%S'), cur_mode, alert.get('level') or 'none', cur_badge,
                     float(kospi_data.get('price') or 0), k_rate, alert.get('kosdaq_rate'), alert.get('nq_rate'),
                     alert.get('delta_15m'), alert.get('delta_15m_rise'), alert.get('kospi_foreign'),
                     alert.get('kospi_foreign_recent'), alert.get('message') or '',
                     now_dt.strftime('%Y-%m-%d %H:%M:%S')))
            # 30분 후 사후 값: 신호 발생 30~40분 뒤에 관측된 경우만 기록 (그 외 시각은 비워 둠)
            t_lo = (now_dt - timedelta(minutes=40)).strftime('%H:%M:%S')
            t_hi = (now_dt - timedelta(minutes=30)).strftime('%H:%M:%S')
            cur.execute(
                "UPDATE tr_market_signal_history SET kospi_rate_30m = ?, nq_rate_30m = ? "
                "WHERE signal_date = ? AND mode <> 'none' AND kospi_rate_30m IS NULL "
                "AND signal_time >= ? AND signal_time <= ?",
                (k_rate, alert.get('nq_rate'), today, t_lo, t_hi))
        elif hhmm > 1530:
            cur.execute(
                "UPDATE tr_market_signal_history SET kospi_rate_close = ? "
                "WHERE signal_date = ? AND mode <> 'none' AND kospi_rate_close IS NULL",
                (k_rate, today))
        db.commit()
    except Exception as e:
        print(f"[signal history] record failed: {e}")


def get_nasdaq_futures_index():
    """[김정음] 네이버 해외선물 API에서 CME 나스닥 100 선물(NQcv1) 실시간 시세 및 차트 정보를 조회합니다. (15초 캐시)"""
    now = time.time()
    cached = futures_index_cache.get('NQcv1')
    if cached and now - cached['ts'] < 15:
        return dict(cached['data'])

    default_charts = {
        'day': 'https://financial-vn.pstatic.net/chart/mobile/world/candle/day/NQcv1_end.png',
        'week': 'https://financial-vn.pstatic.net/chart/mobile/world/candle/week/NQcv1_end.png',
        'month': 'https://financial-vn.pstatic.net/chart/mobile/world/candle/month/NQcv1_end.png',
    }
    result = {
        'name': '나스닥 100 선물',
        'code': 'NQcv1',
        'is_futures': True,
        'price': 0.0,
        'change': 0.0,
        'rate': 0.0,
        'market_status': '',
        'open_price': 0.0,
        'high_price': 0.0,
        'low_price': 0.0,
        'chart_url': 'https://financial-vn.pstatic.net/chart/mobile/world/day/NQcv1_end.png',
        'charts': default_charts,
        'investor': None,
    }
    try:
        headers = {'User-Agent': 'Mozilla/5.0'}
        res = requests.get('https://api.stock.naver.com/futures/NQcv1/basic', headers=headers, timeout=5)
        if res.status_code == 200:
            d = res.json()
            def _f(v):
                try:
                    return float(str(v).replace(',', '').strip())
                except Exception:
                    return 0.0
            price = _f(d.get('closePriceRaw') or d.get('closePrice') or 0)
            change = _f(d.get('compareToPreviousClosePriceRaw') or d.get('compareToPreviousClosePrice') or 0)
            rate = _f(d.get('fluctuationsRatio') or 0)
            # compareToPreviousPrice.name == 'FALLING'일 때 부호 일관성 보정
            cmp_name = ((d.get('compareToPreviousPrice') or {}).get('name') or '').upper()
            if cmp_name == 'FALLING' and change > 0:
                change = -change
            if cmp_name == 'FALLING' and rate > 0:
                rate = -rate
            charts = d.get('imageCharts') or {}
            result.update({
                'price': price,
                'change': change,
                'rate': rate,
                'market_status': d.get('marketStatus') or '',
                'open_price': _f(d.get('openPriceRaw') or 0),
                'high_price': _f(d.get('highPriceRaw') or 0),
                'low_price': _f(d.get('lowPriceRaw') or 0),
                'chart_url': charts.get('day') or result['chart_url'],
                'charts': {
                    'day': charts.get('candleDay') or default_charts['day'],
                    'week': charts.get('candleWeek') or default_charts['week'],
                    'month': charts.get('candleMonth') or default_charts['month'],
                },
            })
            if price > 0:
                d_drop, d_rise = _record_and_calc_futures_delta(now, rate)
                result['delta_15m'] = d_drop
                result['delta_15m_rise'] = d_rise
                kr_intra = get_nasdaq_futures_kr_intraday()
                # 한국 정규장 진행 중이면 실시간 현재가를 최신 끝점으로 보정
                now_dt = datetime.now()
                hhmm = now_dt.hour * 100 + now_dt.minute
                if now_dt.weekday() < 5 and 900 <= hhmm <= 1530 and kr_intra.get('date') == now_dt.strftime('%Y-%m-%d'):
                    cur_m = (now_dt.hour * 60 + now_dt.minute) - 540
                    pts = list(kr_intra.get('points') or [])
                    if not pts or cur_m > pts[-1]['m']:
                        pts.append({'m': cur_m, 'p': round(price, 2), 't': now_dt.strftime('%H:%M')})
                    else:
                        pts[-1] = {'m': pts[-1]['m'], 'p': round(price, 2), 't': now_dt.strftime('%H:%M')}
                    kr_intra['points'] = pts
                result['kr_intraday'] = kr_intra
                futures_index_cache['NQcv1'] = {'data': dict(result), 'ts': now}
    except Exception as e:
        print(f"Error fetching Nasdaq futures NQcv1: {e}")
    return result


us_semi_quotes_cache = {}  # {'data': {...}, 'ts': float}


def get_us_semi_overnight_quotes():
    """[김정음] 23시간 미국 야간장/정규장 실시간 반도체 프록시(SOXX·NVDA·MU) 및 전일 필라델피아 반도체(.SOX) 조회 (20초 캐시)"""
    now = time.time()
    if us_semi_quotes_cache and now - us_semi_quotes_cache.get('ts', 0) < 20:
        return dict(us_semi_quotes_cache['data'])

    headers = {'User-Agent': 'Mozilla/5.0'}
    targets = [
        ('SOXX.O', 'SOXX', '반도체'),
        ('NVDA.O', 'NVDA', '엔비디아'),
        ('MU.O',   'MU',   '마이크론'),
    ]

    def _f(v):
        try:
            return float(str(v).replace(',', '').strip())
        except Exception:
            return 0.0

    def _fix_sign(val, cmp_obj):
        name = ((cmp_obj or {}).get('name') or '').upper()
        if name == 'FALLING' and val > 0:
            return -val
        return val

    def _fetch_stock(item):
        naver_sym, ticker, label = item
        try:
            r = requests.get(f'https://api.stock.naver.com/stock/{naver_sym}/basic', headers=headers, timeout=4)
            if r.status_code != 200:
                return None
            d = r.json()
            reg_price = _f(d.get('closePriceRaw') or d.get('closePrice'))
            reg_rate = _fix_sign(_f(d.get('fluctuationsRatioRaw') or d.get('fluctuationsRatio')), d.get('compareToPreviousPrice'))
            mkt_status = (d.get('marketStatus') or '').upper()
            ov = d.get('overMarketPriceInfo') or {}
            ov_status = (ov.get('overMarketStatus') or '').upper()
            ov_type = (ov.get('tradingSessionType') or '').upper()
            ov_price = _f(ov.get('overPriceRaw') or ov.get('overPrice'))
            ov_rate = _fix_sign(_f(ov.get('fluctuationsRatioRaw') or ov.get('fluctuationsRatio')), ov.get('compareToPreviousPrice'))

            if mkt_status == 'OPEN' and reg_price > 0:
                price, rate, session, is_live = reg_price, reg_rate, '본장', True
                traded_at = d.get('localTradedAt') or ''
            elif ov_status == 'OPEN' and ov_price > 0:
                session_map = {'OVERNIGHT': '야간', 'PRE_MARKET': '프리', 'AFTER_MARKET': '애프터'}
                price, rate, session, is_live = ov_price, ov_rate, session_map.get(ov_type, '시간외'), True
                traded_at = ov.get('localTradedAt') or ''
            else:
                price, rate, session, is_live = reg_price, reg_rate, '마감', False
                traded_at = d.get('localTradedAt') or ''

            return {
                'ticker': ticker,
                'label': label,
                'price': round(price, 2),
                'rate': round(rate, 2),
                'reg_price': round(reg_price, 2),
                'reg_rate': round(reg_rate, 2),
                'session': session,
                'is_live': is_live,
                'traded_at': traded_at,
            }
        except Exception as e:
            print(f"[us semi quote] {naver_sym} failed: {e}")
            return None

    def _fetch_sox():
        try:
            r = requests.get('https://api.stock.naver.com/index/.SOX/basic', headers=headers, timeout=4)
            if r.status_code != 200:
                return None
            d = r.json()
            price = _f(d.get('closePriceRaw') or d.get('closePrice'))
            rate = _fix_sign(_f(d.get('fluctuationsRatioRaw') or d.get('fluctuationsRatio')), d.get('compareToPreviousPrice'))
            return {'price': round(price, 2), 'rate': round(rate, 2), 'traded_at': d.get('localTradedAt') or ''}
        except Exception:
            return None

    items = []
    sox_info = None
    try:
        with ThreadPoolExecutor(max_workers=4) as ex:
            fut_stocks = [ex.submit(_fetch_stock, t) for t in targets]
            fut_sox = ex.submit(_fetch_sox)
            for f in fut_stocks:
                res = f.result()
                if res and res['price'] > 0:
                    items.append(res)
            sox_info = fut_sox.result()
    except Exception as e:
        print(f"[us semi quote] pool failed: {e}")

    data = {'items': items, 'sox': sox_info}
    if items:
        us_semi_quotes_cache['data'] = data
        us_semi_quotes_cache['ts'] = now
    return data


@app.route('/api/market/indices', methods=['GET'])
def get_market_indices_api():
    """[김정음] 주요 시장 지수(코스피, 코스닥, 나스닥 100 선물) 및 정규장 역행 급락 경고를 반환합니다."""
    indices = []
    for ticker in ['KOSPI', 'KOSDAQ']:
        data = get_market_index(ticker)
        data['investor'] = get_market_investor_trend(ticker)
        indices.append(data)
    nq = get_nasdaq_futures_index()
    nq['divergence_alert'] = _evaluate_nasdaq_divergence(indices[0], indices[1], nq)
    nq['us_semi_quotes'] = get_us_semi_overnight_quotes()
    indices.append(nq)
    return jsonify(indices)

@app.route('/api/my_stocks', methods=['GET'])
def get_my_stocks():
    try:
        db = get_db()
        cursor = db.cursor()
        cursor.execute("SELECT code, name, added_at, purchase_price, quantity, stop_loss_ratio, owner, target_buy_price FROM tr_my_stocks WHERE type = 'portfolio' ORDER BY added_at DESC")
        stocks = [dict(row) for row in cursor.fetchall()]
        return jsonify(stocks)
    except Exception as e:
        return jsonify({'error': str(e)}), 500

def get_daily_prices(code, pages=3):
    """[김선화] 네이버 모바일 API에서 일별 시세를 가져옵니다. (고가 정보 포함, 410 오류 방지)"""
    global daily_prices_cache
    cache_key = f"{code}_{pages}"
    entry = daily_prices_cache.get(cache_key)
    if entry and time.time() - entry['ts'] < 3600:
        return entry['data']

    headers = {'User-Agent': 'Mozilla/5.0'}
    prices = []
    try:
        for page in range(1, pages + 1):
            url = f"https://m.stock.naver.com/api/stock/{code}/price?pageSize=60&page={page}"
            res = requests.get(url, headers=headers, timeout=5)
            if res.status_code == 200:
                items = res.json()
                if not items:
                    break
                for it in items:
                    dt = it.get('localTradedAt')
                    close_str = it.get('closePrice', '0').replace(',', '')
                    high_str = it.get('highPrice', '0').replace(',', '')
                    if dt and close_str:
                        prices.append({
                            'date': dt,
                            'close': int(close_str),
                            'high': int(high_str) if high_str else int(close_str)
                        })
        if prices:
            daily_prices_cache[cache_key] = {'data': prices, 'ts': time.time()}
        return prices
    except Exception as e:
        print(f"[시세조회] {code} 일별 시세 수집 오류: {e}")
        return []

def parse_market_cap_to_억(text):
    """'435조 5,730억' → 4355730, '5,230억' → 5230"""
    text = text.replace(',', '').strip()
    total = 0
    m = re.search(r'(\d+)조', text)
    if m:
        total += int(m.group(1)) * 10000
    m = re.search(r'(\d+)억', text)
    if m:
        total += int(m.group(1))
    return total

def get_stock_market_cap_억(code):
    """[김정음] 종목 시가총액(억원) 반환. 24시간 캐시 (Polling API 및 Mobile Integration 연동)."""
    global market_cap_cache
    now = time.time()
    if code in market_cap_cache and now - market_cap_cache[code]['ts'] < 86400:
        return market_cap_cache[code]['cap_억']
    try:
        url = f"https://polling.finance.naver.com/api/realtime/domestic/stock/{code}"
        headers = {'User-Agent': 'Mozilla/5.0'}
        res = requests.get(url, headers=headers, timeout=5)
        if res.status_code == 200:
            data = res.json()
            datas = data.get('datas', [])
            if datas:
                val_raw = datas[0].get('marketValueFullRaw')
                if val_raw:
                    cap = int(val_raw) // 100_000_000
                    if cap > 0:
                        market_cap_cache[code] = {'cap_억': cap, 'ts': now}
                        return cap
    except Exception:
        pass
    
    # Fallback to mobile integration API
    try:
        url = f"https://m.stock.naver.com/api/stock/{code}/integration"
        headers = {'User-Agent': 'Mozilla/5.0'}
        res = requests.get(url, headers=headers, timeout=5)
        if res.status_code == 200:
            data = res.json()
            for item in data.get('totalInfos', []):
                if item.get('code') == 'marketValue':
                    cap = parse_market_cap_to_억(item.get('value', ''))
                    if cap > 0:
                        market_cap_cache[code] = {'cap_억': cap, 'ts': now}
                        return cap
    except Exception:
        pass
    return 0

def get_market_total_cap_억(market='KOSPI'):
    """[김선화] 시장(KOSPI/KOSDAQ) 전체 시가총액(억원) 반환. 전 종목 합산, 24시간 캐시."""
    now = time.time()
    cached = market_total_cap_cache.get(market)
    if cached and now - cached['ts'] < 86400 and cached['cap_억'] > 0:
        return cached['cap_억']
    try:
        total = 0
        for page in range(1, 41):
            url = f"https://m.stock.naver.com/api/stocks/marketValue/{market}?page={page}&pageSize=100"
            res = requests.get(url, headers={'User-Agent': 'Mozilla/5.0'}, timeout=8)
            if res.status_code != 200:
                break
            stocks = res.json().get('stocks', [])
            if not stocks:
                break
            total += sum(int(s.get('marketValueRaw') or 0) for s in stocks)
        cap = total // 100_000_000
        if cap > 0:
            market_total_cap_cache[market] = {'cap_억': cap, 'ts': now}
            return cap
    except Exception as e:
        print(f"[손절] {market} 전체 시총 조회 실패: {e}")
    return cached['cap_억'] if cached else 0

def get_kospi_total_cap_억():
    return get_market_total_cap_억('KOSPI')

def get_stock_market(code):
    """[김선화] 종목이 상장된 시장('KOSPI' 또는 'KOSDAQ')을 반환. 확인 실패 시 'KOSPI'."""
    if code in stock_market_cache:
        return stock_market_cache[code]
    try:
        url = f"https://polling.finance.naver.com/api/realtime/domestic/stock/{code}"
        res = requests.get(url, headers={'User-Agent': 'Mozilla/5.0'}, timeout=5)
        if res.status_code == 200:
            datas = res.json().get('datas', [])
            if datas:
                name = (datas[0].get('stockExchangeType') or {}).get('name', '')
                if name in ('KOSPI', 'KOSDAQ'):
                    stock_market_cache[code] = name
                    return name
    except Exception as e:
        print(f"[손절] {code} 소속 시장 조회 실패: {e}")
    return 'KOSPI'

def get_kospi_weight(code):
    """종목의 소속 시장 내 시총 비중(0.0~1.0) 반환."""
    stock_cap = get_stock_market_cap_억(code)
    total_cap = get_market_total_cap_억(get_stock_market(code))
    if stock_cap > 0 and total_cap > 0:
        return min(stock_cap / total_cap, 0.95)
    return 0.0

def market_return_since(market_data, base_date, current_index=None):
    """[김선화] base_date 종가 대비 현재 지수의 등락률. 데이터가 없으면 None.
    base_date 이전 데이터가 없으면 확보된 가장 오래된 값을 기준으로 삼는다."""
    if not market_data:
        return None
    cur = current_index if current_index else market_data[0]['index']
    base = next((k['index'] for k in market_data if k['date'] <= base_date), market_data[-1]['index'])
    if not base or not cur:
        return None
    return (cur - base) / base

def evaluate_stop_loss(base_price, current_price, sl_ratio, market_ret, weight):
    """[김선화] 시장 연동 손절 판정 (기준가 대비).

    상대 하락 = 종목 등락률 - 시장 등락률(종목 자신을 제외한 시장).
    대형주는 종목이 지수를 직접 움직이므로 시장 등락률에서 자기 기여분을 제거한다:
        시장(자기제외) = (시장 - 비중 × 종목) / (1 - 비중)
        상대 하락 = 종목 - 시장(자기제외) = (종목 - 시장) / (1 - 비중)
    손절 조건: 상대 하락 <= -손절비율  ⇔  종목 등락률 <= 시장 등락률 - 손절비율 × (1 - 비중)
    시장 데이터가 없으면 시장 등락률 0으로 간주(단순 하락률 판정).
    """
    if base_price <= 0 or current_price <= 0:
        return None
    m = market_ret or 0.0
    w = min(max(weight or 0.0, 0.0), 0.95)
    stock_ret = (current_price - base_price) / base_price
    relative = (stock_ret - m) / (1 - w)
    threshold = m - sl_ratio * (1 - w)          # 손절 발동 종목 등락률
    return {
        'stock_ret': stock_ret,
        'market_ret': m,
        'relative': relative,
        'threshold_ret': threshold,
        'trigger_price': round(base_price * (1 + threshold)),
        'is_stop': stock_ret <= threshold,
    }

def _reload_holding_high_cache_if_needed():
    """[김정음] 멀티 워커 환경에서 다른 워커가 갱신한 holding_high_cache.json을 자동 동기화"""
    global holding_high_cache, _holding_high_cache_mtime
    try:
        if os.path.exists(holding_high_cache_file):
            mt = os.path.getmtime(holding_high_cache_file)
            if mt > _holding_high_cache_mtime:
                with open(holding_high_cache_file, 'r', encoding='utf-8') as f:
                    holding_high_cache = json.load(f)
                _holding_high_cache_mtime = mt
    except Exception as e:
        print(f"[손절] holding_high_cache 리로드 실패: {e}")

def save_holding_high_cache():
    global _holding_high_cache_mtime
    try:
        tmp_path = f"{holding_high_cache_file}.{os.getpid()}.tmp"
        with open(tmp_path, 'w', encoding='utf-8') as f:
            json.dump(holding_high_cache, f, ensure_ascii=False, indent=2)
        os.replace(tmp_path, holding_high_cache_file)
        _holding_high_cache_mtime = os.path.getmtime(holding_high_cache_file)
    except Exception as e:
        print(f"[손절] holding_high_cache 저장 실패: {e}")

def clear_holding_high(code):
    """[김선화] 전량 매도·삭제 시 최고가 캐시 정리"""
    _reload_holding_high_cache_if_needed()
    if code in holding_high_cache:
        holding_high_cache.pop(code, None)
        save_holding_high_cache()

def adjust_holding_high_on_buy(code, old_qty, old_avg_price, buy_qty, buy_price, added_at=''):
    """[김선화/김도희] 리로드·추가매수 시 수량 가중평균으로 기준 최고가(holding_high)와 기준 시장지수(high_kospi) 보정.
    - 소량 추가매수: 기존 고점 대부분 유지(물타기 손절 무력화 방지)
    - 대량 리로드: 신규 진입 비중만큼 기준가·지수를 현실화(리로드 직후 손절 오경보 방지)
    - 전량 신규/재진입(old_qty<=0): 새 매수가·현재 지수로 초기화"""
    if not code or buy_qty <= 0 or buy_price <= 0:
        return
    try:
        _reload_holding_high_cache_if_needed()
        today_str = datetime.now().strftime('%Y-%m-%d')
        stock_market = get_stock_market(code)
        m_data = get_market_daily(stock_market, pages=2)
        cur_idx = m_data[0]['index'] if m_data else 0.0

        if old_qty <= 0:
            holding_high_cache[code] = {
                'high': round(buy_price),
                'high_date': today_str,
                'high_kospi': cur_idx,
                'date': today_str,
                'weighted': False,
            }
            save_holding_high_cache()
            return

        cached = holding_high_cache.get(code)
        if not cached or (cached.get('high') or 0) <= 0:
            cached = get_holding_high(code, added_at, buy_price, old_avg_price, m_data)

        old_high = float(cached.get('high') or old_avg_price or buy_price)
        old_kospi = float(cached.get('high_kospi') or 0)
        if old_kospi <= 0 and cached.get('high_date'):
            old_kospi = get_market_index_at_date(stock_market, cached.get('high_date'), m_data)

        total_qty = old_qty + buy_qty
        new_high = round((old_high * old_qty + buy_price * buy_qty) / total_qty)
        if old_kospi > 0 and cur_idx > 0:
            new_kospi = round((old_kospi * old_qty + cur_idx * buy_qty) / total_qty, 2)
        else:
            new_kospi = cur_idx or old_kospi

        holding_high_cache[code] = {
            'high': new_high,
            'high_date': today_str,
            'high_kospi': new_kospi,
            'date': today_str,
            'weighted': True,
        }
        save_holding_high_cache()
    except Exception as e:
        print(f"[손절] {code} 매수 시 최고가 가중 보정 실패: {e}")

def get_market_index_at_date(market, target_date, market_data=None):
    """[김선화] 특정 일자(target_date) 또는 그 직전 거래일의 시장 지수를 반환합니다."""
    if not target_date:
        return 0.0
    data = market_data if market_data else get_market_daily(market, pages=5)
    if not data:
        return 0.0
    t_date = target_date[:10]
    for item in data:
        if item['date'] <= t_date:
            return item['index']
    return data[-1]['index'] if data else 0.0

def get_holding_high(code, added_at, current_price, purchase_price, kospi_data=None):
    """[김선화] 보유 시점(added_at) 이후의 최고 종가와 해당 시점 시장 지수(KOSPI/KOSDAQ)를 계산하거나 캐시에서 가져옵니다."""
    global holding_high_cache
    _reload_holding_high_cache_if_needed()

    today_str = datetime.now().strftime('%Y-%m-%d')
    stock_market = get_stock_market(code)
    m_data = kospi_data if kospi_data else get_market_daily(stock_market, pages=5)
    kospi_current = m_data[0]['index'] if m_data else 0.0

    # 1. 오늘 이미 캐시가 최신화되어 있고 high_kospi가 정상(>0)인 경우 반환
    if code in holding_high_cache:
        cached = holding_high_cache[code]
        if cached.get('date') == today_str and cached.get('high_kospi', 0) > 0 and cached.get('high', 0) >= current_price:
            return cached

    # 2. 기존 캐시가 있는 경우: 최고가 갱신 검사 및 high_kospi 누락 보정
    if code in holding_high_cache:
        cached = holding_high_cache[code]
        max_price = cached.get('high', 0)
        max_date = cached.get('high_date', '')
        high_kospi = cached.get('high_kospi', 0)
        is_weighted = bool(cached.get('weighted', False))

        if current_price > max_price:
            max_price = current_price
            max_date = today_str
            high_kospi = kospi_current
            is_weighted = False
        elif high_kospi <= 0 and max_date:
            high_kospi = get_market_index_at_date(stock_market, max_date, m_data)

        holding_high_cache[code] = {
            'high': max_price,
            'high_date': max_date,
            'high_kospi': high_kospi,
            'date': today_str,
            'weighted': is_weighted,
        }
        save_holding_high_cache()
        return holding_high_cache[code]

    # 3. 오늘 등록된 종목인 경우: 네트워크 요청 없이 바로 캐시 생성
    added_date = (added_at or '')[:10]
    if not added_date or added_date >= today_str:
        holding_high_cache[code] = {
            'high': max(purchase_price, current_price),
            'high_date': today_str,
            'high_kospi': kospi_current,
            'date': today_str
        }
        save_holding_high_cache()
        return holding_high_cache[code]

    # 4. 과거에 등록되었으나 캐시가 아예 없는 경우: 일별 시세 조회 (모바일 API 4페이지 = 240거래일)
    daily_prices = get_daily_prices(code, pages=4)
    relevant = [(p['close'], p['date']) for p in daily_prices if added_date <= p['date'] <= today_str]

    if relevant:
        max_close, max_date = max(relevant, key=lambda x: x[0])
    else:
        max_close, max_date = 0, added_date

    # 취득가가 실제 최고가인 경우 → 기준 날짜는 매수일
    if purchase_price >= max_close:
        max_price = purchase_price
        max_date = added_date
    else:
        max_price = max_close

    high_kospi = get_market_index_at_date(stock_market, max_date, m_data)

    holding_high_cache[code] = {
        'high': max(max_price, current_price),
        'high_date': today_str if current_price > max_price else max_date,
        'high_kospi': kospi_current if current_price > max_price else high_kospi,
        'date': today_str
    }
    save_holding_high_cache()
    return holding_high_cache[code]

def get_market_daily(market='KOSPI', pages=5):
    """[김선화] 네이버 모바일 API에서 시장(KOSPI/KOSDAQ) 지수 일별 시세를 가져옵니다. (최신순, 410 오류 방지)"""
    cached = market_daily_cache.get(market)
    if cached and time.time() - cached['ts'] < 1800 and cached['data']:
        return cached['data']

    headers = {'User-Agent': 'Mozilla/5.0'}
    data = []
    try:
        for page in range(1, pages + 1):
            url = f"https://m.stock.naver.com/api/index/{market}/price?pageSize=60&page={page}"
            res = requests.get(url, headers=headers, timeout=5)
            if res.status_code == 200:
                items = res.json()
                if not items:
                    break
                for it in items:
                    dt = it.get('localTradedAt')
                    idx_str = it.get('closePrice', '0').replace(',', '')
                    if dt and idx_str:
                        data.append({'date': dt, 'index': float(idx_str)})
        if data:
            market_daily_cache[market] = {'data': data, 'ts': time.time()}
        else:
            print(f"[손절] {market} 지수 일별 시세가 비어 있습니다. 시장 연동 없이 단순 하락률로 판정됩니다.")
        return data
    except Exception as e:
        print(f"[손절] {market} 지수 일별 시세 수집 실패: {e}")
        return cached['data'] if cached else []

def get_kospi_daily(pages=5):
    return get_market_daily('KOSPI', pages)

def calculate_stop_loss_status(stock, current_price, daily_prices, market_data, market_current=None):
    """[김선화] 시장 연동 손절 진단. 취득가 기준과 보유 기간 최고가 기준 모두
    종목이 속한 시장(KOSPI/KOSDAQ)의 등락과 대형주 비중을 반영해 판정한다."""
    sl_ratio = (stock.get('stop_loss_ratio', 0) or 0) / 100
    if sl_ratio <= 0 or current_price <= 0:
        return {'signal': 'KEEP', 'reasons': []}

    purchase_price = stock.get('purchase_price', 0) or 0
    added_at = (stock.get('added_at') or '')[:10]  # YYYY-MM-DD
    market = get_stock_market(stock['code'])
    weight = get_kospi_weight(stock['code'])
    mname = '코스피' if market == 'KOSPI' else '코스닥'
    sl_pct = stock.get('stop_loss_ratio')

    def describe(label, base_price, ev):
        w_txt = f", 비중 {round(weight*100,1)}% 보정" if weight >= 0.01 else ""
        return (f"{label}({base_price:,}원) 대비 {round(ev['stock_ret']*100,1)}% 하락 / "
                f"{mname} {round(ev['market_ret']*100,1):+}%{w_txt} → 상대 {round(ev['relative']*100,1)}% "
                f"(손절 {sl_pct}%, 발동가 {ev['trigger_price']:,}원 이하)")

    signals = []

    # [김선화] 최고가를 경신했던 종목(holding_high > purchase_price)은 트레일링 스탑 기준만 평가하고,
    # 그렇지 않은 종목은 취득가 기준을 평가하여 화면 표기 손절선과 1:1 일치 보장
    high_info = get_holding_high(stock['code'], stock.get('added_at', ''), current_price, purchase_price, market_data)
    if high_info and (high_info.get('high', 0) > purchase_price or high_info.get('weighted')):
        max_price = high_info['high']
        high_kospi = high_info.get('high_kospi', 0)
        cur_idx = market_current if market_current else (market_data[0]['index'] if market_data else 0)
        if high_kospi > 0 and cur_idx > 0:
            m_ret = (cur_idx - high_kospi) / high_kospi
        else:
            m_ret = market_return_since(market_data, high_info.get('high_date') or added_at, cur_idx)
        ev = evaluate_stop_loss(max_price, current_price, sl_ratio, m_ret, weight)
        if ev and ev['is_stop']:
            signals.append(describe("최근 최고가", max_price, ev))
    elif purchase_price > 0:
        m_ret = market_return_since(market_data, added_at, market_current)
        ev = evaluate_stop_loss(purchase_price, current_price, sl_ratio, m_ret, weight)
        if ev and ev['is_stop']:
            signals.append(describe("취득가", purchase_price, ev))

    if signals:
        return {'signal': 'SELL', 'reasons': signals}
    return {'signal': 'KEEP', 'reasons': []}

@app.route('/api/my_stocks/status', methods=['GET'])
def get_my_stocks_status():
    try:
        db = get_db()
        cursor = db.cursor()
        audit_data = load_financial_health()
        
        # 보유 종목 + 관심 종목 통합 조회
        cursor.execute("SELECT code, name, purchase_price, quantity, stop_loss_ratio, added_at, type, target_buy_price, today_buy_date, today_buy_qty, today_buy_price FROM tr_my_stocks")
        all_rows = [dict(row) for row in cursor.fetchall()]
        portfolio_stocks = [s for s in all_rows if s.get('type') == 'portfolio']
        watchlist_stocks = [s for s in all_rows if s.get('type') == 'watchlist']
        stocks = portfolio_stocks + watchlist_stocks
        
        # 상세 데이터 수집 (병렬 처리)
        with ThreadPoolExecutor(max_workers=10) as executor:
            details = list(executor.map(lambda s: get_portfolio_details(s['code']), stocks))
        
        # 코스피 지수 데이터 가져오기 (상대 매도 포인트 계산용, 모바일 API 5페이지 = 300거래일)
        market_daily = {m: get_market_daily(m, pages=5) for m in ('KOSPI', 'KOSDAQ')}

        results = []
        for i, stock in enumerate(stocks):
            detail = details[i] if details[i] else {}
            price = detail.get('current_price', 0)
            purchase_price = stock.get('purchase_price') or 0
            qty = stock.get('quantity') or 0
            profit = (price - purchase_price) * qty if purchase_price > 0 else 0
            profit_rate = ((price - purchase_price) / purchase_price * 100) if purchase_price > 0 else 0
            
            # [김선화/김정음] 당일 손익 정밀 계산 (신규 매수·당일 리로드/추가매수 수량은 실제 매수가 대비, 기존 수량은 전일종가 대비)
            today_str = datetime.now().strftime('%Y-%m-%d')
            prev_price = detail.get('prev_price', 0)
            pnl_info = calc_stock_daily_pnl(stock, price, prev_price, today_str=today_str)
            change = pnl_info['market_change']
            change_rate = pnl_info['market_change_rate']
            
            # 손절 상태 진단 (보유 종목만)
            sl_diagnosis = {'signal': 'KEEP', 'reasons': []}
            if stock['type'] == 'portfolio':
                daily_prices = get_daily_prices(stock['code'], pages=3)
                sl_diagnosis = calculate_stop_loss_status(stock, price, daily_prices, market_daily.get(get_stock_market(stock['code']), []))

            results.append({
                'code': stock['code'],
                'name': stock['name'],
                'type': stock['type'],
                'current_price': price,
                'purchase_price': purchase_price,
                'quantity': qty,
                'stop_loss_ratio': stock.get('stop_loss_ratio', 0),
                'target_buy_price': stock.get('target_buy_price') or 0,
                'sl_diagnosis': sl_diagnosis, # 손절 진단 추가
                'profit': profit,
                'profit_rate': round(profit_rate, 2),
                'change': change,
                'change_rate': round(change_rate, 2),
                'today_profit': pnl_info['today_profit'],
                'today_profit_rate': pnl_info['today_profit_rate'],
                'market_cap': detail.get('market_cap', 'N/A'),
                'opinion': detail.get('opinion', 'N/A'),
                'target_price': detail.get('target_price', 0),
                'high_52w': detail.get('high_52w', 0),
                'low_52w': detail.get('low_52w', 0),
                'per': detail.get('per', 0),
                'pbr': detail.get('pbr', 0),
                'eps': detail.get('eps', 0),
                'bps': detail.get('bps', 0),
                'sector_per': detail.get('sector_per', 0),
                'dividend_yield': detail.get('dividend_yield', 0),
                'revenue_growth': detail.get('revenue_growth', 'N/A'),
                'profit_growth': detail.get('profit_growth', 'N/A'),
                'roe': detail.get('roe', 0),
                'debt_ratio': detail.get('debt_ratio', 0),
                'revenue': detail.get('revenue', 'N/A'),
                'operating_profit': detail.get('operating_profit', 'N/A'),
                'net_profit': detail.get('net_profit', 'N/A'),
                'foreign_net_buy': detail.get('foreign_net_buy', 0),
                'inst_net_buy': detail.get('inst_net_buy', 0),
                'foreign_5d_net': detail.get('foreign_5d_net', 0),
                'foreign_20d_net': detail.get('foreign_20d_net', 0),
                'inst_5d_net': detail.get('inst_5d_net', 0),
                'inst_20d_net': detail.get('inst_20d_net', 0),
                'foreign_ownership_ratio': detail.get('foreign_ownership_ratio', 0),
                'rsi_pos': detail.get('rsi', 0),
                'news': detail.get('news', []),
                'ma5': detail.get('ma5', 0),
                'ma20': detail.get('ma20', 0),
                'ma5_diff': detail.get('ma5_diff', 0),
                'audit_opinion_team': audit_data.get(stock['code'], {}).get('audit', 'N/A'),
                'internal_control_team': audit_data.get(stock['code'], {}).get('internal', 'N/A'),
                'roe_team': audit_data.get(stock['code'], {}).get('roe', 0),
                'debt_ratio_team': audit_data.get(stock['code'], {}).get('debt_ratio', 0),
                'ma20_diff': detail.get('ma20_diff', 0),
                'owner': stock.get('owner', '나')
            })
            
        return jsonify(results)
    except Exception as e:
        return jsonify({'error': str(e)}), 500

def calc_stock_daily_pnl(stock, current_price, prev_close, market_change=None, market_change_rate=None, today_str=None):
    """[김정음/권보성] 당일 보유 손익 정밀 계산 공통 헬퍼.
    - 기존 보유 수량(prev_qty): 전일 종가 대비 (current_price - prev_close)
    - 당일 신규 매수·리로드·추가매수 수량(today_buy_qty): 실제 당일 매수가 대비 (current_price - today_buy_price)
    - 종목 시장 등락(market_change / market_change_rate)과 내 당일 손익(today_profit / today_profit_rate)을 명확히 분리한다."""
    if today_str is None:
        today_str = datetime.now().strftime('%Y-%m-%d')
    current_price = float(current_price or 0)
    prev_close = float(prev_close or 0)
    qty = int(stock.get('quantity') or 0)
    purchase_price = float(stock.get('purchase_price') or 0)

    m_chg = (current_price - prev_close) if (market_change is None and prev_close > 0) else float(market_change or 0)
    m_rate = round((m_chg / prev_close * 100), 2) if (market_change_rate is None and prev_close > 0) else round(float(market_change_rate or 0), 2)

    if stock.get('type', 'portfolio') != 'portfolio' or qty <= 0 or current_price <= 0:
        return {
            'today_profit': 0, 'today_profit_rate': m_rate,
            'market_change': round(m_chg), 'market_change_rate': m_rate,
            'prev_qty': 0, 'prev_pnl': 0,
            'today_buy_qty': 0, 'today_buy_price': 0, 'today_buy_pnl': 0,
        }

    tb_date = str(stock.get('today_buy_date') or '')[:10]
    tb_qty_raw = int(stock.get('today_buy_qty') or 0)
    tb_price_raw = float(stock.get('today_buy_price') or 0)
    added_date = str(stock.get('added_at') or '')[:10]

    if tb_date == today_str and tb_qty_raw > 0 and tb_price_raw > 0:
        tb_qty = min(tb_qty_raw, qty)
        tb_price = tb_price_raw
    elif added_date == today_str and purchase_price > 0:
        tb_qty = qty
        tb_price = purchase_price
    else:
        tb_qty = 0
        tb_price = 0.0

    prev_qty = qty - tb_qty
    prev_pnl = m_chg * prev_qty
    tb_pnl = (current_price - tb_price) * tb_qty if tb_qty > 0 else 0.0
    today_profit = round(prev_pnl + tb_pnl)

    if tb_qty > 0:
        denom = prev_close * prev_qty + tb_price * tb_qty
        today_profit_rate = round((today_profit / denom) * 100, 2) if denom > 0 else m_rate
    else:
        today_profit_rate = m_rate

    return {
        'today_profit': today_profit,
        'today_profit_rate': today_profit_rate,
        'market_change': round(m_chg),
        'market_change_rate': m_rate,
        'prev_qty': prev_qty,
        'prev_pnl': round(prev_pnl),
        'today_buy_qty': tb_qty,
        'today_buy_price': round(tb_price),
        'today_buy_pnl': round(tb_pnl),
    }


def _upsert_portfolio_buy(cursor, code, name, price, qty, owner='나', stop_loss_ratio=0, target_buy_price=0):
    """[김정음] 포트폴리오 매수 반영 공통 헬퍼.
    이미 보유 중(type='portfolio', 수량>0)이면 가중평균 평단으로 수량을 합산하고(추가 매수/리로드),
    당일 매수 수량·매수가(today_buy_*)도 함께 기록해 당일 손익 왜곡을 방지한다. 반환: (merged, new_qty, new_avg)"""
    price = round(float(price or 0))
    qty = int(qty or 0)
    today_str = datetime.now().strftime('%Y-%m-%d')
    cursor.execute("SELECT added_at, purchase_price, quantity, type, stop_loss_ratio, owner, target_buy_price, today_buy_date, today_buy_qty, today_buy_price FROM tr_my_stocks WHERE code = ?", (code,))
    row = cursor.fetchone()
    existing = dict(row) if row else None

    if existing and existing.get('type') == 'portfolio' and (existing.get('quantity') or 0) > 0 and qty > 0:
        old_qty = int(existing['quantity'] or 0)
        old_price = float(existing['purchase_price'] or 0)
        new_qty = old_qty + qty
        new_avg = round((old_price * old_qty + price * qty) / new_qty)
        if str(existing.get('today_buy_date') or '')[:10] == today_str and int(existing.get('today_buy_qty') or 0) > 0:
            old_tb_q = int(existing['today_buy_qty'])
            old_tb_p = float(existing.get('today_buy_price') or 0)
            new_tb_qty = old_tb_q + qty
            new_tb_price = round((old_tb_p * old_tb_q + price * qty) / new_tb_qty)
        else:
            new_tb_qty = qty
            new_tb_price = price
        # 손절비율·목표가는 새 값이 있을 때만 갱신, 소유자·최초 편입일(added_at)은 유지
        new_sl = stop_loss_ratio if stop_loss_ratio else (existing.get('stop_loss_ratio') or 0)
        new_tbp = target_buy_price if target_buy_price else (existing.get('target_buy_price') or 0)
        cursor.execute(
            "UPDATE tr_my_stocks SET name = ?, purchase_price = ?, quantity = ?, stop_loss_ratio = ?, target_buy_price = ?, today_buy_date = ?, today_buy_qty = ?, today_buy_price = ? WHERE code = ?",
            (name or code, new_avg, new_qty, new_sl, new_tbp, today_str, new_tb_qty, new_tb_price, code))
        adjust_holding_high_on_buy(code, old_qty, old_price, qty, price, added_at=str(existing.get('added_at') or ''))
        return True, new_qty, new_avg

    _sql = ("""
        INSERT INTO tr_my_stocks (code, name, added_at, purchase_price, quantity, stop_loss_ratio, owner, type, target_buy_price, today_buy_date, today_buy_qty, today_buy_price)
        VALUES (?, ?, ?, ?, ?, ?, ?, 'portfolio', ?, ?, ?, ?)
        ON CONFLICT (code) DO UPDATE SET
            name=EXCLUDED.name, added_at=EXCLUDED.added_at,
            purchase_price=EXCLUDED.purchase_price, quantity=EXCLUDED.quantity,
            stop_loss_ratio=EXCLUDED.stop_loss_ratio, owner=EXCLUDED.owner,
            type='portfolio', target_buy_price=EXCLUDED.target_buy_price,
            today_buy_date=EXCLUDED.today_buy_date, today_buy_qty=EXCLUDED.today_buy_qty,
            today_buy_price=EXCLUDED.today_buy_price
    """ if _IS_POSTGRES else """
        INSERT INTO tr_my_stocks (code, name, added_at, purchase_price, quantity, stop_loss_ratio, owner, type, target_buy_price, today_buy_date, today_buy_qty, today_buy_price)
        VALUES (?, ?, ?, ?, ?, ?, ?, 'portfolio', ?, ?, ?, ?)
        ON DUPLICATE KEY UPDATE
            name=VALUES(name), added_at=VALUES(added_at),
            purchase_price=VALUES(purchase_price), quantity=VALUES(quantity),
            stop_loss_ratio=VALUES(stop_loss_ratio), owner=VALUES(owner),
            type='portfolio', target_buy_price=VALUES(target_buy_price),
            today_buy_date=VALUES(today_buy_date), today_buy_qty=VALUES(today_buy_qty),
            today_buy_price=VALUES(today_buy_price)
    """)
    cursor.execute(_sql, (code, name, datetime.now().isoformat(), price, qty, stop_loss_ratio, owner, target_buy_price, today_str, qty, price))
    adjust_holding_high_on_buy(code, 0, 0, qty, price)
    return False, qty, price

@app.route('/api/my_stocks', methods=['POST'])
def add_my_stock():
    data = request.get_json() or {}
    code = data.get('code')
    name = data.get('name', '')
    purchase_price = data.get('purchase_price', 0)
    quantity = data.get('quantity', 0)
    stop_loss_ratio = data.get('stop_loss_ratio', 0)
    owner = data.get('owner', '나')
    target_buy_price = data.get('target_buy_price', 0)
    if not code:
        return jsonify({'success': False, 'message': '종목 코드가 필요합니다.'}), 400
    try:
        db = get_db()
        cursor = db.cursor()
        merged, new_qty, new_avg = _upsert_portfolio_buy(
            cursor, code, name, purchase_price, quantity, owner, stop_loss_ratio, target_buy_price)
        db.commit()
        msg = (f"기존 보유분과 합산되었습니다: {new_qty:,}주 / 평단 {new_avg:,.0f}원" if merged
               else '종목이 추가되었습니다.')
        return jsonify({'success': True, 'merged': merged, 'quantity': new_qty, 'purchase_price': new_avg, 'message': msg})
    except Exception as e:
        return jsonify({'success': False, 'message': str(e)}), 500

@app.route('/api/my_stocks/rebuy_sim', methods=['GET'])
def get_rebuy_simulation():
    """[김도희] 매도 자금 재매수 시뮬레이션.
    재매수 대기(open) 매도 건을 종목별로 합산하여, 회수금으로 현재가에 몇 주를 다시 살 수 있는지 산출.
    query: sell_cost_rate(매도 시 세금+수수료 %, 기본 0), buy_fee_rate(매수 수수료 %, 기본 0)"""
    try:
        sell_cost_rate = max(float(request.args.get('sell_cost_rate', 0) or 0), 0)
        buy_fee_rate = max(float(request.args.get('buy_fee_rate', 0) or 0), 0)
        db = get_db()
        cursor = db.cursor()
        cursor.execute("""
            SELECT id, code, name, owner, sell_price, sell_qty, purchase_price, profit, sell_date,
                   COALESCE(rebuy_bought_qty, 0) AS rebuy_bought_qty,
                   COALESCE(rebuy_used_amount, 0) AS rebuy_used_amount
            FROM tr_sell_history
            WHERE rebuy_status IS NULL OR rebuy_status = 'open'
            ORDER BY sell_date ASC, id ASC
        """)
        groups = {}
        for r in cursor.fetchall():
            r = dict(r)
            g = groups.setdefault(r['code'], {
                'code': r['code'], 'name': r['name'], 'owner': r.get('owner') or '나',
                'sell_ids': [], 'sell_count': 0, 'sold_qty': 0, 'gross_proceeds': 0.0,
                'reloaded_qty': 0, 'reloaded_amount': 0.0,
                'realized_profit': 0.0, 'first_sell_date': r['sell_date'], 'last_sell_date': r['sell_date'],
            })
            g['sell_ids'].append(r['id'])
            g['sell_count'] += 1
            g['sold_qty'] += int(r['sell_qty'] or 0)
            g['gross_proceeds'] += float(r['sell_price'] or 0) * int(r['sell_qty'] or 0)
            g['reloaded_qty'] += int(r.get('rebuy_bought_qty') or 0)
            g['reloaded_amount'] += float(r.get('rebuy_used_amount') or 0)
            g['realized_profit'] += float(r['profit'] or 0)
            g['last_sell_date'] = r['sell_date']

        # 현재 보유 현황 (부분 매도 종목은 잔여 보유분과 합산 시 평단 미리보기 제공)
        cursor.execute("SELECT code, purchase_price, quantity FROM tr_my_stocks WHERE type = 'portfolio'")
        holdings = {row['code']: dict(row) for row in cursor.fetchall()}

        codes = list(groups.keys())
        prices = {}
        if codes:
            with ThreadPoolExecutor(max_workers=min(8, len(codes))) as ex:
                for code, price in zip(codes, ex.map(get_current_price_naver, codes)):
                    prices[code] = price

        items = []
        for code, g in groups.items():
            sold_qty = g['sold_qty']
            gross = g['gross_proceeds']
            net = gross * (1 - sell_cost_rate / 100.0)
            reloaded_qty = int(g['reloaded_qty'] or 0)
            reloaded_amt = float(g['reloaded_amount'] or 0)
            remaining = max(0.0, net - reloaded_amt)
            avg_sell_price = gross / sold_qty if sold_qty else 0
            cur = prices.get(code)
            hold = holdings.get(code)
            held_qty = int(hold['quantity'] or 0) if hold else 0
            held_avg = float(hold['purchase_price'] or 0) if hold else 0
            item = {
                **g,
                'gross_proceeds': round(gross),
                'net_proceeds': round(net),
                'reloaded_qty': reloaded_qty,
                'reloaded_amount': round(reloaded_amt),
                'remaining_proceeds': round(remaining),
                'avg_sell_price': round(avg_sell_price),
                # 이 가격 이하로 리로드하면 매도 수량 이상을 되살 수 있음 (비용 반영)
                'breakeven_price': round(avg_sell_price * (1 - sell_cost_rate / 100.0) / (1 + buy_fee_rate / 100.0)),
                'current_price': cur,
                'held_qty': held_qty,
                'held_avg_price': held_avg,
                'rebuy_qty': None, 'qty_diff': None, 'leftover_cash': None, 'change_vs_sell_pct': None,
                'merged_qty': None, 'merged_avg_price': None,
            }
            if cur and cur > 0:
                unit_cost = cur * (1 + buy_fee_rate / 100.0)
                rebuy_qty = int(remaining // unit_cost)
                leftover = remaining - rebuy_qty * unit_cost
                item.update({
                    'rebuy_qty': rebuy_qty,
                    'qty_diff': (reloaded_qty + rebuy_qty) - sold_qty,
                    'leftover_cash': round(leftover),
                    'change_vs_sell_pct': round((cur - avg_sell_price) / avg_sell_price * 100, 2) if avg_sell_price else None,
                })
                if rebuy_qty > 0:
                    merged_qty = held_qty + rebuy_qty
                    item['merged_qty'] = merged_qty
                    item['merged_avg_price'] = round((held_avg * held_qty + cur * rebuy_qty) / merged_qty)
            items.append(item)

        items.sort(key=lambda x: max(x['sell_ids']), reverse=True)  # 최근 매도 입력 순
        return jsonify({'success': True, 'items': items,
                        'sell_cost_rate': sell_cost_rate, 'buy_fee_rate': buy_fee_rate})
    except Exception as e:
        return jsonify({'success': False, 'message': str(e)}), 500

@app.route('/api/my_stocks/<code_val>/rebuy', methods=['POST'])
def rebuy_my_stock(code_val):
    """[김정음] 매도 자금 재매수 실행: 포트폴리오에 가중평균 합산 반영 + 해당 종목의 대기 매도 건을 rebought로 소진 처리.
    body: {buy_price, buy_qty, sell_ids:[...]} (sell_ids는 시뮬레이션 조회 시점 기준, 그 사이 추가된 매도 건은 건드리지 않음)"""
    try:
        data = request.get_json() or {}
        buy_price = float(data.get('buy_price', 0) or 0)
        buy_qty = int(data.get('buy_qty', 0) or 0)
        sell_ids = [int(i) for i in (data.get('sell_ids') or [])]
        close_rebuy = bool(data.get('close_rebuy', True))
        buy_fee_rate = max(float(data.get('buy_fee_rate', 0) or 0), 0)
        if buy_price <= 0 or buy_qty <= 0:
            return jsonify({'success': False, 'message': '매수가와 수량을 올바르게 입력해주세요.'}), 400
        if not sell_ids:
            return jsonify({'success': False, 'message': '리로드 대상 매도 내역이 없습니다.'}), 400

        db = get_db()
        cursor = db.cursor()
        ph = ','.join(['?'] * len(sell_ids))
        cursor.execute(f"""
            SELECT id, name, owner FROM tr_sell_history
            WHERE code = ? AND id IN ({ph}) AND (rebuy_status IS NULL OR rebuy_status = 'open')
        """, [code_val] + sell_ids)
        rows = [dict(r) for r in cursor.fetchall()]
        if len(rows) != len(set(sell_ids)):
            return jsonify({'success': False, 'message': '이미 처리되었거나 존재하지 않는 매도 내역이 포함되어 있습니다. 새로고침 후 다시 시도해주세요.'}), 409

        name = rows[0]['name']
        owner = rows[0].get('owner') or '나'
        merged, new_qty, new_avg = _upsert_portfolio_buy(cursor, code_val, name, buy_price, buy_qty, owner)
        now = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
        # [김정음] 분할 리로드 지원: 사용 금액·수량을 최신 대기 매도 건에 누적 기록
        spent_amount = round(buy_price * buy_qty * (1 + buy_fee_rate / 100.0))
        latest_sell_id = max(sell_ids)
        cursor.execute("""
            UPDATE tr_sell_history
            SET rebuy_bought_qty = COALESCE(rebuy_bought_qty, 0) + ?,
                rebuy_used_amount = COALESCE(rebuy_used_amount, 0) + ?
            WHERE id = ?
        """, (buy_qty, spent_amount, latest_sell_id))
        if close_rebuy:
            cursor.execute(f"UPDATE tr_sell_history SET rebuy_status = 'rebought', rebuy_closed_at = ? WHERE id IN ({ph})",
                           [now] + sell_ids)
            msg = f"{name} {buy_qty:,}주 리로드 완료 | 보유 {new_qty:,}주 / 평단 {new_avg:,.0f}원"
        else:
            msg = f"{name} {buy_qty:,}주 분할 리로드 기록 (잔여 회수금 유지) | 보유 {new_qty:,}주 / 평단 {new_avg:,.0f}원"
        db.commit()
        return jsonify({'success': True, 'quantity': new_qty, 'purchase_price': new_avg,
                        'closed': close_rebuy, 'message': msg})
    except Exception as e:
        return jsonify({'success': False, 'message': str(e)}), 500

@app.route('/api/my_stocks/<code_val>/rebuy_dismiss', methods=['POST'])
def dismiss_rebuy(code_val):
    """[김정음] 리로드 시뮬레이션 대상에서 제외 또는 분할 리로드 조기 완료 처리. body: {sell_ids:[...]}"""
    try:
        data = request.get_json() or {}
        sell_ids = [int(i) for i in (data.get('sell_ids') or [])]
        if not sell_ids:
            return jsonify({'success': False, 'message': '대상 매도 내역이 없습니다.'}), 400
        db = get_db()
        cursor = db.cursor()
        ph = ','.join(['?'] * len(sell_ids))
        cursor.execute(f"""
            SELECT COALESCE(SUM(rebuy_bought_qty), 0) AS total_reloaded
            FROM tr_sell_history
            WHERE code = ? AND id IN ({ph}) AND (rebuy_status IS NULL OR rebuy_status = 'open')
        """, [code_val] + sell_ids)
        row = cursor.fetchone()
        already_reloaded = int((dict(row)['total_reloaded'] if row else 0) or 0)
        new_status = 'rebought' if already_reloaded > 0 else 'dismissed'
        now = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
        cursor.execute(f"""
            UPDATE tr_sell_history SET rebuy_status = ?, rebuy_closed_at = ?
            WHERE code = ? AND id IN ({ph}) AND (rebuy_status IS NULL OR rebuy_status = 'open')
        """, [new_status, now, code_val] + sell_ids)
        db.commit()
        msg = '분할 리로드를 완료 처리했습니다.' if already_reloaded > 0 else '리로드 시뮬레이션 대상에서 제외했습니다.'
        return jsonify({'success': True, 'message': msg})
    except Exception as e:
        return jsonify({'success': False, 'message': str(e)}), 500

@app.route('/api/my_stocks/<code_val>', methods=['DELETE'])
def delete_my_stock(code_val):
    try:
        db = get_db()
        cursor = db.cursor()
        cursor.execute("DELETE FROM tr_my_stocks WHERE code = ?", (code_val,))
        db.commit()
        clear_holding_high(code_val)
        return jsonify({'success': True})
    except Exception as e:
        return jsonify({'success': False, 'message': str(e)}), 500

@app.route('/api/my_stocks/<code_val>/sell', methods=['POST'])
def sell_my_stock(code_val):
    """[김선화] 보유 종목 매도 처리 - 수량 차감, 전량 시 포트폴리오 제거, tr_sell_history 기록"""
    try:
        data = request.get_json() or {}
        sell_price = float(data.get('sell_price', 0))
        sell_qty = int(data.get('sell_qty', 0))
        if sell_price <= 0 or sell_qty <= 0:
            return jsonify({'success': False, 'message': '매도가와 수량을 올바르게 입력해주세요.'}), 400

        db = get_db()
        cursor = db.cursor()
        cursor.execute("SELECT code, name, purchase_price, quantity, owner, today_buy_date, today_buy_qty FROM tr_my_stocks WHERE code = ?", (code_val,))
        row = cursor.fetchone()
        if not row:
            return jsonify({'success': False, 'message': '보유 종목을 찾을 수 없습니다.'}), 404

        stock = dict(row)
        current_qty = stock['quantity'] or 0
        purchase_price = stock['purchase_price'] or 0

        if sell_qty > current_qty:
            return jsonify({'success': False, 'message': f'매도 수량({sell_qty:,}주)이 보유 수량({current_qty:,}주)을 초과합니다.'}), 400

        profit = (sell_price - purchase_price) * sell_qty
        profit_rate = ((sell_price - purchase_price) / purchase_price * 100) if purchase_price else 0
        now = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
        sell_date = datetime.now().strftime('%Y-%m-%d')

        cursor.execute("""
            INSERT INTO tr_sell_history (code, name, owner, sell_price, sell_qty, purchase_price, profit, profit_rate, sell_date, created_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """, (code_val, stock['name'], stock.get('owner', '나'), sell_price, sell_qty, purchase_price, profit, profit_rate, sell_date, now))

        new_qty = current_qty - sell_qty
        if new_qty <= 0:
            cursor.execute("DELETE FROM tr_my_stocks WHERE code = ?", (code_val,))
            clear_holding_high(code_val)
            fully_sold = True
        else:
            # 당일 매수 후 같은 날 일부 매도 시, 기존 보유분 우선 차감(선입선출) 후 잔여 수량 상한으로 today_buy_qty 정리
            tb_date = str(stock.get('today_buy_date') or '')[:10]
            tb_qty = int(stock.get('today_buy_qty') or 0)
            if tb_date == sell_date and tb_qty > new_qty:
                cursor.execute("UPDATE tr_my_stocks SET quantity = ?, today_buy_qty = ? WHERE code = ?", (new_qty, new_qty, code_val))
            else:
                cursor.execute("UPDATE tr_my_stocks SET quantity = ? WHERE code = ?", (new_qty, code_val))
            fully_sold = False

        db.commit()

        profit_str = f"{profit:+,.0f}원 ({profit_rate:+.1f}%)"
        msg = f"{stock['name']} {'전량' if fully_sold else f'{sell_qty:,}주'} 매도 완료 | 수익: {profit_str}"
        return jsonify({'success': True, 'message': msg, 'profit': profit, 'profit_rate': profit_rate,
                        'remaining_qty': new_qty, 'fully_sold': fully_sold})
    except Exception as e:
        return jsonify({'success': False, 'message': str(e)}), 500

@app.route('/api/my_stocks/<code_val>', methods=['PATCH'])
def update_my_stock(code_val):
    data = request.get_json() or {}
    purchase_price = data.get('purchase_price')
    quantity = data.get('quantity')
    stop_loss_ratio = data.get('stop_loss_ratio')
    owner = data.get('owner')
    target_buy_price = data.get('target_buy_price')

    try:
        db = get_db()
        cursor = db.cursor()

        updates = []
        params = []
        if purchase_price is not None:
            updates.append("purchase_price = ?")
            params.append(purchase_price)
        if quantity is not None:
            updates.append("quantity = ?")
            params.append(quantity)
        if stop_loss_ratio is not None:
            updates.append("stop_loss_ratio = ?")
            params.append(stop_loss_ratio)
        if owner is not None:
            updates.append("owner = ?")
            params.append(owner)
        if target_buy_price is not None:
            updates.append("target_buy_price = ?")
            params.append(target_buy_price)

        if not updates:
            return jsonify({'success': False, 'message': '수정할 데이터가 없습니다.'}), 400

        params.append(code_val)
        query = f"UPDATE tr_my_stocks SET {', '.join(updates)} WHERE code = ?"
        cursor.execute(query, params)
        
        db.commit()
        return jsonify({'success': True})
    except Exception as e:
        return jsonify({'success': False, 'message': str(e)}), 500

@app.route('/api/search_stock', methods=['GET'])
def search_stock():
    query = request.args.get('q', '')
    if len(query) < 2:
        return jsonify([])
    
    try:
        db = get_db()
        cursor = db.cursor()
        # 이름으로 검색 (부분 일치)
        cursor.execute("SELECT code, name FROM tr_stocks_master WHERE name LIKE ? LIMIT 10", (f'%{query}%',))
        results = [dict(row) for row in cursor.fetchall()]
        return jsonify(results)
    except Exception as e:
        return jsonify({'error': str(e)}), 500

@app.route('/api/update_master', methods=['POST'])
def update_master():
    """종목 마스터 리스트 업데이트 (백그라운드)"""
    def run_update():
        try:
            import requests
            from bs4 import BeautifulSoup
            
            all_stocks = []
            session = requests.Session()
            # KOSPI (sosok=0), KOSDAQ (sosok=1)
            for sosok in [0, 1]:
                market_name = 'KOSPI' if sosok == 0 else 'KOSDAQ'
                page = 1
                while True:
                    url = f"https://finance.naver.com/sise/sise_market_sum.naver?sosok={sosok}&page={page}"
                    res = session.get(url)
                    soup = BeautifulSoup(res.text, 'html.parser')
                    table = soup.find('table', {'class': 'type_2'})
                    if not table: break
                    
                    found = False
                    for a in table.find_all('a', {'class': 'tltle'}):
                        code = a.get('href').split('code=')[1]
                        name = a.text.strip()
                        all_stocks.append((code, name, market_name))
                        found = True
                    
                    if not found or page > 40: break # 대략 40페이지까지
                    page += 1

            # [김정음] ETF 리스트 추가 수집
            try:
                etf_url = "https://finance.naver.com/api/sise/etfItemList.nhn"
                etf_res = session.get(etf_url, timeout=10)
                etf_data = etf_res.json()
                if etf_data.get('resultCode') == 'success':
                    etf_items = etf_data.get('result', {}).get('etfItemList', [])
                    for item in etf_items:
                        if 'itemcode' in item:
                            all_stocks.append((item['itemcode'], item['itemname'], 'ETF'))
            except Exception as etf_e:
                print(f"ETF 마스터 수집 중 오류: {etf_e}")
            
            if all_stocks:
                conn = _new_db_conn()
                cursor = conn.cursor()
                _master_sql = (
                    "INSERT INTO tr_stocks_master (code, name, market) VALUES (?, ?, ?) "
                    "ON CONFLICT (code) DO UPDATE SET name=EXCLUDED.name, market=EXCLUDED.market"
                    if _IS_POSTGRES else
                    "INSERT INTO tr_stocks_master (code, name, market) VALUES (?, ?, ?) "
                    "ON DUPLICATE KEY UPDATE name=VALUES(name), market=VALUES(market)"
                )
                cursor.executemany(_master_sql, all_stocks)
                conn.commit()
                conn.close()
                print(f"종목 마스터 업데이트 완료: {len(all_stocks)}개 종목")
        except Exception as e:
            print(f"마스터 업데이트 중 오류: {e}")

    threading.Thread(target=run_update).start()
    return jsonify({'success': True, 'message': '업데이트가 시작되었습니다.'})


@app.route('/api/results', methods=['GET'])
def get_results():
    try:
        # SQLite에서 이미 Pool 구성 완료된 소스 파일 목록 조회
        composed_files = set()
        try:
            conn = _new_db_conn()
            cursor = conn.cursor()
            cursor.execute("SELECT DISTINCT source_file FROM tr_stock_pool")
            composed_files = {row['source_file'] for row in cursor.fetchall() if row['source_file']}
            conn.close()
        except Exception as db_err:
            print(f"Error checking composed pools: {db_err}")

        results = []
        # 1. 로컬 RESULTS_DIR 파일 목록 조회 (우선)
        if os.path.exists(RESULTS_DIR):
            for name in os.listdir(RESULTS_DIR):
                if name.endswith('.xlsx') and not name.startswith('~$'):
                    file_path = os.path.join(RESULTS_DIR, name)
                    try:
                        file_size = os.path.getsize(file_path)
                    except OSError:
                        file_size = 0

                    # 1. 파일명에서 수집 일시(YYYYMMDD_HHMMSS) 추출 (최우선)
                    created_time_str = None
                    dt_match = re.search(r'(\d{4})(\d{2})(\d{2})_(\d{2})(\d{2})(\d{2})', name)
                    if dt_match:
                        y, m, d, hh, mm, ss = dt_match.groups()
                        created_time_str = f"{y}-{m}-{d}T{hh}:{mm}:{ss}"

                    # 2. 메타데이터 JSON이 있으면 우선 활용
                    json_path = os.path.join(RESULTS_DIR, name.replace('.xlsx', '.json'))
                    meta_market = None
                    meta_count = None
                    if os.path.exists(json_path):
                        try:
                            with open(json_path, 'r', encoding='utf-8') as jf:
                                meta = json.load(jf)
                                meta_market = meta.get('market')
                                meta_count = str(meta.get('stock_count', ''))
                                if not created_time_str and meta.get('created_at'):
                                    created_time_str = meta.get('created_at')
                        except:
                            pass

                    # 3. 파일 수정일시로 폴백
                    if not created_time_str:
                        try:
                            mtime = os.path.getmtime(file_path)
                            created_time_str = datetime.fromtimestamp(mtime).isoformat()
                        except OSError:
                            created_time_str = datetime.now().isoformat()

                    parts = name.replace('.xlsx', '').split('_')
                    market_raw = meta_market or (parts[0].upper() if len(parts) > 0 else 'UNKNOWN')
                    if 'KOSPI' in market_raw and 'KOSDAQ' in market_raw:
                        market_val = 'ALL'
                    else:
                        market_val = market_raw
                    count_val = meta_count or (parts[1] if len(parts) > 1 else '0')

                    has_pool = (name in composed_files)

                    results.append({
                        'filename': name,
                        'market': market_val,
                        'stock_count': count_val,
                        'created_at': created_time_str,
                        'size': file_size,
                        'spreadsheet_id': None,
                        'drive_link': None,
                        'ai_result': None,
                        'has_pool': has_pool
                    })

        # 최신 생성일자 순 정렬
        results.sort(key=lambda x: x.get('created_at', ''), reverse=True)
        return jsonify(results)
    except Exception as e:
        print(f"로컬 결과 목록 조회 중 오류: {e}")
        return jsonify({'error': f'결과 조회 실패: {str(e)}'}), 500

@app.route('/api/download/<filename>')
def download_file(filename):
    # 1. 로컬 results 폴더 확인
    file_path = os.path.join(RESULTS_DIR, filename)
    if os.path.exists(file_path):
        return send_file(file_path, as_attachment=True)
    
    # 2. 로컬 프로젝트 루트 확인
    root_path = os.path.join(os.path.dirname(__file__), filename)
    if os.path.exists(root_path):
        return send_file(root_path, as_attachment=True)
        
    return jsonify({'error': '파일을 찾을 수 없습니다.'}), 404

@app.route('/api/delete/<filename>', methods=['DELETE'])
def delete_result(filename):
    try:
        target_name_base = filename.replace('.xlsx', '')
        # 로컬 파일 삭제 (.xlsx, .json)
        for ext in ['.xlsx', '.json']:
            path = os.path.join(RESULTS_DIR, target_name_base + ext)
            if os.path.exists(path):
                os.remove(path)
        return jsonify({'success': True})
    except Exception as e:
        return jsonify({'success': False, 'message': str(e)}), 500

@app.route('/api/results/collect_pool', methods=['POST'])
def collect_pool_from_result():
    if not check_is_local():
        return jsonify({'success': False, 'message': '서버 환경에서는 이 기능을 실행할 수 없습니다.'}), 403

    data = request.get_json() or {}
    spreadsheet_id = data.get('spreadsheet_id')
    filename = data.get('filename')

    if not filename and not spreadsheet_id:
        return jsonify({'success': False, 'message': '파일명이 누락되었습니다.'}), 400

    script_path = os.path.join(os.path.dirname(__file__), 'pool_collect.py')
    python_cmd = sys.executable
    if 'uwsgi' in python_cmd.lower():
        python_cmd = 'python'

    import subprocess
    cmd = [python_cmd, script_path]
    if filename:
        cmd.extend(['--source_file', filename])

    # 로컬 파일 우선 탐색
    file_path = os.path.join(RESULTS_DIR, filename) if filename else None
    if file_path and not os.path.exists(file_path):
        alt_path = os.path.join(os.path.dirname(__file__), filename)
        if os.path.exists(alt_path):
            file_path = alt_path

    if file_path and os.path.exists(file_path):
        cmd.extend(['--file', file_path])
    elif spreadsheet_id:
        cmd.extend(['--id', spreadsheet_id])
    else:
        return jsonify({'success': False, 'message': '엑셀 파일을 찾을 수 없습니다.'}), 404

    try:
        process = subprocess.run(
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            encoding='utf-8',
            cwd=os.path.dirname(__file__)
        )
        if process.returncode == 0:
            return jsonify({
                'success': True,
                'message': '감사 Pool 구성이 성공적으로 완료되었습니다. (SQLite 적재 완료)',
                'output': process.stdout
            })
        else:
            return jsonify({
                'success': False,
                'message': f'Pool 구성 중 오류 발생: {process.stderr}',
                'output': process.stdout
            }), 500
    except Exception as e:
        return jsonify({'success': False, 'message': str(e)}), 500

@app.route('/api/ai_report_check/<filename>', methods=['GET'])
def ai_report_check(filename):
    """로컬에 저장된 기존 AI 리포트가 있는지 확인 (캐시 체크용)"""
    try:
        base_name = os.path.splitext(filename)[0]
        base_dir = os.path.dirname(__file__)
        search_dirs = [os.path.join(base_dir, 'Report'), RESULTS_DIR]
        for s_dir in search_dirs:
            if not os.path.exists(s_dir):
                continue
            for prefix in [f"AI 분석 리포트 - {base_name}", base_name]:
                for ext in ['.html', '.md', '.txt']:
                    target = os.path.join(s_dir, prefix + ext)
                    if os.path.exists(target):
                        with open(target, 'r', encoding='utf-8') as f:
                            cached_content = f.read()
                        if cached_content and len(cached_content.strip()) > 50:
                            return jsonify({'success': True, 'result': cached_content, 'cached': True})
        return jsonify({'success': True, 'cached': False})
    except Exception as e:
        return jsonify({'success': False, 'cached': False, 'message': str(e)})

@app.route('/api/save_report_to_local', methods=['POST'])
@app.route('/api/save_report_to_drive', methods=['POST'])
def save_report_to_local():
    """포트폴리오 분석 리포트를 로컬 Report 폴더에 HTML 파일로 저장"""
    try:
        data = request.get_json() or {}
        raw_filename = data.get('filename', '').strip()
        content = data.get('content', '')

        if not raw_filename:
            return jsonify({'success': False, 'message': '파일명이 필요합니다.'})
        if not content:
            return jsonify({'success': False, 'message': '저장할 내용이 없습니다.'})

        safe_name = re.sub(r'[\\/*?:"<>|]', '_', raw_filename)
        if not safe_name.endswith('.html') and not safe_name.endswith('.md'):
            safe_name += '.html'

        report_dir = os.path.join(os.path.dirname(__file__), 'Report')
        os.makedirs(report_dir, exist_ok=True)
        save_path = os.path.join(report_dir, safe_name)

        if safe_name.endswith('.html') and '<html' not in content.lower():
            wrapped = f"""<!DOCTYPE html>
<html lang="ko">
<head>
    <meta charset="utf-8">
    <title>{raw_filename}</title>
    <style>
        body {{ font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif; line-height: 1.6; max-width: 900px; margin: 30px auto; padding: 20px; color: #1e293b; background: #fff; }}
        table {{ width: 100%; border-collapse: collapse; margin: 20px 0; }}
        th, td {{ border: 1px solid #cbd5e1; padding: 10px; text-align: left; }}
        th {{ background: #f1f5f9; font-weight: 600; }}
    </style>
</head>
<body>
{content}
</body>
</html>"""
        else:
            wrapped = content

        with open(save_path, 'w', encoding='utf-8') as f:
            f.write(wrapped)

        return jsonify({
            'success': True,
            'message': f'로컬 저장 완료: Report/{safe_name}',
            'filename': safe_name
        })
    except Exception as e:
        return jsonify({'success': False, 'message': str(e)}), 500

@app.route('/api/ai_analyze/<filename>', methods=['POST'])
def ai_analyze(filename):
    try:
        base_name = os.path.splitext(filename)[0]
        base_dir = os.path.dirname(__file__)
        search_dirs = [os.path.join(base_dir, 'Report'), RESULTS_DIR]
        for s_dir in search_dirs:
            if not os.path.exists(s_dir):
                continue
            for prefix in [f"AI 분석 리포트 - {base_name}", base_name]:
                for ext in ['.html', '.md', '.txt']:
                    target = os.path.join(s_dir, prefix + ext)
                    if os.path.exists(target):
                        with open(target, 'r', encoding='utf-8') as f:
                            cached_content = f.read()
                        if cached_content and len(cached_content.strip()) > 50:
                            return jsonify({'success': True, 'result': cached_content, 'cached': True})

        return jsonify({'success': False, 'message': '로컬에 캐시된 리포트가 없습니다. AI 분석은 별도 프롬프트를 통해 진행됩니다.'}), 404
    except Exception as e:
        return jsonify({'success': False, 'message': str(e)}), 500

@app.route('/api/ai_analyze_portfolio', methods=['POST'])
def ai_analyze_portfolio():
    try:
        data = request.get_json() or {}
        portfolio_data = data.get('portfolio_data', [])
        force_refresh = data.get('refresh', False)
        
        if not portfolio_data:
            return jsonify({'success': False, 'message': '분석할 데이터가 없습니다.'}), 400
            
        # 1. 캐시 키 생성 (종목코드, 평단가, 수량의 조합 + 오늘 날짜)
        import hashlib
        sorted_portfolio = sorted(portfolio_data, key=lambda x: x['code'])
        # 평단가와 수량이 같으면 같은 포트폴리오로 간주 (시장가는 수시로 변하므로 캐시 효율을 위해 제외)
        portfolio_str = "|".join([f"{s['code']}:{s.get('purchase_price',0)}:{s.get('quantity',0)}" for s in sorted_portfolio])
        today = datetime.now().strftime('%Y-%m-%d')
        cache_key = hashlib.md5(f"{portfolio_str}_{today}".encode()).hexdigest()
        
        db = get_db()
        cursor = db.cursor()
        
        # 2. 오래된 캐시 삭제 (오늘 이전 데이터)
        cursor.execute("DELETE FROM tr_portfolio_ai_cache WHERE created_at < ?", (today,))
        db.commit()
        
        # 3. 캐시 확인 (강제 새로고침이 아닌 경우)
        if not force_refresh:
            cursor.execute("SELECT ai_result FROM tr_portfolio_ai_cache WHERE cache_key = ?", (cache_key,))
            row = cursor.fetchone()
            if row and row['ai_result']:
                return jsonify({'success': True, 'result': row['ai_result'], 'cached': True})
            
        # AI API 직접 호출 기능은 앱에서 제거되었습니다. 신규 분석은 별도 프롬프트를 통해 진행합니다.
        return jsonify({'success': False, 'message': 'AI 분석 기능은 더 이상 앱 내에서 제공되지 않습니다. 기존 캐시된 리포트가 없습니다.'}), 404
    except Exception as e:
        return jsonify({'success': False, 'message': str(e)}), 500

@app.route('/api/news_search', methods=['GET'])
def news_search():
    query = request.args.get('q', '')
    if not query:
        return jsonify([])
    
    try:
        import requests
        from bs4 import BeautifulSoup
        import urllib.parse
        
        encoded_query = urllib.parse.quote(query.encode('euc-kr'))
        url = f"https://finance.naver.com/news/news_search.naver?q={encoded_query}"
        headers = {'User-Agent': 'Mozilla/5.0'}
        res = requests.get(url, headers=headers)
        # Naver news search uses euc-kr
        soup = BeautifulSoup(res.content.decode('euc-kr', 'replace'), 'html.parser')
        
        news_list = []
        # Naver Finance news search result structure
        items = soup.select('.newsList dt.articleSubject, .newsList dd.articleSubject')
        # Sometimes it's just .newsList dl
        if not items:
            items = soup.select('.newsList dl dt a')
            
        # Let's try a more robust selector
        articles = soup.select('.newsList dl')
        for art in articles:
            subject_a = art.select_one('dt.articleSubject a, dd.articleSubject a, dt a')
            if not subject_a: continue
            
            title = subject_a.get_text(strip=True)
            link = "https://finance.naver.com" + subject_a['href']
            
            summary = ""
            summary_el = art.select_one('dd.articleSummary')
            if summary_el:
                # Remove span (source/date) from summary
                for span in summary_el.find_all('span'):
                    span.decompose()
                summary = summary_el.get_text(strip=True)
            
            source = ""
            date = ""
            info_el = art.select_one('.press, .wdate')
            # Naver search results have press and date in different spans usually
            press_el = art.select_one('.press')
            date_el = art.select_one('.wdate')
            if press_el: source = press_el.get_text(strip=True)
            if date_el: date = date_el.get_text(strip=True)
            
            news_list.append({
                'title': title,
                'link': link,
                'summary': summary,
                'source': source,
                'date': date
            })
            
        return jsonify(news_list[:20])
    except Exception as e:
        print(f"News search error: {e}")
        return jsonify({'error': str(e)}), 500

@app.route('/api/watchlist', methods=['GET'])
def get_watchlist():
    """관심 종목 리스트."""
    try:
        db = get_db()
        cursor = db.cursor()
        cursor.execute("""
            SELECT m.code, m.name, m.added_at, m.owner, m.target_buy_price
            FROM tr_my_stocks m
            WHERE m.type = 'watchlist'
            ORDER BY m.added_at DESC
        """)
        stocks = [dict(row) for row in cursor.fetchall()]
        return jsonify(stocks)
    except Exception as e:
        return jsonify({'error': str(e)}), 500

@app.route('/api/watchlist', methods=['POST'])
def add_to_watchlist():
    """관심 종목 추가."""
    try:
        data = request.get_json()
        code = data.get('code')
        name = data.get('name', '')
        owner = data.get('owner', '나')
        target_buy_price = data.get('target_buy_price', 0)
        if not code:
            return jsonify({'success': False, 'message': '코드가 누락되었습니다.'}), 400

        db = get_db()
        cursor = db.cursor()
        _watch_sql = (
            "INSERT INTO tr_my_stocks (code, name, added_at, type, owner, purchase_price, quantity, stop_loss_ratio, target_buy_price) "
            "VALUES (?, ?, ?, 'watchlist', ?, 0, 0, 0, ?) ON CONFLICT (code) DO NOTHING"
            if _IS_POSTGRES else
            "INSERT IGNORE INTO tr_my_stocks (code, name, added_at, type, owner, purchase_price, quantity, stop_loss_ratio, target_buy_price) "
            "VALUES (?, ?, ?, 'watchlist', ?, 0, 0, 0, ?)"
        )
        cursor.execute(_watch_sql, (code, name, datetime.now().isoformat(), owner, target_buy_price))
        db.commit()
        return jsonify({'success': True})
    except Exception as e:
        return jsonify({'success': False, 'message': str(e)}), 500

@app.route('/api/watchlist/<code>', methods=['DELETE'])
def delete_from_watchlist(code):
    """관심 종목 삭제."""
    try:
        db = get_db()
        cursor = db.cursor()
        cursor.execute("DELETE FROM tr_my_stocks WHERE code = ? AND type = 'watchlist'", (code,))
        db.commit()
        return jsonify({'success': True})
    except Exception as e:
        return jsonify({'success': False, 'message': str(e)}), 500

@app.route('/api/watchlist/promote', methods=['POST'])
def promote_to_portfolio():
    """관심 종목 → 보유 종목 승격 (type 변경)."""
    try:
        data = request.get_json()
        code = data.get('code')
        name = data.get('name', '')
        price = data.get('purchase_price', 0)
        qty = data.get('quantity', 0)
        stop_loss = data.get('stop_loss_ratio', 0)
        owner = data.get('owner', '나')
        target_buy_price = data.get('target_buy_price')

        db = get_db()
        cursor = db.cursor()

        # target_buy_price가 별도로 전달되지 않으면 관심종목 시절 설정값을 그대로 승계
        if target_buy_price is None:
            cursor.execute("SELECT target_buy_price FROM tr_my_stocks WHERE code = ?", (code,))
            row = cursor.fetchone()
            target_buy_price = (row['target_buy_price'] if row else 0) or 0

        _move_sql = ("""
            INSERT INTO tr_my_stocks (code, name, added_at, purchase_price, quantity, stop_loss_ratio, owner, type, target_buy_price)
            VALUES (?, ?, ?, ?, ?, ?, ?, 'portfolio', ?)
            ON CONFLICT (code) DO UPDATE SET
                type='portfolio', added_at=EXCLUDED.added_at,
                purchase_price=EXCLUDED.purchase_price, quantity=EXCLUDED.quantity,
                stop_loss_ratio=EXCLUDED.stop_loss_ratio, owner=EXCLUDED.owner,
                target_buy_price=EXCLUDED.target_buy_price
        """ if _IS_POSTGRES else """
            INSERT INTO tr_my_stocks (code, name, added_at, purchase_price, quantity, stop_loss_ratio, owner, type, target_buy_price)
            VALUES (?, ?, ?, ?, ?, ?, ?, 'portfolio', ?)
            ON DUPLICATE KEY UPDATE
                type='portfolio', added_at=VALUES(added_at),
                purchase_price=VALUES(purchase_price), quantity=VALUES(quantity),
                stop_loss_ratio=VALUES(stop_loss_ratio), owner=VALUES(owner),
                target_buy_price=VALUES(target_buy_price)
        """)
        cursor.execute(_move_sql, (code, name, datetime.now().isoformat(), price, qty, stop_loss, owner, target_buy_price))
        db.commit()
        return jsonify({'success': True})
    except Exception as e:
        return jsonify({'success': False, 'message': str(e)}), 500

@app.route('/api/stocks/owner', methods=['POST'])
def update_stock_owner():
    """[김선화] 종목의 소유주(나, 경미, 유주) 상태를 업데이트합니다."""
    try:
        data = request.get_json()
        code = data.get('code')
        owner = data.get('owner', '나')
        
        db = get_db()
        cursor = db.cursor()
        
        cursor.execute("UPDATE tr_my_stocks SET owner = ? WHERE code = ?", (owner, code))
        
        db.commit()
        return jsonify({'success': True})
    except Exception as e:
        return jsonify({'success': False, 'message': str(e)}), 500

@app.route('/api/realtime/prices', methods=['GET'])
def get_realtime_prices():
    """[김정음] 내 종목 및 관심 종목의 실시간 주가 정보를 상세히 반환합니다."""
    try:
        market_daily = {m: get_market_daily(m, pages=5) for m in ('KOSPI', 'KOSDAQ')}
        
        # [김선화] 스레드 간 중복 호출 방지를 위해 시장별 전체 시가총액을 미리 구하여 캐싱
        for _m in ('KOSPI', 'KOSDAQ'):
            get_market_total_cap_억(_m)

        db = get_db()
        cursor = db.cursor()

        # [김선화] 효율적 실시간 모니터링을 위해 손절 설정치, 소유주, 추가일자, 당일 매수 이력 조회
        cursor.execute("SELECT code, name, purchase_price, quantity, stop_loss_ratio, owner, added_at, type, target_buy_price, today_buy_date, today_buy_qty, today_buy_price FROM tr_my_stocks")
        all_stocks = [dict(s) for s in cursor.fetchall()]
        if not all_stocks:
            return jsonify([])
            
        results = []
        
        def fetch_stock_data(stock):
            try:
                price_info = get_detailed_price(stock['code'])
                investor = get_stock_investor_trend(stock['code'])
                current_price = price_info['current_price']
                purchase_price = stock['purchase_price']
                quantity = stock.get('quantity', 0)
                stop_loss_ratio = stock.get('stop_loss_ratio', 0)
                target_buy_price = stock.get('target_buy_price') or 0
                # [김선화] 매수 목표가 도달 판정:
                # - 보유종목에서 목표가 > 매입단가 (2차 상방 돌파 추가매수): 현재가 >= 목표가
                # - 목표가 <= 매입단가 (하방 눌림 추가매수) 또는 관심종목: 현재가 <= 목표가
                if stock.get('type') == 'portfolio' and purchase_price > 0 and target_buy_price > purchase_price:
                    is_target_reached = target_buy_price > 0 and current_price > 0 and current_price >= target_buy_price
                else:
                    is_target_reached = target_buy_price > 0 and current_price > 0 and current_price <= target_buy_price

                profit_rate = 0
                profit = 0
                is_stop_loss = False
                holding_high = 0
                holding_high_weighted = False
                effective_stop_loss_price = 0
                original_stop_loss_price = 0
                kospi_drop_pct = 0
                kospi_weight_pct = 0
                stock_market = 'KOSPI'

                # [김정음/권보성] 종목 시장 등락(change/change_rate)과 내 당일 손익(today_profit/today_profit_rate)을 분리 산출
                # 신규 매수·당일 리로드/추가매수 수량은 실제 매수가 대비, 기존 보유 수량은 전일 종가 대비로 합산
                today_str = datetime.now().strftime('%Y-%m-%d')
                pnl_info = calc_stock_daily_pnl(
                    stock, current_price, price_info['prev_close'],
                    market_change=price_info['change'], market_change_rate=price_info['change_rate'],
                    today_str=today_str
                )
                day_change = pnl_info['market_change']
                day_change_rate = pnl_info['market_change_rate']

                if stock['type'] == 'portfolio' and purchase_price > 0:
                    profit_rate = round(((current_price - purchase_price) / purchase_price) * 100, 2)
                    profit = (current_price - purchase_price) * quantity

                    # [김선화] 시장 연동 손절: 소속 시장(코스피/코스닥) 등락과 대형주 비중을 반영
                    stock_market = get_stock_market(stock['code'])
                    kospi_data = market_daily.get(stock_market, [])
                    high_info = get_holding_high(stock['code'], stock['added_at'], current_price, purchase_price, kospi_data)
                    holding_high = high_info['high']
                    holding_high_weighted = bool(high_info.get('weighted', False))

                    if stop_loss_ratio > 0 and holding_high > 0:
                        sl_ratio = stop_loss_ratio / 100
                        original_stop_loss_price = round(holding_high * (1 - sl_ratio))
                        effective_stop_loss_price = original_stop_loss_price
                        kospi_weight = get_kospi_weight(stock['code'])
                        kospi_weight_pct = round(kospi_weight * 100, 1)

                        # 최고가 기준 / 취득가 기준 모두 판정, 하나라도 해당되면 경고
                        high_kospi = high_info.get('high_kospi') or 0
                        current_m_index = kospi_data[0]['index'] if kospi_data else 0.0

                        # [김선화] 최고가 시점 지수(high_kospi)가 기록되어 있으면 다이렉트 연동 계산
                        if high_kospi > 0 and current_m_index > 0:
                            high_ret = (current_m_index - high_kospi) / high_kospi
                        else:
                            high_ret = market_return_since(kospi_data, high_info.get('high_date') or stock['added_at'][:10], current_m_index)

                        ev_high = evaluate_stop_loss(holding_high, current_price, sl_ratio, high_ret, kospi_weight)
                        buy_ret = market_return_since(kospi_data, stock['added_at'][:10], current_m_index)
                        ev_buy = evaluate_stop_loss(purchase_price, current_price, sl_ratio, buy_ret, kospi_weight)

                        # [김선화] 최고가를 경신했던 종목(holding_high > purchase_price)은 트레일링 스탑 기준을 유효 손절선으로 적용하고,
                        # 고점을 넘지 못한 종목은 취득가 기준을 적용하여 화면 표기 손절가와 STOP-LOSS 뱃지를 1:1 완벽 일치 보장
                        if (holding_high > purchase_price or holding_high_weighted) and ev_high:
                            effective_stop_loss_price = ev_high['trigger_price']
                            kospi_drop_pct = round((ev_high['market_ret'] or 0) * 100, 2)
                            is_stop_loss = bool(ev_high['is_stop'])
                        elif ev_buy:
                            effective_stop_loss_price = ev_buy['trigger_price']
                            kospi_drop_pct = round((ev_buy['market_ret'] or 0) * 100, 2)
                            is_stop_loss = bool(ev_buy['is_stop'])
                        elif ev_high:
                            effective_stop_loss_price = ev_high['trigger_price']
                            kospi_drop_pct = round((ev_high['market_ret'] or 0) * 100, 2)
                            is_stop_loss = bool(ev_high['is_stop'])

                return {
                    'code': stock['code'],
                    'name': stock['name'],
                    'price': current_price,
                    'prev_close': price_info['prev_close'],
                    'holding_high': holding_high,
                    'holding_high_weighted': holding_high_weighted,
                    'original_stop_loss_price': original_stop_loss_price,
                    'effective_stop_loss_price': effective_stop_loss_price,
                    'kospi_drop_pct': kospi_drop_pct,
                    'kospi_weight_pct': kospi_weight_pct,
                    'market': stock_market,
                    'change': day_change,
                    'change_rate': day_change_rate,
                    'today_profit': pnl_info['today_profit'],
                    'today_profit_rate': pnl_info['today_profit_rate'],
                    'prev_qty': pnl_info['prev_qty'],
                    'prev_pnl': pnl_info['prev_pnl'],
                    'today_buy_qty': pnl_info['today_buy_qty'],
                    'today_buy_price': pnl_info['today_buy_price'],
                    'today_buy_pnl': pnl_info['today_buy_pnl'],
                    'purchase_price': purchase_price,
                    'quantity': quantity,
                    'profit_rate': profit_rate,
                    'profit': profit,
                    'stop_loss_ratio': stop_loss_ratio,
                    'target_buy_price': target_buy_price,
                    'is_target_reached': is_target_reached,
                    'owner': stock.get('owner', '나'),
                    'is_stop_loss': is_stop_loss,
                    'type': stock['type'],
                    'investor': investor,                }
            except Exception:
                return {
                    'code': stock['code'],
                    'name': stock['name'],
                    'price': 0,
                    'prev_close': 0,
                    'holding_high': 0,
                    'original_stop_loss_price': 0,
                    'effective_stop_loss_price': 0,
                    'kospi_drop_pct': 0,
                    'kospi_weight_pct': 0,
                    'change': 'EVEN',
                    'change_rate': 0,
                    'purchase_price': stock['purchase_price'],
                    'quantity': stock.get('quantity', 0),
                    'profit_rate': 0,
                    'profit': 0,
                    'stop_loss_ratio': stock.get('stop_loss_ratio', 0),
                    'target_buy_price': stock.get('target_buy_price') or 0,
                    'is_target_reached': False,
                    'owner': stock.get('owner', '나'),
                    'is_stop_loss': False,
                    'type': stock['type'],
                    'investor': {'foreign': None, 'institution': None, 'individual': None},                }

        with ThreadPoolExecutor(max_workers=10) as executor:
            future_to_stock = {executor.submit(fetch_stock_data, s): s for s in all_stocks}
            for future in as_completed(future_to_stock):
                try:
                    res_data = future.result()
                    results.append(res_data)
                except Exception:
                    stock = future_to_stock[future]
                    results.append({
                        'code': stock['code'],
                        'name': stock['name'],
                        'price': 0,
                        'prev_close': 0,
                        'holding_high': 0,
                        'original_stop_loss_price': 0,
                        'effective_stop_loss_price': 0,
                        'kospi_drop_pct': 0,
                        'kospi_weight_pct': 0,
                        'change': 'EVEN',
                        'change_rate': 0,
                        'purchase_price': stock['purchase_price'],
                        'quantity': stock.get('quantity', 0),
                        'profit_rate': 0,
                        'profit': 0,
                        'stop_loss_ratio': stock.get('stop_loss_ratio', 0),
                        'target_buy_price': stock.get('target_buy_price') or 0,
                        'is_target_reached': False,
                        'owner': stock.get('owner', '나'),
                        'is_stop_loss': False,
                        'type': stock['type'],
                        'investor': {'foreign': None, 'institution': None, 'individual': None}
                    })

        return jsonify(results)
    except Exception as e:
        return jsonify({'error': str(e)}), 500

@app.route('/api/history/snapshot', methods=['POST'])
def record_daily_snapshot():
    """[김선화] 프론트에서 넘긴 실시간 시세 데이터를 그대로 히스토리에 저장"""
    try:
        body = request.get_json()
        if not body:
            return jsonify({'success': False, 'message': '저장할 데이터가 없습니다.'}), 400

        # force 플래그와 stocks 배열 분리 (구버전 호환: 배열 직접 전송도 허용)
        if isinstance(body, list):
            stocks = body
            force = False
        else:
            stocks = body.get('stocks', [])
            force = body.get('force', False)

        if not stocks:
            return jsonify({'success': False, 'message': '저장할 데이터가 없습니다.'}), 400

        portfolio = [s for s in stocks if s.get('type') == 'portfolio']
        if not portfolio:
            return jsonify({'success': False, 'message': '보유 종목 데이터가 없습니다.'}), 400

        db = get_db()
        cursor = db.cursor()
        today = datetime.now().strftime('%Y-%m-%d')

        # 오늘 데이터 이미 존재 여부 확인
        cursor.execute("SELECT COUNT(*) AS cnt FROM tr_stock_daily_history WHERE date = ?", (today,))
        existing_count = cursor.fetchone()['cnt']
        if existing_count > 0 and not force:
            return jsonify({'success': False, 'exists': True,
                            'message': f'{today} 날짜의 데이터가 이미 존재합니다. 덮어쓰시겠습니까?'})

        recorded_at = datetime.now().isoformat()

        # 덮어쓰기: 기존 날짜 데이터 전체 삭제 후 재삽입
        if existing_count > 0:
            cursor.execute("DELETE FROM tr_stock_daily_history WHERE date = ?", (today,))

        for s in portfolio:
            day_profit = s.get('change', 0) * s.get('quantity', 0)
            change_rate = s.get('change_rate', 0)
            cumulative_profit = s.get('profit', 0)
            cursor.execute('''
                INSERT INTO tr_stock_daily_history
                (date, code, name, purchase_price, current_price, quantity, owner, recorded_at, day_profit, change_rate, cumulative_profit)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ''', (today, s['code'], s['name'], s['purchase_price'], s['price'],
                  s['quantity'], s.get('owner', '나'), recorded_at, day_profit, change_rate, cumulative_profit))

        db.commit()
        action = '덮어쓰기' if existing_count > 0 else '기록'
        return jsonify({'success': True, 'message': f'{today} 기준 {len(portfolio)}개 종목 데이터가 {action}되었습니다.'})
    except Exception as e:
        return jsonify({'success': False, 'message': str(e)}), 500


@app.route('/api/history/delete', methods=['DELETE'])
def delete_history():
    """[김정음] 특정 날짜의 히스토리 데이터 전체 삭제"""
    try:
        date = request.args.get('date')
        if not date:
            return jsonify({'success': False, 'message': '날짜를 지정해주세요.'}), 400
        db = get_db()
        cursor = db.cursor()
        cursor.execute("DELETE FROM tr_stock_daily_history WHERE date = ?", (date,))
        db.commit()
        deleted = cursor.rowcount
        if deleted == 0:
            return jsonify({'success': False, 'message': f'{date} 날짜의 데이터가 없습니다.'})
        return jsonify({'success': True, 'message': f'{date} 날짜의 데이터 {deleted}건이 삭제되었습니다.'})
    except Exception as e:
        return jsonify({'success': False, 'message': str(e)}), 500

@app.route('/api/history/dates', methods=['GET'])
def get_history_dates():
    """[김선화] 데이터가 기록된 날짜 목록 조회 (최신순)"""
    try:
        db = get_db()
        cursor = db.cursor()
        cursor.execute("""
            SELECT DISTINCT date
            FROM tr_stock_daily_history
            WHERE date IS NOT NULL
            ORDER BY date DESC
        """)
        dates = [row['date'] for row in cursor.fetchall()]
        return jsonify({'success': True, 'dates': dates})
    except Exception as e:
        return jsonify({'success': False, 'message': str(e)}), 500

@app.route('/api/history/data', methods=['GET'])
def get_history_data():
    """[김선화] 특정 날짜의 종목별 상세 데이터 및 투자일지 조회"""
    date = request.args.get('date')
    if not date:
        return jsonify({'success': False, 'message': '날짜를 지정해주세요.'}), 400
    try:
        db = get_db()
        cursor = db.cursor()
        cursor.execute("SELECT * FROM tr_stock_daily_history WHERE date = ? ORDER BY owner, name", (date,))
        history = [dict(row) for row in cursor.fetchall()]

        cursor.execute("SELECT * FROM tr_investment_journal WHERE date = ?", (date,))
        j_row = cursor.fetchone()
        journal = dict(j_row) if j_row else None

        return jsonify({'success': True, 'data': history, 'journal': journal})
    except Exception as e:
        return jsonify({'success': False, 'message': str(e)}), 500


@app.route('/api/journal', methods=['GET'])
def get_investment_journal():
    """[김선화] 특정 일자의 투자일지 조회"""
    date = request.args.get('date')
    if not date:
        return jsonify({'success': False, 'message': '날짜를 지정해주세요.'}), 400
    try:
        db = get_db()
        cursor = db.cursor()
        cursor.execute("SELECT * FROM tr_investment_journal WHERE date = ?", (date,))
        row = cursor.fetchone()
        journal = dict(row) if row else {'date': date, 'content': '', 'created_at': None, 'updated_at': None}
        return jsonify({'success': True, 'journal': journal})
    except Exception as e:
        return jsonify({'success': False, 'message': str(e)}), 500


@app.route('/api/journal/save', methods=['POST'])
def save_investment_journal():
    """[김선화] 특정 일자의 투자일지 저장/수정"""
    try:
        body = request.get_json() or {}
        date = body.get('date') or datetime.now().strftime('%Y-%m-%d')
        content = (body.get('content') or '').strip()

        db = get_db()
        cursor = db.cursor()
        now_iso = datetime.now().isoformat()

        cursor.execute("SELECT id FROM tr_investment_journal WHERE date = ?", (date,))
        row = cursor.fetchone()

        if row:
            cursor.execute("""
                UPDATE tr_investment_journal
                SET content = ?, updated_at = ?
                WHERE date = ?
            """, (content, now_iso, date))
        else:
            cursor.execute("""
                INSERT INTO tr_investment_journal (date, content, created_at, updated_at)
                VALUES (?, ?, ?, ?)
            """, (date, content, now_iso, now_iso))

        db.commit()
        return jsonify({'success': True, 'message': f'{date} 투자일지가 저장되었습니다.', 'date': date, 'content': content})
    except Exception as e:
        return jsonify({'success': False, 'message': str(e)}), 500


@app.route('/api/journal/delete', methods=['DELETE'])
def delete_investment_journal():
    """[김선화] 특정 일자의 투자일지 삭제"""
    date = request.args.get('date')
    if not date:
        return jsonify({'success': False, 'message': '날짜를 지정해주세요.'}), 400
    try:
        db = get_db()
        cursor = db.cursor()
        cursor.execute("DELETE FROM tr_investment_journal WHERE date = ?", (date,))
        db.commit()
        return jsonify({'success': True, 'message': f'{date} 투자일지가 삭제되었습니다.'})
    except Exception as e:
        return jsonify({'success': False, 'message': str(e)}), 500

@app.route('/api/history/backfill', methods=['POST'])
def backfill_history():
    """[김정음] 최근 30일치 혹은 특정 일자의 누락된 종가 데이터를 네이버 금융에서 소급 저장"""
    try:
        body = request.get_json(silent=True) or {}
        req_date = request.args.get('date') or body.get('date')
        force = request.args.get('force', '').lower() == 'true' or body.get('force', False)

        db = get_db()
        cursor = db.cursor()

        cursor.execute("SELECT code, name, purchase_price, quantity, owner, added_at FROM tr_my_stocks WHERE type = 'portfolio'")
        stocks = [dict(row) for row in cursor.fetchall()]
        if not stocks:
            return jsonify({'success': False, 'message': '등록된 종목이 없습니다.'})

        today = datetime.now().date()
        recorded_at = datetime.now().isoformat()
        inserted_total = 0
        skipped_total = 0
        errors = []

        target_date_obj = None
        since = today - timedelta(days=30)
        req_pages = 2

        if req_date:
            try:
                target_date_obj = datetime.strptime(req_date, '%Y-%m-%d').date()
                if target_date_obj > today:
                    return jsonify({'success': False, 'message': '미래 날짜는 소급할 수 없습니다.'}), 400
                days_diff = (today - target_date_obj).days
                req_pages = max(2, (days_diff // 7) + 1)
                if req_pages > 10:
                    req_pages = 10
            except ValueError:
                return jsonify({'success': False, 'message': '날짜 형식이 올바르지 않습니다. (YYYY-MM-DD)'}), 400

        for stock in stocks:
            code = stock['code']
            name = stock['name']
            purchase_price = stock['purchase_price'] or 0
            quantity = stock['quantity'] or 0
            owner = stock['owner'] or '나'

            prices = get_daily_prices(code, pages=req_pages)
            if not prices:
                errors.append(f"{name}({code}): 데이터 조회 실패")
                continue

            prices_sorted = sorted(prices, key=lambda x: x['date'])

            if target_date_obj:
                cursor.execute(
                    "SELECT DISTINCT date FROM tr_stock_daily_history WHERE code = ? AND date = ?",
                    (code, req_date)
                )
            else:
                cursor.execute(
                    "SELECT DISTINCT date FROM tr_stock_daily_history WHERE code = ? AND date >= ?",
                    (code, since.strftime('%Y-%m-%d'))
                )
            existing_dates = {row['date'] for row in cursor.fetchall()}

            for i, p in enumerate(prices_sorted):
                date_str = p['date']
                try:
                    price_date = datetime.strptime(date_str, '%Y-%m-%d').date()
                except Exception:
                    continue

                if target_date_obj:
                    if price_date != target_date_obj:
                        continue
                else:
                    if price_date < since or price_date > today:
                        continue

                if date_str in existing_dates:
                    if force:
                        cursor.execute("DELETE FROM tr_stock_daily_history WHERE code = ? AND date = ?", (code, date_str))
                    else:
                        skipped_total += 1
                        continue

                close = p['close']
                prev_close = prices_sorted[i - 1]['close'] if i > 0 else None
                
                # [김선화] 매수 당일인 경우 전일 종가가 아닌 매수 단가 대비로 당일 수익 계산
                is_buy_date = False
                if stock.get('added_at'):
                    try:
                        added_date = stock['added_at'][:10]
                        if added_date == date_str:
                            is_buy_date = True
                    except Exception:
                        pass
                
                if is_buy_date:
                    change_rate = round((close - purchase_price) / purchase_price * 100, 2) if purchase_price > 0 else 0.0
                    day_profit = (close - purchase_price) * quantity if purchase_price > 0 else 0.0
                else:
                    change_rate = round((close - prev_close) / prev_close * 100, 2) if prev_close else 0.0
                    day_profit = (close - prev_close) * quantity if prev_close else 0.0
                    
                cumulative_profit = (close - purchase_price) * quantity

                cursor.execute('''
                    INSERT INTO tr_stock_daily_history
                    (date, code, name, purchase_price, current_price, quantity, owner,
                     recorded_at, day_profit, change_rate, cumulative_profit)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ''', (date_str, code, name, purchase_price, close, quantity, owner,
                      recorded_at, day_profit, change_rate, cumulative_profit))
                inserted_total += 1

        db.commit()
        target_desc = f"{req_date} 자" if req_date else "최근 30일"
        msg = f"{target_desc} 소급 완료: {inserted_total}건 저장, {skipped_total}건 기존 데이터 유지"
        if errors:
            msg += f" / 조회 실패: {', '.join(errors)}"
        return jsonify({'success': True, 'message': msg,
                        'inserted': inserted_total, 'skipped': skipped_total, 'errors': errors})
    except Exception as e:
        return jsonify({'success': False, 'message': str(e)}), 500


@app.route('/api/history/report', methods=['GET'])
def get_history_report():
    """[김정음] 주/월/연 단위 히스토리 집계 리포트"""
    is_mysql = DATABASE_URL is not None and DATABASE_URL.startswith('mysql')
    period = request.args.get('period', 'month')

    # 인메모리 캐시 확인
    cached = _report_cache.get(period)
    if cached and (time.time() - cached[0]) < _REPORT_CACHE_TTL:
        return jsonify(cached[1])
    if period == 'month':
        period_expr = "LEFT(date, 7)" if is_mysql else "substr(date, 1, 7)"
    elif period == 'week':
        # ISO-8601 주차 기준 (_week_key_to_range와 반드시 일치해야 함)
        period_expr = (
            "DATE_FORMAT(date, '%x-W%v')"
            if is_mysql else
            "(strftime('%Y', date, '-' || ((CAST(strftime('%w', date) AS INTEGER) + 6) % 7) || ' days', '+3 days') "
            "|| '-W' || printf('%02d', ((CAST(strftime('%j', date, '-' || ((CAST(strftime('%w', date) AS INTEGER) + 6) % 7) || ' days', '+3 days') AS INTEGER) - 1) / 7) + 1))"
        )
    else:
        period_expr = "LEFT(date, 4)" if is_mysql else "substr(date, 1, 4)"
    try:
        db = get_db()
        cursor = db.cursor()
        cursor.execute(f"""
            WITH period_data AS (
                SELECT {period_expr} AS period_key, date, day_profit,
                       cumulative_profit, current_price * quantity AS portfolio_value,
                       MAX(date) OVER (PARTITION BY {period_expr}) AS last_date
                FROM tr_stock_daily_history
            )
            SELECT period_key,
                   MIN(date) AS period_start, MAX(date) AS period_end,
                   COUNT(DISTINCT date) AS trading_days,
                   ROUND(CAST(SUM(day_profit) AS DECIMAL(20,4)), 0) AS day_profit_sum,
                   ROUND(CAST(SUM(CASE WHEN date = last_date THEN cumulative_profit ELSE 0 END) AS DECIMAL(20,4)), 0) AS end_cumulative_profit,
                   ROUND(CAST(SUM(CASE WHEN date = last_date THEN portfolio_value ELSE 0 END) AS DECIMAL(20,4)), 0) AS end_portfolio_value
            FROM period_data GROUP BY period_key ORDER BY period_key DESC
        """)
        periods = [dict(row) for row in cursor.fetchall()]
        cursor.execute(f"""
            WITH period_data AS (
                SELECT {period_expr} AS period_key, owner, date, day_profit,
                       cumulative_profit, current_price * quantity AS portfolio_value,
                       MAX(date) OVER (PARTITION BY {period_expr}) AS last_date
                FROM tr_stock_daily_history
            )
            SELECT period_key, owner,
                   ROUND(CAST(SUM(day_profit) AS DECIMAL(20,4)), 0) AS day_profit_sum,
                   ROUND(CAST(SUM(CASE WHEN date = last_date THEN cumulative_profit ELSE 0 END) AS DECIMAL(20,4)), 0) AS end_cumulative_profit,
                   ROUND(CAST(SUM(CASE WHEN date = last_date THEN portfolio_value ELSE 0 END) AS DECIMAL(20,4)), 0) AS end_portfolio_value,
                   COUNT(DISTINCT date) AS trading_days
            FROM period_data GROUP BY period_key, owner ORDER BY period_key DESC, owner
        """)
        by_owner = [dict(row) for row in cursor.fetchall()]
        result = {'success': True, 'periods': periods, 'by_owner': by_owner}
        _report_cache[period] = (time.time(), result)
        return jsonify(result)
    except Exception as e:
        return jsonify({'success': False, 'message': str(e)}), 500


@app.route('/api/history/daily-chart', methods=['GET'])
def get_daily_chart():
    """[유병욱] 특정 월 또는 주의 일자별 손익 집계 (일별 차트용)"""
    month = request.args.get('month')  # "2026-05"
    week  = request.args.get('week')   # "2026-W26"
    if not month and not week:
        return jsonify({'success': False, 'message': 'month 또는 week 파라미터 필요'}), 400
    try:
        db = get_db()
        cursor = db.cursor()
        is_mysql = DATABASE_URL is not None and DATABASE_URL.startswith('mysql')
        if month:
            where_clause = "LEFT(date, 7) = ?" if is_mysql else "substr(date, 1, 7) = ?"
            params = (month,)
        else:
            start_date, end_date = _week_key_to_range(week)
            where_clause = "date >= ? AND date <= ?"
            params = (start_date, end_date)
        cursor.execute(f"""
            SELECT date, owner,
                   ROUND(CAST(SUM(day_profit) AS DECIMAL(20,4)), 0) AS day_profit_sum,
                   ROUND(CAST(SUM(cumulative_profit) AS DECIMAL(20,4)), 0) AS cum_profit,
                   ROUND(CAST(SUM(current_price * quantity) AS DECIMAL(20,4)), 0) AS portfolio_value
            FROM tr_stock_daily_history
            WHERE {where_clause}
            GROUP BY date, owner
            ORDER BY date, owner
        """, params)
        rows = [dict(r) for r in cursor.fetchall()]
        dates = sorted({r['date'] for r in rows})
        return jsonify({'success': True, 'dates': dates, 'by_owner': rows})
    except Exception as e:
        return jsonify({'success': False, 'message': str(e)}), 500


@app.route('/api/history/latest-week-key', methods=['GET'])
def get_latest_week_key():
    """[김정음] 주별 뷰 빠른 초기 로드용 — MAX(date) 인덱스 조회로 최신 week_key 반환"""
    try:
        db = get_db()
        cursor = db.cursor()
        cursor.execute("SELECT MAX(date) FROM tr_stock_daily_history")
        row = cursor.fetchone()
        if not row or not row[0]:
            return jsonify({'success': False, 'week_key': None})
        latest_date_str = row[0]
        d = _date.fromisoformat(latest_date_str)
        iso_year, iso_week, _ = d.isocalendar()
        week_key = f'{iso_year}-W{iso_week:02d}'
        start_str, end_str = _week_key_to_range(week_key)
        return jsonify({'success': True, 'week_key': week_key,
                        'period_start': start_str, 'period_end': end_str})
    except Exception as e:
        return jsonify({'success': False, 'message': str(e)}), 500


@app.route('/api/sync', methods=['POST'])
def sync_data():
    try:
        # 로컬 DB 스키마 초기화 및 무결성 보장
        init_db() 
        return jsonify({'success': True, 'added': 0, 'removed': 0, 'message': '로컬 데이터베이스 동기화 완료'})
    except Exception as e:
        return jsonify({'success': False, 'message': str(e)}), 500 


# ==============================================================================
# [김선화/김정음/김도희] 해외 주식 및 배당금 관리 API
# ==============================================================================

@app.route('/api/overseas/stocks', methods=['GET'])
def get_overseas_stocks():
    """해외 주식 보유 목록 및 평가/배당 요약 조회 (증권사 broker 필터 및 그룹핑 지원)"""
    try:
        db = get_db()
        cursor = db.cursor()
        
        target_broker = request.args.get('broker', '').strip()
        try:
            if target_broker and target_broker != 'all':
                cursor.execute("""
                    SELECT id, symbol, name, broker, quantity, purchase_price, close_price, price_change,
                           fluctuations_ratio, dividend_per_share, dividend_yield, dividend_date,
                           ex_dividend_date, exchange_rate, currency, price_date, updated_at, notes
                    FROM tr_overseas_stocks
                    WHERE broker = ?
                    ORDER BY symbol ASC, id ASC
                """, (target_broker,))
            else:
                cursor.execute("""
                    SELECT id, symbol, name, broker, quantity, purchase_price, close_price, price_change,
                           fluctuations_ratio, dividend_per_share, dividend_yield, dividend_date,
                           ex_dividend_date, exchange_rate, currency, price_date, updated_at, notes
                    FROM tr_overseas_stocks
                    ORDER BY symbol ASC, id ASC
                """)
            rows = cursor.fetchall()
        except Exception as query_err:
            err_msg = str(query_err)
            if '1054' in err_msg or 'Unknown column' in err_msg or 'no such column' in err_msg:
                init_db()
                db = get_db()
                cursor = db.cursor()
                if target_broker and target_broker != 'all':
                    cursor.execute("""
                        SELECT id, symbol, name, broker, quantity, purchase_price, close_price, price_change,
                               fluctuations_ratio, dividend_per_share, dividend_yield, dividend_date,
                               ex_dividend_date, exchange_rate, currency, price_date, updated_at, notes
                        FROM tr_overseas_stocks
                        WHERE broker = ?
                        ORDER BY symbol ASC, id ASC
                    """, (target_broker,))
                else:
                    cursor.execute("""
                        SELECT id, symbol, name, broker, quantity, purchase_price, close_price, price_change,
                               fluctuations_ratio, dividend_per_share, dividend_yield, dividend_date,
                               ex_dividend_date, exchange_rate, currency, price_date, updated_at, notes
                        FROM tr_overseas_stocks
                        ORDER BY symbol ASC, id ASC
                    """)
                rows = cursor.fetchall()
            else:
                raise query_err

        # 전체 증권사 목록 조회 (필터 버튼용)
        cursor.execute("SELECT DISTINCT broker FROM tr_overseas_stocks WHERE broker IS NOT NULL AND broker != ''")
        broker_rows = cursor.fetchall()
        all_brokers = [r.get('broker') if isinstance(r, dict) else r[0] for r in broker_rows]
        if not all_brokers:
            all_brokers = ['기본']
        
        current_rate = overseas_service.fetch_usd_krw_rate()
        
        stocks = []
        total_eval_usd = 0.0
        total_eval_krw = 0.0
        total_cost_usd = 0.0
        total_cost_krw = 0.0
        total_day_profit_usd = 0.0
        total_day_profit_krw = 0.0
        total_annual_dividend_usd = 0.0
        total_annual_dividend_krw = 0.0
        broker_eval_map = {}

        for r in rows:
            stock_id = r.get('id')
            symbol = r.get('symbol')
            name = r.get('name') or symbol
            broker = r.get('broker') or '기본'
            qty = float(r.get('quantity') or 0.0)
            purchase_price = float(r.get('purchase_price') or 0.0)
            close_price = float(r.get('close_price') or 0.0)
            price_change = float(r.get('price_change') or 0.0)
            fluct_ratio = float(r.get('fluctuations_ratio') or 0.0)
            dps = float(r.get('dividend_per_share') or 0.0)
            div_yield = float(r.get('dividend_yield') or 0.0)
            stock_rate = float(r.get('exchange_rate') or current_rate or 1350.0)
            
            # 퀀트 연산 (누적 손익 및 당일 변동 손익)
            eval_usd = round(close_price * qty, 2)
            eval_krw = round(eval_usd * stock_rate)
            cost_usd = round(purchase_price * qty, 2)
            cost_krw = round(cost_usd * stock_rate)
            profit_usd = round(eval_usd - cost_usd, 2)
            profit_krw = round(eval_krw - cost_krw)
            profit_rate = round(((close_price - purchase_price) / purchase_price * 100), 2) if purchase_price > 0 else 0.0
            
            day_profit_usd = round(price_change * qty, 2)
            day_profit_krw = round(day_profit_usd * stock_rate)

            annual_div_usd = round(dps * qty, 2)
            annual_div_krw = round(annual_div_usd * stock_rate)

            total_eval_usd += eval_usd
            total_eval_krw += eval_krw
            total_cost_usd += cost_usd
            total_cost_krw += cost_krw
            total_day_profit_usd += day_profit_usd
            total_day_profit_krw += day_profit_krw
            total_annual_dividend_usd += annual_div_usd
            total_annual_dividend_krw += annual_div_krw

            broker_eval_map[broker] = broker_eval_map.get(broker, 0.0) + eval_krw

            stocks.append({
                'id': stock_id,
                'symbol': symbol,
                'name': name,
                'broker': broker,
                'quantity': int(qty) if qty.is_integer() else qty,
                'purchase_price': purchase_price,
                'close_price': close_price,
                'price_change': price_change,
                'fluctuations_ratio': fluct_ratio,
                'eval_usd': eval_usd,
                'eval_krw': eval_krw,
                'cost_usd': cost_usd,
                'cost_krw': cost_krw,
                'profit_usd': profit_usd,
                'profit_krw': profit_krw,
                'profit_rate': profit_rate,
                'day_profit_usd': day_profit_usd,
                'day_profit_krw': day_profit_krw,
                'dividend_per_share': dps,
                'dividend_yield': div_yield,
                'expected_annual_dividend_usd': annual_div_usd,
                'expected_annual_dividend_krw': annual_div_krw,
                'dividend_date': r.get('dividend_date') or '',
                'ex_dividend_date': r.get('ex_dividend_date') or '',
                'exchange_rate': stock_rate,
                'price_date': r.get('price_date') or '',
                'updated_at': r.get('updated_at') or '',
                'notes': r.get('notes') or ''
            })

        # 종목(symbol)별 합산 요약 집계
        symbol_summary_map = {}
        for s in stocks:
            sym = s['symbol']
            if sym not in symbol_summary_map:
                symbol_summary_map[sym] = {
                    'symbol': sym,
                    'name': s['name'],
                    'close_price': s['close_price'],
                    'price_change': s['price_change'],
                    'fluctuations_ratio': s['fluctuations_ratio'],
                    'dividend_per_share': s['dividend_per_share'],
                    'dividend_yield': s['dividend_yield'],
                    'exchange_rate': s['exchange_rate'],
                    'total_quantity': 0.0,
                    'total_cost_usd': 0.0,
                    'total_cost_krw': 0.0,
                    'total_eval_usd': 0.0,
                    'total_eval_krw': 0.0,
                    'total_day_profit_usd': 0.0,
                    'total_day_profit_krw': 0.0,
                    'total_annual_dividend_usd': 0.0,
                    'total_annual_dividend_krw': 0.0,
                    'broker_list': []
                }
            item = symbol_summary_map[sym]
            item['total_quantity'] += s['quantity']
            item['total_cost_usd'] += s['cost_usd']
            item['total_cost_krw'] += s['cost_krw']
            item['total_eval_usd'] += s['eval_usd']
            item['total_eval_krw'] += s['eval_krw']
            item['total_day_profit_usd'] += s['day_profit_usd']
            item['total_day_profit_krw'] += s['day_profit_krw']
            item['total_annual_dividend_usd'] += s['expected_annual_dividend_usd']
            item['total_annual_dividend_krw'] += s['expected_annual_dividend_krw']
            item['broker_list'].append({'broker': s['broker'], 'quantity': s['quantity']})

        stock_summaries = []
        for sym, item in symbol_summary_map.items():
            tot_qty = int(item['total_quantity']) if float(item['total_quantity']).is_integer() else round(item['total_quantity'], 4)
            tot_cost_usd = round(item['total_cost_usd'], 2)
            tot_eval_usd = round(item['total_eval_usd'], 2)
            tot_cost_krw = round(item['total_cost_krw'])
            tot_eval_krw = round(item['total_eval_krw'])
            
            avg_price = round(tot_cost_usd / tot_qty, 2) if tot_qty > 0 else 0.0
            profit_usd = round(tot_eval_usd - tot_cost_usd, 2)
            profit_krw = round(tot_eval_krw - tot_cost_krw)
            profit_rate = round((profit_usd / tot_cost_usd * 100), 2) if tot_cost_usd > 0 else 0.0

            stock_summaries.append({
                'symbol': sym,
                'name': item['name'],
                'close_price': item['close_price'],
                'price_change': item['price_change'],
                'fluctuations_ratio': item['fluctuations_ratio'],
                'dividend_per_share': item['dividend_per_share'],
                'dividend_yield': item['dividend_yield'],
                'total_quantity': tot_qty,
                'avg_purchase_price': avg_price,
                'total_cost_usd': tot_cost_usd,
                'total_cost_krw': tot_cost_krw,
                'total_eval_usd': tot_eval_usd,
                'total_eval_krw': tot_eval_krw,
                'total_profit_usd': profit_usd,
                'total_profit_krw': profit_krw,
                'total_profit_rate': profit_rate,
                'total_day_profit_usd': round(item['total_day_profit_usd'], 2),
                'total_day_profit_krw': round(item['total_day_profit_krw']),
                'total_annual_dividend_usd': round(item['total_annual_dividend_usd'], 2),
                'total_annual_dividend_krw': round(item['total_annual_dividend_krw']),
                'brokers': item['broker_list']
            })

        # 평가금액 높은 순 정렬
        stock_summaries.sort(key=lambda x: x['total_eval_usd'], reverse=True)

        total_profit_usd = round(total_eval_usd - total_cost_usd, 2)
        total_profit_krw = round(total_eval_krw - total_cost_krw)
        total_profit_rate = round((total_profit_usd / total_cost_usd * 100), 2) if total_cost_usd > 0 else 0.0
        
        prev_eval_usd = total_eval_usd - total_day_profit_usd
        total_day_profit_rate = round((total_day_profit_usd / prev_eval_usd * 100), 2) if prev_eval_usd > 0 else 0.0

        avg_dividend_yield = round((total_annual_dividend_usd / total_eval_usd * 100), 2) if total_eval_usd > 0 else 0.0

        # 최근 갱신 일시 집계
        all_updated_at = [s['updated_at'] for s in stocks if s.get('updated_at')]
        last_updated_at = max(all_updated_at) if all_updated_at else ''
        all_price_dates = [s['price_date'] for s in stocks if s.get('price_date')]
        last_price_date = max(all_price_dates) if all_price_dates else ''

        summary = {
            'total_eval_usd': round(total_eval_usd, 2),
            'total_eval_krw': int(total_eval_krw),
            'total_cost_usd': round(total_cost_usd, 2),
            'total_cost_krw': int(total_cost_krw),
            'total_profit_usd': total_profit_usd,
            'total_profit_krw': total_profit_krw,
            'total_profit_rate': total_profit_rate,
            'total_day_profit_usd': round(total_day_profit_usd, 2),
            'total_day_profit_krw': int(total_day_profit_krw),
            'total_day_profit_rate': total_day_profit_rate,
            'total_annual_dividend_usd': round(total_annual_dividend_usd, 2),
            'total_annual_dividend_krw': int(total_annual_dividend_krw),
            'avg_dividend_yield': avg_dividend_yield,
            'exchange_rate': current_rate,
            'count': len(stocks),
            'brokers': all_brokers,
            'broker_breakdown': [{'broker': b, 'eval_krw': round(v)} for b, v in sorted(broker_eval_map.items())],
            'stock_summaries': stock_summaries,
            'last_updated_at': last_updated_at,
            'last_price_date': last_price_date
        }

        return jsonify({'success': True, 'stocks': stocks, 'summary': summary})
    except Exception as e:
        return jsonify({'success': False, 'message': str(e)}), 500


@app.route('/api/overseas/stocks', methods=['POST'])
def add_overseas_stock():
    """해외 주식 종목 등록 (증권사 broker 지원)"""
    try:
        data = request.get_json() or {}
        raw_symbol = data.get('symbol', '').strip().upper()
        if not raw_symbol:
            return jsonify({'success': False, 'message': '티커 심볼을 입력해 주세요.'}), 400

        broker = data.get('broker', '').strip() or '기본'
        quantity = float(data.get('quantity') or 0.0)
        purchase_price = float(data.get('purchase_price') or 0.0)
        custom_name = data.get('name', '').strip()
        notes = data.get('notes', '').strip()

        # 네이버 증권에서 상세 시세 및 배당 정보 조회
        detail = overseas_service.fetch_overseas_stock_detail(raw_symbol)
        current_rate = overseas_service.fetch_usd_krw_rate()
        now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

        symbol = detail['symbol'] if detail else raw_symbol
        name = custom_name or (detail['name'] if detail else raw_symbol)
        close_price = detail['close_price'] if detail else 0.0
        price_change = detail['price_change'] if detail else 0.0
        fluct_ratio = detail['fluctuations_ratio'] if detail else 0.0
        dps = detail['dividend_per_share'] if detail else 0.0
        div_yield = detail['dividend_yield'] if detail else 0.0
        div_date = detail['dividend_date'] if detail else ''
        ex_div_date = detail['ex_dividend_date'] if detail else ''
        price_date = detail['price_date'] if detail else ''

        db = get_db()
        cursor = db.cursor()
        
        insert_sql = """
            INSERT INTO tr_overseas_stocks (
                symbol, name, broker, quantity, purchase_price, close_price, price_change,
                fluctuations_ratio, dividend_per_share, dividend_yield, dividend_date,
                ex_dividend_date, exchange_rate, currency, price_date, updated_at, notes
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'USD', ?, ?, ?)
        """
        insert_params = (
            symbol, name, broker, quantity, purchase_price, close_price, price_change,
            fluct_ratio, dps, div_yield, div_date, ex_div_date, current_rate,
            price_date, now_str, notes
        )

        try:
            cursor.execute(insert_sql, insert_params)
            db.commit()
        except Exception as insert_err:
            err_msg = str(insert_err)
            if '1054' in err_msg or 'Unknown column' in err_msg or 'no such column' in err_msg:
                # 운영 환경 테이블 마이그레이션 자동 실행 후 1회 재시도
                init_db()
                db = get_db()
                cursor = db.cursor()
                cursor.execute(insert_sql, insert_params)
                db.commit()
            else:
                raise insert_err

        return jsonify({'success': True, 'message': f'{name}({symbol}, {broker}) 종목이 저장되었습니다.', 'symbol': symbol})
    except Exception as e:
        return jsonify({'success': False, 'message': str(e)}), 500


@app.route('/api/overseas/stocks/<int:stock_id>', methods=['PUT'])
def update_overseas_stock(stock_id):
    """해외 주식 수량/매수가/증권사/메모 수정 (id 기준)"""
    try:
        data = request.get_json() or {}
        quantity = float(data.get('quantity') or 0.0)
        purchase_price = float(data.get('purchase_price') or 0.0)
        broker = data.get('broker', '').strip() or '기본'
        name = data.get('name')
        notes = data.get('notes', '')

        db = get_db()
        cursor = db.cursor()
        if name:
            cursor.execute("UPDATE tr_overseas_stocks SET quantity = ?, purchase_price = ?, broker = ?, name = ?, notes = ? WHERE id = ?",
                           (quantity, purchase_price, broker, name, notes, stock_id))
        else:
            cursor.execute("UPDATE tr_overseas_stocks SET quantity = ?, purchase_price = ?, broker = ?, notes = ? WHERE id = ?",
                           (quantity, purchase_price, broker, notes, stock_id))
        db.commit()
        return jsonify({'success': True, 'message': '수정되었습니다.'})
    except Exception as e:
        return jsonify({'success': False, 'message': str(e)}), 500


@app.route('/api/overseas/stocks/<int:stock_id>', methods=['DELETE'])
def delete_overseas_stock(stock_id):
    """해외 주식 종목 삭제 (id 기준)"""
    try:
        db = get_db()
        cursor = db.cursor()
        cursor.execute("DELETE FROM tr_overseas_stocks WHERE id = ?", (stock_id,))
        db.commit()
        return jsonify({'success': True, 'message': '종목이 삭제되었습니다.'})
    except Exception as e:
        return jsonify({'success': False, 'message': str(e)}), 500


@app.route('/api/overseas/stocks/refresh', methods=['POST'])
def refresh_overseas_stocks():
    """모든 해외 주식의 종가 및 배당정보 즉시 갱신"""
    try:
        db = get_db()
        res = overseas_service.update_all_overseas_stocks(db)
        return jsonify({'success': True, 'result': res, 'message': f"해외주식 {res['updated']}개 종목 시세/배당 갱신 완료"})
    except Exception as e:
        return jsonify({'success': False, 'message': str(e)}), 500


@app.route('/api/overseas/search', methods=['GET'])
def search_overseas():
    """해외 주식 티커/종목명 검색 자동완성"""
    q = request.args.get('q', '').strip()
    if not q:
        return jsonify({'success': True, 'items': []})
    items = overseas_service.search_overseas_stock(q)
    return jsonify({'success': True, 'items': items})


# ------------------------------------------------------------------------------
# 배당금 수령 내역 관리 API
# ------------------------------------------------------------------------------

@app.route('/api/overseas/dividends', methods=['GET'])
def get_dividend_history():
    """배당금 수령 내역 및 연도별/월별 통계 조회"""
    try:
        db = get_db()
        cursor = db.cursor()
        cursor.execute("""
            SELECT id, symbol, name, broker, market_type, payment_date, amount_gross,
                   amount_net, currency, exchange_rate, amount_net_krw, notes, created_at
            FROM tr_dividend_history
            ORDER BY payment_date DESC, id DESC
        """)
        rows = cursor.fetchall()
        
        current_year = str(datetime.now().year)
        this_year_net_krw = 0.0
        this_year_net_usd = 0.0
        all_time_net_krw = 0.0
        monthly_map = {}

        dividends = []
        for r in rows:
            div_id = r.get('id')
            symbol = r.get('symbol') or ''
            name = r.get('name') or symbol
            broker = r.get('broker') or '기본'
            m_type = r.get('market_type') or 'OVERSEAS'
            pay_date = r.get('payment_date') or ''
            gross = float(r.get('amount_gross') or 0.0)
            net = float(r.get('amount_net') or 0.0)
            curr = r.get('currency') or 'USD'
            rate = float(r.get('exchange_rate') or 0.0)
            net_krw = float(r.get('amount_net_krw') or (net * rate if curr == 'USD' else net))

            all_time_net_krw += net_krw
            if pay_date.startswith(current_year):
                this_year_net_krw += net_krw
                if curr == 'USD':
                    this_year_net_usd += net

            month_key = pay_date[:7] if len(pay_date) >= 7 else '기타'
            monthly_map[month_key] = monthly_map.get(month_key, 0.0) + net_krw

            dividends.append({
                'id': div_id,
                'symbol': symbol,
                'name': name,
                'broker': broker,
                'market_type': m_type,
                'payment_date': pay_date,
                'amount_gross': gross,
                'amount_net': net,
                'currency': curr,
                'exchange_rate': rate,
                'amount_net_krw': round(net_krw),
                'notes': r.get('notes') or '',
                'created_at': r.get('created_at') or ''
            })

        summary = {
            'this_year': current_year,
            'this_year_net_krw': round(this_year_net_krw),
            'this_year_net_usd': round(this_year_net_usd, 2),
            'all_time_net_krw': round(all_time_net_krw),
            'monthly_breakdown': [{'month': k, 'amount_krw': round(v)} for k, v in sorted(monthly_map.items(), reverse=True)],
            'count': len(dividends)
        }

        return jsonify({'success': True, 'dividends': dividends, 'summary': summary})
    except Exception as e:
        return jsonify({'success': False, 'message': str(e)}), 500


@app.route('/api/overseas/dividends', methods=['POST'])
def add_dividend_record():
    """배당금 수령 내역 등록"""
    try:
        data = request.get_json() or {}
        symbol = data.get('symbol', '').strip().upper()
        name = data.get('name', '').strip() or symbol
        broker = data.get('broker', '').strip() or '기본'
        payment_date = data.get('payment_date', '').strip() or datetime.now().strftime('%Y-%m-%d')
        amount_gross = float(data.get('amount_gross') or 0.0)
        amount_net = float(data.get('amount_net') or 0.0)
        currency = data.get('currency', 'USD').strip().upper()
        exchange_rate = float(data.get('exchange_rate') or 0.0)
        market_type = data.get('market_type', 'OVERSEAS')
        notes = data.get('notes', '').strip()

        if exchange_rate <= 0:
            exchange_rate = overseas_service.fetch_usd_krw_rate() if currency == 'USD' else 1.0

        amount_net_krw = round(amount_net * exchange_rate) if currency == 'USD' else round(amount_net)
        now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

        db = get_db()
        cursor = db.cursor()
        insert_sql = """
            INSERT INTO tr_dividend_history (
                symbol, name, broker, market_type, payment_date, amount_gross,
                amount_net, currency, exchange_rate, amount_net_krw, notes, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """
        insert_params = (
            symbol, name, broker, market_type, payment_date, amount_gross,
            amount_net, currency, exchange_rate, amount_net_krw, notes, now_str
        )

        try:
            cursor.execute(insert_sql, insert_params)
            db.commit()
        except Exception as insert_err:
            err_msg = str(insert_err)
            if '1054' in err_msg or 'Unknown column' in err_msg or 'no such column' in err_msg:
                init_db()
                db = get_db()
                cursor = db.cursor()
                cursor.execute(insert_sql, insert_params)
                db.commit()
            else:
                raise insert_err

        return jsonify({'success': True, 'message': f'{name} 배당금({amount_net} {currency}) 내역이 등록되었습니다.'})
    except Exception as e:
        return jsonify({'success': False, 'message': str(e)}), 500


@app.route('/api/overseas/dividends/<int:dividend_id>', methods=['DELETE'])
def delete_dividend_record(dividend_id):
    """배당금 수령 내역 삭제"""
    try:
        db = get_db()
        cursor = db.cursor()
        cursor.execute("DELETE FROM tr_dividend_history WHERE id = ?", (dividend_id,))
        db.commit()
        return jsonify({'success': True, 'message': '배당 내역이 삭제되었습니다.'})
    except Exception as e:
        return jsonify({'success': False, 'message': str(e)}), 500


# [김선화/김도희] 해외 주식 매일 오전 종가/배당 자동 갱신 스케줄러 기동
try:
    overseas_service.start_overseas_daily_scheduler(_new_db_conn)
except Exception as _sc_err:
    print(f"[김선화] 해외주식 스케줄러 기동 경고: {_sc_err}")


def auto_snapshot_scheduler():
    """[김선화] 매일 애프터마켓 마감 후(20:10) 자동 스냅샷 기록 스케줄러"""
    print("[김선화] 자동 스냅샷 스케줄러 가동 중 (평일 20:10 예정)")
    while True:
        try:
            now = datetime.now()
            # 평일(0-4: 월-금)이고 20:10분인 경우 실행 (애프터마켓 최종가 반영)
            if now.weekday() < 5 and now.hour == 20 and now.minute == 10:
                print(f"[김선화] {now.strftime('%Y-%m-%d')} 애프터마켓 마감 자동 스냅샷 실행 중...")
                with app.app_context():
                    # 내부 함수 호출 (API 로직 재사용)
                    try:
                        conn = _new_db_conn()
                        cursor = conn.cursor()
                        cursor.execute("SELECT code, name, purchase_price, quantity, owner, added_at, today_buy_date, today_buy_qty, today_buy_price FROM tr_my_stocks WHERE type = 'portfolio'")
                        stocks = [dict(row) for row in cursor.fetchall()]
                        
                        if stocks:
                            with ThreadPoolExecutor(max_workers=10) as executor:
                                details = list(executor.map(lambda s: get_portfolio_details(s['code']), stocks))
                            
                            today = now.strftime('%Y-%m-%d')
                            recorded_at = now.isoformat()
                            
                            for i, stock in enumerate(stocks):
                                detail = details[i] if details[i] else {}
                                current_price = detail.get('current_price', 0)
                                prev_price = detail.get('prev_price', 0)
                                quantity = stock['quantity']
                                purchase_price = stock['purchase_price']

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
                            conn.commit()
                            print(f"[김선화] {today} 자동 스냅샷 기록 완료 ({len(stocks)}개 종목)")
                        conn.close()
                    except Exception as ex:
                        print(f"[김선화] 자동 스냅샷 실패: {ex}")
                
                # 1분간 대기하여 중복 실행 방지
                time.sleep(65)
            
            # 30초마다 체크
            time.sleep(30)
        except Exception as e:
            print(f"[김선화] 스케줄러 루프 오류: {e}")
            time.sleep(60)

if __name__ == '__main__':
    init_db()  # [김정음] 스타트업 시 DB 초기화 보장
    
    # [김선화] 자동 스케줄러 쓰레드 시작
    scheduler_thread = threading.Thread(target=auto_snapshot_scheduler, daemon=True)
    scheduler_thread.start()
    
    app.run(debug=False, threaded=True, host='0.0.0.0', port=5002)
