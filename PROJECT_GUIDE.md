# Jonathan's Coffee House — 기술 명세 (Technical Specs)

> [!IMPORTANT]
> 에이전트 페르소나, 직급 체계 및 전사 운영 규칙은 루트의 [CLAUDE.md](../CLAUDE.md)를 준수한다. 본 파일(`PROJECT_GUIDE.md`)은 인원 정보 없이 프로젝트별 기술 명령어 및 파일 참조용으로만 활용하며, Claude Code가 자동으로 불러오지 않으므로 이 폴더에서 작업 시작 시 직접 참조한다.

## 1. 빌드 및 실행 명령어 (Build & Run)

- **메인 시스템 실행 (Gunicorn 재구동)**: `./coffee_house_start.sh`
- **최신화 후 재구동 (Pull & Restart)**: `./coffee_house_reset.sh`
- **메인 시스템 종료 (Gunicorn 중지)**: `./coffee_house_stop.sh`
- **데이터 수집 파이프라인**: `python data_collect.py`
- **DART 공시 일괄 수집**: `python collect_disclosures.py --days 30` (최근 N일간 시장 전체 공시 수집)
- **드라이브 백업 동기화**: `python drive_sync.py`
- **내일의 공략주 선정 파이프라인** (5단계: ①DART 재무 수집 ②시장별 50개 선별 ③100종목 뉴스·공시 검색 ④점수화·순위 ⑤시장별 TOP 10 화면 표시. 프로세스 수정 시 조정 단계를 먼저 명시 — 개발2팀 김희선·김도희 담당. 상세 절차·점수 공식은 [추천종목_선정_작업지침서.md](추천종목_선정_작업지침서.md) 참조):
  - **평일 자동 실행**: crontab 평일 20:30 `python auto_pipeline.py` (시가총액 보정 → `run_pipeline.py` → 한 줄 요약 적재, 최신 원본 엑셀 자동 선택, 휴장일 건너뜀, 로그 `pipeline.log`). 수동 즉시 실행은 `python auto_pipeline.py --force`
  - **대화 선정 (AI 분석)**: "선정 작업 진행하자" 요청 시 AI가 대화에서 뉴스·공시를 읽고 `results/ai_qualitative_scores.json` 작성 → `python process_final_recommendations.py --ai_scores results/ai_qualitative_scores.json`. 자동 집계는 AI API를 쓰지 않고 키워드 점수만 사용
  - **일괄 실행 (수동)**: `python run_pipeline.py --source_file results/kospi,kosdaq_all_<날짜_시간>.xlsx`
  - 단계별 실행 시:
    1. `python filter_financial_top20.py --source_file <엑셀경로>` — 하드 필터 + 시장별 정량 점수 → `results/financial_kospi_top30.json`, `results/financial_kosdaq_top30.json`
    2. `python collect_top20_context.py` — 100개 후보 뉴스·DART 공시·추세·수급 수집 → `results/pool_context_top20.json`
    3. `python process_final_recommendations.py` — 정성 보정 후 KOSPI/KOSDAQ 각 TOP 10 선발 → `trade.db`·MySQL `tr_audit_recommendations` 적재 + `results/sector_recommendations.json` 생성

> [!NOTE]
> 시스템 내 AI API(Gemini) 직접 호출 기능은 제거되었습니다. AI 분석은 앱 내부가 아닌 별도 프롬프트를 통해서만 수행합니다.

## 2. 테스트 및 검증 (Tests)

- **수집 데이터 유효성 검사**: `python data_collect.py --test`
- **주문 로직 안정성 테스트 (권보성 담당)**: `pytest tests/trading/`

## 3. 프로젝트 파일 참조 (Reference)

| 파일 | 설명 |
|------|------|
| `trade.py` | 메인 트레이딩 애플리케이션 |
| `collect_disclosures.py` | DART 일괄 공시 수집 모듈 (AI-Free) |
| `data_collect.py` | 시장 데이터 수집 파이프라인 |
| `drive_sync.py` | Google Drive 백업 동기화 |
| `run_pipeline.py` | 내일의 공략주 마스터 실행기 (아래 3개 단계 순차 실행) |
| `filter_financial_top20.py` | 공략주 2단계 — 하드 필터 + 시장별 독립 정량 점수, KOSPI/KOSDAQ 각 50종목 선출 |
| `collect_top20_context.py` | 공략주 3단계 — 100개 후보 뉴스·DART 공시·이평선 이격도·외인/기관 수급 수집 |
| `process_final_recommendations.py` | 공략주 4·5단계 — 뉴스·공시·추세/수급 보정, 시장별 TOP 10 선발 및 DB/JSON 적재 |
| `pool_naver_data.py` | 추천종목 파이프라인 전용 네이버 크롤러 (모바일 JSON API 사용). `get_all_naver_data.py`(trade.py용)와는 별개 모듈 |
| `pool_collect.py` | (구 방식) Pool 구성. 현 공략주 파이프라인에서는 미사용이나 `trade.py`의 `/api/results/collect_pool` 라우트가 아직 호출 |
| `select_top_10.py`, `audit_save.py`, `pool_save.py` | (구 방식) 뉴스·공시 수집 / DB 적재 / Pool 수동 저장. 현 공략주 파이프라인에서는 미사용 |
| `Report/` | 추천종목 선정 로직 정의서 및 실행 절차 문서 (구 `cowork/Report/`, 개발2팀 이관) |
| `results/` | 분석 결과 저장 폴더 |
| `docs_cache/` | 수집된 공시 데이터 캐시 |

## 4. 환경 관리 원칙 (Local)

- **보존 대상**: `results/`, `docs_cache/`
- **삭제 대상**: 작업 중 생성한 임시 `.py` 스크립트 및 디버깅용 로그 파일
