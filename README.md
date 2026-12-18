# job-platform-pipeline

> 4개 채용 플랫폼 공고 수집·유사도 중복 통합 및 직무 트렌드 ETL 파이프라인

- **수행 시기 / 형태**: `2026.10` · 개인 (분석 설계·통합 기준·검증 주도, Claude 구현 보조)
- **핵심 스택**: `Airflow` · `PostgreSQL` · `Python`

![CareerRadar 데스크톱 실행 화면](docs/images/careerradar-desktop.png)

## 핵심 기능
- **다중 채용 플랫폼 증분·전수 수집 자동화**: 사람인·잡코리아·인크루트·링커리어 공통 어댑터, 호스트별 동시성 제한·지수 백오프(`Retry-After`) 및 Airflow `수집 → 정제 → 중복 통합 → 품질 검사` DAG 구성
- **원천 보존형 유사도 중복 통합**: 기업명 정규화·`pg_trgm` 제목 유사도·지역/마감 호환 규칙으로 교차 게시 공고 `4,964건`을 `4,571건`으로 통합하고 원천별 이동 링크 보존
- **직무별(BE·DA·DE) 기술 트렌드 EDA 및 정적 웹 탐색기**: 직무별 기술 Lift·집중도 SQL/통계 분석 노트북 및 무서버 필터링·CSV 내보내기 웹 UI(`web/index.html`) 자동 빌드

## 아키텍처
```mermaid
flowchart LR
    Sources["4개 채용 원천"] --> Collect["동시 수집 · 백오프"]
    Airflow["Airflow DAG"] -. "주기 실행" .-> Collect
    Collect --> Raw[("PostgreSQL · 원본")]
    Raw --> Transform["정규화 · pg_trgm 중복 통합 · 품질 검사"]
    Transform --> Clean[("통합 공고 · 시간별 관측")]
    Clean --> EDA["ETL·EDA 노트북 · 정적 웹 빌드"]
```

## 핵심 트러블슈팅 및 검증
- **비정형 JSON 학력 필드 유입 파싱 중단 및 원본 재처리**
  - **원인**: 특정 플랫폼 응답에서 학력 항목이 단일 문자열 대신 중첩 JSON 객체로 유입되어 정제 단계 타입 오류 발생
  - **해결**: 원본(`raw`)과 정제(`clean`) 계층 분리 설계를 활용해 다형성 필드 파서를 보완한 뒤 재수집 없이 보존 원본 전량을 재처리해 복구
- **재실행 멱등성(Idempotency) 및 집계 교차 검증**
  - **검증**: `(platform, posting_id)` Upsert 키 기반으로 동일 원본 재적재 시 7개 테이블 행 수 증가 `0건`을 확인하고, SQL 집계와 pandas 분석 수치 일치 및 오프라인 단위·DAG 테스트 통과 확인 ([설계 문서](docs/DESIGN.md) · [운영 문서](docs/RUNBOOK.md))

## 빠른 실행
```sh
python -m pip install -r requirements.txt
PYTHONPATH=src python -m unittest discover -s tests -v
PYTHONPATH=src python tests/test_dag.py
# 저장된 정적 결과 즉시 열람: web/index.html
```

## 디렉터리 구조
```text
├── src/ · sql/                  # 플랫폼별 수집 어댑터·정규화·pg_trgm 중복 통합·분석 쿼리
├── airflow/                     # Airflow DAG 및 Docker Compose 실행 구성
├── job_platform_integrated.ipynb # ETL → EDA 전 과정 통합 분석 노트북
├── web/                         # 정적 공고 탐색·필터·CSV 다운로드 웹 화면
└── tests/ · docs/               # 오프라인 회귀 테스트 및 설계·운영 문서
```
