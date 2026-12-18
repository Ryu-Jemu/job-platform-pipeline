# job-platform-pipeline

- **한 줄 요약**: 4개 채용 플랫폼 공고 수집·유사도 중복 통합 및 직무 트렌드 ETL 파이프라인
- **수행 시기 / 형태**: `2026.10` · 개인 프로젝트 (아키텍처·정합성 검증 주도, Claude 구현 보조)
- **핵심 스택**: `Airflow` · `PostgreSQL` · `Python`

## 서비스 시연 및 실행 화면

| CareerRadar 통합 직무 트렌드 대시보드 | 중복 통합 공고 검색 · 원천 플랫폼 다중 링크 |
| :---: | :---: |
| <img src="docs/images/careerradar-overview.png" width="400" alt="CareerRadar 채용 공고 통합 대시보드 개요" /> | <img src="docs/images/careerradar-search.png" width="400" alt="CareerRadar 공고 검색 및 플랫폼 링크 보존 화면" /> |
| **Airflow 수집 · 정제 · 중복 통합 DAG 실행 완료** | **직무 · 기술 스택 수요 분포 집계 차트** |
| <img src="docs/images/airflow-run-success.png" width="400" alt="Airflow ETL DAG 전체 태스크 성공 화면" /> | <img src="docs/images/eda-technologies.png" width="400" alt="채용 시장 기술 스택 수요 집계 시각화" /> |

## 내 역할 및 수행 작업
- **역할**: 4개 채용 플랫폼 수집 어댑터, Raw/Clean 멱등 스키마, `pg_trgm` 유사도 중복 통합 엔진, Airflow DAG 및 CareerRadar 정적 웹 탐색기 단독 설계·구현
- **수행 작업**
  - **호스트별 속도 제한 수집기 및 원본 보존(`src/`, `airflow/dags/`)**: 4개 플랫폼 어댑터에 호스트 간격 제한·지수 백오프를 적용하고 `raw` 원본 JSON 페이로드를 분리 적재
  - **기업명 블로킹 · `pg_trgm` 중복 통합 엔진(`src/dedup.py`, `sql/`)**: 법인 표기 정규화 블로킹 + GIN 인덱스 제목 유사도(`τ = 0.55`) + 마감일·지역 호환 + 직무 충돌 제외 규칙 구현
  - **직무·기술 수요 마트 및 정적 탐색 웹(`CareerRadar`) 빌드**: 정제·통합 데이터를 직무·경력·기술 스택 마트로 집계하고 반응형 검색 UI 자동 생성

## 핵심 기능
- **교차 게시 중복 공고 정밀 통합**: 동일 공고가 여러 채용 플랫폼에 중복 등록된 사례를 식별해 대표 공고로 묶되 각 원천 플랫폼 지원 링크는 전량 보존(단일 수집 스냅샷 기준)
- **원본(`raw`)·정제(`clean`)·통합(`posting_canonical`) 3계층 분리**: 파서 규칙이나 유사도 임계값 변경 시 외부 사이트 재크롤링 없이 내부 저장 페이로드만으로 전량 재계산 지원

```mermaid
flowchart LR
    Src["4개 채용 플랫폼 (호스트 속도 제한)"] --> Raw["PostgreSQL raw (원본 페이로드 보존)"]
    Raw --> Clean["clean (다형성 학력·경력 정규화)"]
    Clean --> Dedup["기업명 블로킹 · pg_trgm(τ=0.55) · 직무 충돌 제외"]
    Dedup --> Mart["직무·기술 수요 마트 및 CareerRadar 탐색 웹"]
```

## 문제 해결 과정 및 성과
- **교차 게시 중복 통합 시 동일 기업 타 직무 오병합 방지**
  - **문제 및 원인**: 기업명과 제목 유사도만으로 병합할 경우 같은 회사의 프론트엔드/백엔드 또는 시니어/주니어 동시 채용 공고가 하나로 오병합되는 문제 확인
  - **해결 과정**: 정규화 기업명 블로킹 위에서 `pg_trgm` 제목 유사도(`τ = 0.55`), 마감일 차이(`NULL` 또는 `3일 이내`), 직무·직급 충돌 제외 규칙을 결합
  - **검증 및 성과**: 4개 플랫폼 원천 공고 **`4,964건`을 고유 대표 공고 `4,571건`으로 정밀 통합**하고 임계값(`τ = 0.40 ~ 1.0`) 민감도 표 및 표본 검수 리포트 확보
- **다형성 중첩 JSON 학력·경력 파싱 누락 복구 및 재실행 멱등성 달성**
  - **문제 및 원인**: 플랫폼별 학력·경력 필드가 문자열·중첩 객체로 혼재해 누락이 발생하고, 재실행 시 Upsert와 중복 그룹 재계산이 섞이면 행 중복 위험 발생
  - **해결 과정 및 성과**: 다형성 파서 보완 후 외부 재수집 없이 `raw` `4,964건` 전량을 즉시 재처리 복구했으며, Upsert·중복 그룹 트랜잭션 분리로 **연속 재실행 시 7개 핵심 테이블 행 수 증가 `0건`** 및 SQL·`pandas` 교차 집계 100% 일치 검증

## 빠른 실행
```bash
docker compose up -d
pytest
```

## 디렉터리 구조
```text
├── airflow/dags/   # 수집 · 정규화 · 중복 통합 · 직무 집계 Airflow DAG
├── src/            # 플랫폼별 어댑터 · 다형성 파서 · pg_trgm(τ=0.55) 중복 통합 엔진
├── sql/            # raw·clean·posting_canonical 스키마 및 GIN 인덱스 DDL
└── docs/ · reports/# CareerRadar 실행 캡처 · Airflow 성공 로그 · EDA 분석 리포트
```
