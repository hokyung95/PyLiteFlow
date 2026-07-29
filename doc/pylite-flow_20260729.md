# 📄 SOFTWARE DESIGN & OPERATIONS DOCUMENT (PyLiteFlow)

## 프로젝트명: PyLiteFlow (Lightweight DAG Workflow Scheduler)
* **버전**: v5.0.0
* **작성일**: 2026-07-29
* **문서 유형**: 시스템 종합 설계서, 작업 이력서 및 운용 가이드

---

## 1. 프로젝트 개요 (Overview)

PyLiteFlow는 Apache Airflow의 핵심 동작 원리(DAG, Task Dependency, Execution Engine, Metadata State, Cron Trigger)를 모방하여 구축된 **경량화된 Python 파이프라인 스케줄러 시스템**입니다.

### 주요 특징
* **Zero Heavy Infrastructure**: Celery, Redis, RabbitMQ 등 외부 인프라 없이 **Python 표준 라이브러리 및 최소 패키지만으로 동작**.
* **SQLite 기반 Persistence**: DAG Run, Task Instance 실행 상태/결과/로그뿐만 아니라 웹 UI/API로 등록된 동적 파이썬 Task 코드를 영구 보관.
* **APScheduler 기반 Cron Trigger**: Cron 표현식(`* * * * *`, `*/3 * * * *` 등)을 통한 자동 주기 정각 실행.
* **Streamlit 기반 모니터링 대시보드**:
  * 📌 등록된 DAG 목록 요약 및 DAG별 필터링 기능
  * 🌐 Graphviz 기반 DAG 의존성 토폴로지 및 실행 상태 시각화
  * 🔄 5초 주기 실시간 자동 새로고침 (Auto-Refresh)
  * ➕ 웹 UI를 통한 동적 파이썬 Task/DAG 등록 및 즉시 실행
* **FastAPI 기반 REST API**: 외부 시스템 연동 및 HTTP 트리거/동적 등록 지원.

---

## 2. 전체 시스템 아키텍처 (Architecture)

```mermaid
graph TD
    UI[Streamlit Dashboard Web App] -->|HTTP / Direct Call| CORE[PyLiteScheduler Engine]
    API[FastAPI REST Server] -->|HTTP / BackgroundTasks| CORE
    
    subgraph PyLiteFlow Core Engine
        CORE -->|DAG Cycle Check| DAG_VAL[Kahn's Topological Validator]
        CORE -->|Cron Trigger| CRON[APScheduler CronEngine]
        CORE -->|ThreadPool Execution| EXEC[PersistentExecutor]
    end
    
    EXEC -->|Task Log Capture| LOG[io.StringIO Log Stream]
    CORE <-->|State & Code Persistence| DB[(pyliteflow.db SQLite)]
```

### 구성 요소별 역할
| 모듈명 | 주요 역할 및 기능 |
| :--- | :--- |
| `pyliteflow_core.py` | `TaskState`, `DatabaseManager`, `BaseOperator`, `PythonOperator`, `DAG`, `PersistentExecutor`, `PyLiteScheduler` 핵심 도메인 및 실행 엔진 |
| `dashboard.py` | Streamlit 기반 실시간 파이프라인 모니터링, DAG Graphviz 시각화, 5초 자동 새로고침, 동적 Task/DAG 등록 웹 UI |
| `api_server.py` | FastAPI 기반 RESTful API 서버 (DAG 조회, 동적 등록, 트리거, Run 이력 조회) |
| `example_dag.py` | 기본 제공 샘플 파이프라인 (`extract >> transform >> load`) |
| `test_pyliteflow.py` | 순환 검증, 성공 실행, 실패 연쇄, 스케줄러 검증 자동화 테스트 모듈 |

---

## 3. 데이터베이스 schema 구조 (Database Schema)

PyLiteFlow는 SQLite3 데이터베이스(`pyliteflow.db`)를 사용하여 시스템 메타데이터 및 동적 코드를 관리합니다.

### 1) `dag_runs` (DAG 실행 이력)
```sql
CREATE TABLE IF NOT EXISTS dag_runs (
    run_id TEXT PRIMARY KEY,
    dag_id TEXT NOT NULL,
    state TEXT NOT NULL,
    start_time TEXT,
    end_time TEXT
);
```

### 2) `task_instances` (Task 실행 상태 및 로그)
```sql
CREATE TABLE IF NOT EXISTS task_instances (
    task_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    dag_id TEXT NOT NULL,
    state TEXT NOT NULL,
    start_time TEXT,
    end_time TEXT,
    result TEXT,
    error_message TEXT,
    log_content TEXT,
    PRIMARY KEY (task_id, run_id)
);
```

### 3) `registered_dags` (등록된 DAG 메타데이터)
```sql
CREATE TABLE IF NOT EXISTS registered_dags (
    dag_id TEXT PRIMARY KEY,
    schedule_interval TEXT,
    created_at TEXT
);
```

### 4) `registered_tasks` (동적 Task 소스코드)
```sql
CREATE TABLE IF NOT EXISTS registered_tasks (
    dag_id TEXT NOT NULL,
    task_id TEXT NOT NULL,
    upstream_task_id TEXT,
    python_code TEXT,
    PRIMARY KEY (dag_id, task_id)
);
```

---

## 4. 핵심 구현 및 기술적 보완 사항 (Implementation Details)

### 1) DAG 순환 의존성 검증 (Cycle Detection)
* Kahn의 위상 정렬(Topological Sort) 알고리즘을 사용해 DAG 선언 시 순환 의존성이 존재하면 즉시 `ValueError`를 발생시켜 교착 상태를 방지합니다.

### 2) 격리된 로깅 및 실패 연쇄 처리 (Persistent Executor)
* `io.StringIO`와 `logging.StreamHandler`를 결합하여 각 Task 실행 시 발생하는 표준 로그를 독립적으로 캡처하여 SQLite에 저장합니다.
* 상위 Task(`upstream`)가 실패하면 하위 Task(`downstream`)는 자동으로 `FAILED` 상태로 처리되고 사유가 로그에 남습니다.

### 3) 동적 DAG 영구 저장 및 자동 복원 (Dynamic DAG Persistence)
* 웹 UI 또는 REST API를 통해 작성된 파이썬 함수 코드와 DAG 스케줄은 DB에 저장되며, 서버가 재시작되더라도 스케줄러 초기화 시 자동으로 복원되어 정해진 Cron 주기에 맞게 실행됩니다.

### 4) SQLite 동시성 타임아웃 강화
* 백그라운드 스케줄러 스레드와 웹 UI가 동시에 DB에 접근할 때 발생하는 `database is locked` 예외를 방지하기 위해 `sqlite3.connect(db_path, timeout=30.0)` 설정을 기본 적용했습니다.

---

## 5. 작업 진행 및 실증 검증 이력 (History & Verification)

1. **가상환경 구성**: Python 3.10 기반 `.venv` 구성 및 `requirements.txt` 의존성 패키지(`apscheduler`, `fastapi`, `uvicorn`, `streamlit`, `pandas`, `pydantic`) 설치.
2. **코어 모듈 구축**: SDD 명세 기반 `pyliteflow_core.py` 및 `test_pyliteflow.py` 구축 후 단위 테스트 통과.
3. **Streamlit 대시보드 구축**:
   * 등록된 DAG 요약 테이블 및 DAG별 조회 필터 적용
   * Graphviz 기반 Left-to-Right DAG 구조 및 상태 시각화 (`st.graphviz_chart`)
   * 5초 주기 실시간 Auto-Refresh 레이아웃 적용
   * 동적 파이썬 Task/DAG 웹 등록 폼 적용
4. **REST API 구축**: FastAPI 기반 `/api/v1/dags/register` 등 RESTful 엔드포인트 구현.
5. **Cron 스케줄 자동 트리거 검증**:
   * minutely cron (`* * * * *`) 및 3분 주기 cron (`*/3 * * * *`, `my_dynamic_pipeline33`) 등록 후 정각 자동 트리거 실증 완료.

---

## 6. 운용 및 실행 가이드 (Operations Guide)

### 가상환경 활성화 (PowerShell)
```powershell
.\.venv\Scripts\Activate.ps1
```

### 1) 단위 및 통합 테스트 실행
```powershell
.\.venv\Scripts\python.exe test_pyliteflow.py
```

### 2) 샘플 파이프라인 수동 실행
```powershell
.\.venv\Scripts\python.exe example_dag.py
```

### 3) Streamlit 모니터링 대시보드 실행
```powershell
.\.venv\Scripts\streamlit.exe run dashboard.py
```
* **대시보드 URL**: [http://localhost:8501](http://localhost:8501)

### 4) FastAPI REST API 서버 실행
```powershell
.\.venv\Scripts\uvicorn.exe api_server:app --reload
```
* **API 문서 (Swagger UI)**: [http://localhost:8000/docs](http://localhost:8000/docs)
