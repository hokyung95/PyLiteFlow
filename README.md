# 📄 SOFTWARE DESIGN DOCUMENT (SDD)

## 프로젝트명: PyLiteFlow (Lightweight DAG Workflow Scheduler)
**버전**: v5.0  
**작성일**: 2026-07-29  

---

## 1. 프로젝트 개요 (Overview)
* **목적**: Apache Airflow의 핵심 동작 원리(DAG, Task Dependency, Execution Engine, Metadata State, Cron Trigger)를 모방하여 구축한 경량화된 Python 파이프라인 스케줄러 시스템.
* **주요 목표**:
  * 외부 무거운 인프라(Celery, Redis 등) 없이 **Python 표준 라이브러리와 핵심 패키지만으로 동작**.
  * `Task`, `DAG`, `Operator`, `PersistentExecutor`, `PyLiteScheduler` 등 핵심 도메인 및 실행 엔진 제공.
  * **SQLite 기반 Persistence**: DAG Run 및 Task Instance 실행 상태/결과/로그 저장.
  * **APScheduler 기반 Cron Trigger**: Cron 표현식을 통한 자동 주기 실행.
  * **Streamlit 기반 모니터링 대시보드**: UI를 통한 실시간 실행 이력 및 로그 모니터링.
  * **FastAPI 기반 REST API**: 외부 시스템 연동 및 웹 API를 통한 Ad-hoc 트리거 지원.

---

## 2. 전체 시스템 아키텍처
[ Web UI (Streamlit) ]      [ External System / CLI ]
|                            |
v                            v
(pyliteflow.db) <====== [ FastAPI REST Server ]
^                            |
|                            v
+-------------------------------------------------------+
|  PyLiteScheduler (APScheduler Cron Engine)             |
|                                                       |
|  [ DAG ] ---> [ BaseOperator / PythonOperator ]       |
|                     |                                 |
|             [ PersistentExecutor ] (ThreadPool)       |
+-------------------------------------------------------+


---

## 3. 핵심 코어 모듈 (`pyliteflow_core.py`)

```python
import sqlite3
import time
import uuid
import logging
import io
import traceback
from abc import ABC, abstractmethod
from enum import Enum
from typing import Callable, List, Set, Any, Optional, Dict
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor

from apscheduler.schedulers.background import BackgroundScheduler
from apscheduler.triggers.cron import CronTrigger

# ==========================================
# 1. State & Database Manager
# ==========================================

class TaskState(Enum):
    PENDING = "PENDING"
    RUNNING = "RUNNING"
    SUCCESS = "SUCCESS"
    FAILED = "FAILED"
    SKIPPED = "SKIPPED"


class DatabaseManager:
    """SQLite 연결 및 쿼리 관리"""
    def __init__(self, db_path: str = "pyliteflow.db"):
        self.db_path = db_path
        self._init_db()

    def get_connection(self):
        return sqlite3.connect(self.db_path)

    def _init_db(self):
        with self.get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute("""
            CREATE TABLE IF NOT EXISTS dag_runs (
                run_id TEXT PRIMARY KEY,
                dag_id TEXT NOT NULL,
                state TEXT NOT NULL,
                start_time TEXT,
                end_time TEXT
            )
            """)
            cursor.execute("""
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
            )
            """)
            conn.commit()

    def log_dag_start(self, run_id: str, dag_id: str):
        with self.get_connection() as conn:
            conn.cursor().execute(
                "INSERT INTO dag_runs (run_id, dag_id, state, start_time) VALUES (?, ?, ?, ?)",
                (run_id, dag_id, TaskState.RUNNING.value, datetime.now().isoformat())
            )
            conn.commit()

    def log_dag_end(self, run_id: str, state: TaskState):
        with self.get_connection() as conn:
            conn.cursor().execute(
                "UPDATE dag_runs SET state = ?, end_time = ? WHERE run_id = ?",
                (state.value, datetime.now().isoformat(), run_id)
            )
            conn.commit()

    def create_task_instance(self, run_id: str, dag_id: str, task_id: str):
        with self.get_connection() as conn:
            conn.cursor().execute(
                "INSERT OR REPLACE INTO task_instances (task_id, run_id, dag_id, state) VALUES (?, ?, ?, ?)",
                (task_id, run_id, dag_id, TaskState.PENDING.value)
            )
            conn.commit()

    def update_task_start(self, run_id: str, task_id: str):
        with self.get_connection() as conn:
            conn.cursor().execute(
                "UPDATE task_instances SET state = ?, start_time = ? WHERE run_id = ? AND task_id = ?",
                (TaskState.RUNNING.value, datetime.now().isoformat(), run_id, task_id)
            )
            conn.commit()

    def update_task_end(
        self,
        run_id: str,
        task_id: str,
        state: TaskState,
        result: Optional[Any] = None,
        error_msg: Optional[str] = None,
        logs: Optional[str] = None
    ):
        with self.get_connection() as conn:
            conn.cursor().execute(
                """
                UPDATE task_instances 
                SET state = ?, end_time = ?, result = ?, error_message = ?, log_content = ?
                WHERE run_id = ? AND task_id = ?
                """,
                (
                    state.value,
                    datetime.now().isoformat(),
                    str(result) if result is not None else None,
                    error_msg,
                    logs,
                    run_id,
                    task_id
                )
            )
            conn.commit()

# ==========================================
# 2. Domain Models (Operator & DAG)
# ==========================================

class BaseOperator(ABC):
    def __init__(self, task_id: str):
        self.task_id = task_id
        self.upstream: Set['BaseOperator'] = set()
        self.downstream: Set['BaseOperator'] = set()
        self.state = TaskState.PENDING

    def __rshift__(self, other: 'BaseOperator') -> 'BaseOperator':
        """'task1 >> task2' 형태로 의존성 선언"""
        self.downstream.add(other)
        other.upstream.add(self)
        return other

    @abstractmethod
    def execute(self, context: dict) -> Any:
        pass


class PythonOperator(BaseOperator):
    def __init__(self, task_id: str, python_callable: Callable, op_kwargs: dict = None):
        super().__init__(task_id)
        self.python_callable = python_callable
        self.op_kwargs = op_kwargs or {}

    def execute(self, context: dict) -> Any:
        return self.python_callable(context, **self.op_kwargs)


class DAG:
    def __init__(self, dag_id: str, schedule_interval: Optional[str] = None):
        self.dag_id = dag_id
        self.schedule_interval = schedule_interval
        self.tasks: dict[str, BaseOperator] = {}

    def add_task(self, task: BaseOperator):
        self.tasks[task.task_id] = task

    def validate_dag(self):
        """DAG 순환(Cycle) 여부 검증 (Kahn's Algorithm)"""
        in_degree = {t_id: len(task.upstream) for t_id, task in self.tasks.items()}
        queue = [t_id for t_id, deg in in_degree.items() if deg == 0]
        visited_count = 0

        while queue:
            node = queue.pop(0)
            visited_count += 1
            for child in self.tasks[node].downstream:
                in_degree[child.task_id] -= 1
                if in_degree[child.task_id] == 0:
                    queue.append(child.task_id)

        if visited_count != len(self.tasks):
            raise ValueError(f"DAG '{self.dag_id}' 내에 순환 의존성(Cycle)이 존재합니다.")

# ==========================================
# 3. Persistent Executor
# ==========================================

class PersistentExecutor:
    def __init__(self, db_manager: DatabaseManager, max_workers: int = 4):
        self.db = db_manager
        self.pool = ThreadPoolExecutor(max_workers=max_workers)

    def _execute_task_wrapper(self, task: BaseOperator, run_id: str, dag_id: str) -> tuple[Any, str]:
        self.db.update_task_start(run_id, task.task_id)
        
        log_stream = io.StringIO()
        handler = logging.StreamHandler(log_stream)
        handler.setFormatter(logging.Formatter("[%(asctime)s] %(levelname)s - %(message)s"))
        
        logger = logging.getLogger(f"{dag_id}.{task.task_id}")
        logger.setLevel(logging.INFO)
        logger.addHandler(handler)

        logger.info(f"Task '{task.task_id}' 실행 시작 (Run ID: {run_id})")
        try:
            result = task.execute(context={"run_id": run_id, "logger": logger})
            logger.info(f"Task '{task.task_id}' 정상 종료. 리턴값: {result}")
            logs = log_stream.getvalue()
            self.db.update_task_end(run_id, task.task_id, TaskState.SUCCESS, result=result, logs=logs)
            return result, logs
        except Exception as e:
            error_trace = traceback.format_exc()
            logger.error(f"Task '{task.task_id}' 실패: {e}\n{error_trace}")
            logs = log_stream.getvalue()
            self.db.update_task_end(run_id, task.task_id, TaskState.FAILED, error_msg=str(e), logs=logs)
            raise e
        finally:
            logger.removeHandler(handler)

    def run_dag(self, dag: DAG) -> str:
        run_id = f"run__{datetime.now().strftime('%Y%m%dT%H%M%S')}_{uuid.uuid4().hex[:6]}"
        dag.validate_dag()
        
        self.db.log_dag_start(run_id, dag.dag_id)

        for task in dag.tasks.values():
            task.state = TaskState.PENDING
            self.db.create_task_instance(run_id, dag.dag_id, task.task_id)

        completed_tasks = set()
        running_futures = {}
        dag_failed = False

        while len(completed_tasks) < len(dag.tasks):
            for task in dag.tasks.values():
                if task.state == TaskState.PENDING:
                    upstream_ready = all(up.state == TaskState.SUCCESS for up in task.upstream)
                    upstream_failed = any(up.state == TaskState.FAILED for up in task.upstream)

                    if upstream_failed:
                        task.state = TaskState.FAILED
                        self.db.update_task_end(
                            run_id, task.task_id, TaskState.FAILED, 
                            error_msg="Upstream task failed", logs="상위 작업 실패로 실행 취소됨"
                        )
                        completed_tasks.add(task.task_id)
                        dag_failed = True

                    elif upstream_ready:
                        task.state = TaskState.RUNNING
                        future = self.pool.submit(self._execute_task_wrapper, task, run_id, dag.dag_id)
                        running_futures[future] = task

            done_futures = [f for f in running_futures if f.done()]
            for future in done_futures:
                task = running_futures.pop(future)
                try:
                    future.result()
                    task.state = TaskState.SUCCESS
                except Exception:
                    task.state = TaskState.FAILED
                    dag_failed = True
                finally:
                    completed_tasks.add(task.task_id)

            time.sleep(0.05)

        final_state = TaskState.FAILED if dag_failed else TaskState.SUCCESS
        self.db.log_dag_end(run_id, final_state)
        return run_id

# ==========================================
# 4. PyLiteScheduler (APScheduler Cron Engine)
# ==========================================

class PyLiteScheduler:
    def __init__(self, db_manager: DatabaseManager, max_workers: int = 4):
        self.db = db_manager
        self.executor = PersistentExecutor(db_manager=db_manager, max_workers=max_workers)
        self.apscheduler = BackgroundScheduler()
        self.registered_dags: Dict[str, DAG] = {}

    def register_dag(self, dag: DAG):
        dag.validate_dag()
        self.registered_dags[dag.dag_id] = dag

        if dag.schedule_interval:
            try:
                trigger = CronTrigger.from_crontab(dag.schedule_interval)
                self.apscheduler.add_job(
                    func=self._trigger_dag,
                    trigger=trigger,
                    args=[dag.dag_id],
                    id=f"job__{dag.dag_id}",
                    replace_existing=True,
                    max_instances=1,
                    misfire_grace_time=60
                )
            except Exception as e:
                logging.error(f"DAG '{dag.dag_id}' Cron 설정 오류: {e}")

    def _trigger_dag(self, dag_id: str):
        dag = self.registered_dags.get(dag_id)
        if dag:
            self.executor.run_dag(dag)

    def trigger_manually(self, dag_id: str) -> str:
        dag = self.registered_dags.get(dag_id)
        if not dag:
            raise ValueError(f"등록되지 않은 DAG입니다: {dag_id}")
        return self.executor.run_dag(dag)

    def start(self):
        if not self.apscheduler.running:
            self.apscheduler.start()

    def stop(self):
        if self.apscheduler.running:
            self.apscheduler.shutdown(wait=False)
4. Streamlit 모니터링 대시보드 (dashboard.py)
Python
import sqlite3
import pandas as pd
import streamlit as st

st.set_page_config(page_title="PyLiteFlow Dashboard", page_icon="⚡", layout="wide")

DB_PATH = "pyliteflow.db"

def get_connection():
    return sqlite3.connect(DB_PATH)

def load_dag_runs(dag_filter=None, state_filter=None):
    query = "SELECT run_id, dag_id, state, start_time, end_time FROM dag_runs"
    conditions, params = [], []
    if dag_filter and dag_filter != "ALL":
        conditions.append("dag_id = ?"); params.append(dag_filter)
    if state_filter and state_filter != "ALL":
        conditions.append("state = ?"); params.append(state_filter)
    if conditions: query += " WHERE " + " AND ".join(conditions)
    query += " ORDER BY start_time DESC"
    with get_connection() as conn:
        return pd.read_sql_query(query, conn, params=params)

def load_task_instances(run_id):
    query = "SELECT task_id, state, start_time, end_time, result, error_message, log_content FROM task_instances WHERE run_id = ? ORDER BY start_time ASC"
    with get_connection() as conn:
        return pd.read_sql_query(query, conn, params=(run_id,))

st.title("📊 PyLiteFlow Pipeline Dashboard")
df_runs = load_dag_runs()

# Metrics
c1, c2, c3 = st.columns(3)
c1.metric("총 실행 횟수", len(df_runs))
c2.metric("성공", len(df_runs[df_runs['state'] == 'SUCCESS']))
c3.metric("실패", len(df_runs[df_runs['state'] == 'FAILED']))

st.subheader("📋 DAG 실행 이력")
st.dataframe(df_runs, use_container_width=True)

if not df_runs.empty:
    selected_run = st.selectbox("상세 조회할 Run ID:", df_runs['run_id'].tolist())
    if selected_run:
        df_tasks = load_task_instances(selected_run)
        st.subheader("🧩 Task Instances 및 로그")
        st.dataframe(df_tasks[['task_id', 'state', 'start_time', 'end_time', 'result', 'error_message']], use_container_width=True)
        
        selected_task = st.selectbox("로그 선택:", df_tasks['task_id'].tolist())
        log_text = df_tasks[df_tasks['task_id'] == selected_task]['log_content'].values[0]
        st.code(log_text or "기록된 로그가 없습니다.", language="bash")
5. FastAPI REST API 서버 (api_server.py)
Python
from fastapi import FastAPI, HTTPException, BackgroundTasks, Query
from pydantic import BaseModel
from typing import List, Optional
from pyliteflow_core import DatabaseManager, PyLiteScheduler, DAG

app = FastAPI(title="PyLiteFlow REST API", version="5.0.0")
db = DatabaseManager("pyliteflow.db")
scheduler = PyLiteScheduler(db_manager=db, max_workers=4)

@app.on_event("startup")
def startup(): scheduler.start()

@app.on_event("shutdown")
def shutdown(): scheduler.stop()

@app.get("/api/v1/dags")
def list_dags():
    return [{"dag_id": k, "schedule": v.schedule_interval} for k, v in scheduler.registered_dags.items()]

@app.post("/api/v1/dags/{dag_id}/trigger")
def trigger_dag(dag_id: str, bg: BackgroundTasks):
    if dag_id not in scheduler.registered_dags:
        raise HTTPException(status_code=404, detail="DAG not found")
    bg.add_task(scheduler.trigger_manually, dag_id)
    return {"message": f"DAG '{dag_id}' triggered successfully"}

@app.get("/api/v1/runs")
def get_runs(limit: int = 50):
    with db.get_connection() as conn:
        cursor = conn.cursor()
        cursor.execute("SELECT run_id, dag_id, state, start_time FROM dag_runs ORDER BY start_time DESC LIMIT ?", (limit,))
        return [{"run_id": r[0], "dag_id": r[1], "state": r[2], "start_time": r[3]} for r in cursor.fetchall()]