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
        return sqlite3.connect(self.db_path, timeout=30.0)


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
            cursor.execute("""
            CREATE TABLE IF NOT EXISTS registered_dags (
                dag_id TEXT PRIMARY KEY,
                schedule_interval TEXT,
                created_at TEXT
            )
            """)
            cursor.execute("""
            CREATE TABLE IF NOT EXISTS registered_tasks (
                dag_id TEXT NOT NULL,
                task_id TEXT NOT NULL,
                upstream_task_id TEXT,
                python_code TEXT,
                PRIMARY KEY (dag_id, task_id)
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

    def save_dynamic_task(self, dag_id: str, schedule_interval: Optional[str], task_id: str, upstream_task_id: Optional[str], python_code: str):
        with self.get_connection() as conn:
            conn.cursor().execute(
                "INSERT OR REPLACE INTO registered_dags (dag_id, schedule_interval, created_at) VALUES (?, ?, ?)",
                (dag_id, schedule_interval, datetime.now().isoformat())
            )
            conn.cursor().execute(
                "INSERT OR REPLACE INTO registered_tasks (dag_id, task_id, upstream_task_id, python_code) VALUES (?, ?, ?, ?)",
                (dag_id, task_id, upstream_task_id, python_code)
            )
            conn.commit()

    def load_all_dynamic_dags(self) -> List['DAG']:
        dags_map = {}
        with self.get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute("SELECT dag_id, schedule_interval FROM registered_dags")
            for dag_id, sched in cursor.fetchall():
                dags_map[dag_id] = DAG(dag_id=dag_id, schedule_interval=sched)
            
            cursor.execute("SELECT dag_id, task_id, upstream_task_id, python_code FROM registered_tasks")
            tasks_rows = cursor.fetchall()

        for dag_id, task_id, upstream_task_id, code in tasks_rows:
            if dag_id not in dags_map:
                dags_map[dag_id] = DAG(dag_id=dag_id)
            dag = dags_map[dag_id]
            
            try:
                local_scope = {}
                exec(code, globals(), local_scope)
                fn = next((obj for obj in local_scope.values() if callable(obj)), None)
                if fn:
                    operator = PythonOperator(task_id=task_id, python_callable=fn)
                    dag.add_task(operator)
                    if upstream_task_id and upstream_task_id in dag.tasks:
                        dag.tasks[upstream_task_id] >> operator
            except Exception as e:
                logging.error(f"Dynamic task restoration error for '{task_id}': {e}")
                
        return list(dags_map.values())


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
        try:
            saved_dags = self.db.load_all_dynamic_dags()
            for dag in saved_dags:
                if dag.tasks:
                    self.register_dag(dag)
        except Exception as e:
            logging.error(f"Error loading saved dynamic DAGs: {e}")
            
        if not self.apscheduler.running:
            self.apscheduler.start()


    def stop(self):
        if self.apscheduler.running:
            self.apscheduler.shutdown(wait=False)


_default_db = DatabaseManager("pyliteflow.db")
_default_scheduler = PyLiteScheduler(db_manager=_default_db)

def get_default_scheduler() -> PyLiteScheduler:
    return _default_scheduler

