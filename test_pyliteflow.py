import os
import sqlite3
from pyliteflow_core import (
    DatabaseManager,
    DAG,
    PythonOperator,
    PersistentExecutor,
    PyLiteScheduler,
    TaskState
)

TEST_DB = "test_pyliteflow.db"

def setup_module():
    if os.path.exists(TEST_DB):
        os.remove(TEST_DB)

def teardown_module():
    if os.path.exists(TEST_DB):
        os.remove(TEST_DB)

def test_dag_cycle_detection():
    dag = DAG(dag_id="cycle_dag")
    t1 = PythonOperator(task_id="t1", python_callable=lambda ctx: "t1")
    t2 = PythonOperator(task_id="t2", python_callable=lambda ctx: "t2")
    
    dag.add_task(t1)
    dag.add_task(t2)
    
    # Create cycle: t1 >> t2 >> t1
    t1 >> t2
    t2 >> t1
    
    cycle_detected = False
    try:
        dag.validate_dag()
    except ValueError as e:
        if "순환 의존성" in str(e):
            cycle_detected = True
    assert cycle_detected, "Cycle detection failed to raise expected ValueError"


def test_successful_dag_execution():
    db = DatabaseManager(TEST_DB)
    executor = PersistentExecutor(db_manager=db)
    
    dag = DAG(dag_id="success_dag")
    t1 = PythonOperator(task_id="step1", python_callable=lambda ctx: "data1")
    t2 = PythonOperator(task_id="step2", python_callable=lambda ctx: "data2")
    
    dag.add_task(t1)
    dag.add_task(t2)
    t1 >> t2
    
    run_id = executor.run_dag(dag)
    assert run_id.startswith("run__")
    
    with db.get_connection() as conn:
        cursor = conn.cursor()
        cursor.execute("SELECT state FROM dag_runs WHERE run_id = ?", (run_id,))
        dag_state = cursor.fetchone()[0]
        assert dag_state == TaskState.SUCCESS.value
        
        cursor.execute("SELECT state FROM task_instances WHERE run_id = ? AND task_id = 'step1'", (run_id,))
        t1_state = cursor.fetchone()[0]
        assert t1_state == TaskState.SUCCESS.value

        cursor.execute("SELECT state FROM task_instances WHERE run_id = ? AND task_id = 'step2'", (run_id,))
        t2_state = cursor.fetchone()[0]
        assert t2_state == TaskState.SUCCESS.value

def test_upstream_failure_cascade():
    db = DatabaseManager(TEST_DB)
    executor = PersistentExecutor(db_manager=db)
    
    def failing_task(ctx):
        raise RuntimeError("Task deliberate failure")
    
    dag = DAG(dag_id="failing_dag")
    t1 = PythonOperator(task_id="t_fail", python_callable=failing_task)
    t2 = PythonOperator(task_id="t_downstream", python_callable=lambda ctx: "should not run")
    
    dag.add_task(t1)
    dag.add_task(t2)
    t1 >> t2
    
    run_id = executor.run_dag(dag)
    
    with db.get_connection() as conn:
        cursor = conn.cursor()
        cursor.execute("SELECT state FROM dag_runs WHERE run_id = ?", (run_id,))
        assert cursor.fetchone()[0] == TaskState.FAILED.value
        
        cursor.execute("SELECT state, error_message FROM task_instances WHERE run_id = ? AND task_id = 't_downstream'", (run_id,))
        row = cursor.fetchone()
        assert row[0] == TaskState.FAILED.value
        assert "Upstream task failed" in row[1]

def test_scheduler_manual_trigger():
    db = DatabaseManager(TEST_DB)
    scheduler = PyLiteScheduler(db_manager=db)
    
    dag = DAG(dag_id="scheduled_dag", schedule_interval="0 0 * * *")
    t1 = PythonOperator(task_id="t1", python_callable=lambda ctx: "ok")
    dag.add_task(t1)
    
    scheduler.register_dag(dag)
    assert "scheduled_dag" in scheduler.registered_dags
    
    run_id = scheduler.trigger_manually("scheduled_dag")
    assert run_id.startswith("run__")

if __name__ == "__main__":
    test_dag_cycle_detection()
    test_successful_dag_execution()
    test_upstream_failure_cascade()
    test_scheduler_manual_trigger()
    print("All PyLiteFlow tests passed successfully!")
