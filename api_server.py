from fastapi import FastAPI, HTTPException, BackgroundTasks, Query
from pydantic import BaseModel
from typing import List, Optional
from pyliteflow_core import DatabaseManager, PyLiteScheduler, DAG, PythonOperator

app = FastAPI(title="PyLiteFlow REST API", version="5.0.0")
db = DatabaseManager("pyliteflow.db")
scheduler = PyLiteScheduler(db_manager=db, max_workers=4)

class RegisterTaskRequest(BaseModel):
    dag_id: str
    task_id: str
    schedule_interval: Optional[str] = None
    upstream_task_id: Optional[str] = None
    python_code: str

@app.on_event("startup")
def startup():
    scheduler.start()

@app.on_event("shutdown")
def shutdown():
    scheduler.stop()

@app.get("/api/v1/dags")
def list_dags():
    return [{"dag_id": k, "schedule": v.schedule_interval, "tasks": list(v.tasks.keys())} for k, v in scheduler.registered_dags.items()]

@app.post("/api/v1/dags/register")
def register_dynamic_task(req: RegisterTaskRequest):
    try:
        local_scope = {}
        exec(req.python_code, globals(), local_scope)
        callable_fn = next((obj for obj in local_scope.values() if callable(obj)), None)
        if not callable_fn:
            raise HTTPException(status_code=400, detail="No callable function found in python_code")
        
        target_dag = scheduler.registered_dags.get(req.dag_id, DAG(dag_id=req.dag_id, schedule_interval=req.schedule_interval))
        new_task = PythonOperator(task_id=req.task_id, python_callable=callable_fn)
        target_dag.add_task(new_task)
        
        if req.upstream_task_id and req.upstream_task_id in target_dag.tasks:
            target_dag.tasks[req.upstream_task_id] >> new_task
            
        scheduler.register_dag(target_dag)
        return {"message": f"Task '{req.task_id}' successfully registered under DAG '{req.dag_id}'"}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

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
