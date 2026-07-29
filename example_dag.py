import time
from pyliteflow_core import DAG, PythonOperator, DatabaseManager, PyLiteScheduler

def extract_data(context):
    logger = context["logger"]
    logger.info("Extracting data from source...")
    time.sleep(0.5)
    return {"raw_data": [1, 2, 3, 4, 5]}

def transform_data(context):
    logger = context["logger"]
    logger.info("Transforming extracted data...")
    time.sleep(0.5)
    return {"processed_data": [2, 4, 6, 8, 10]}

def load_data(context):
    logger = context["logger"]
    logger.info("Loading transformed data into target destination...")
    time.sleep(0.5)
    return "SUCCESS_LOADED"

def create_sample_dag() -> DAG:
    dag = DAG(dag_id="sample_etl_pipeline", schedule_interval="*/5 * * * *")
    
    t_extract = PythonOperator(task_id="extract", python_callable=extract_data)
    t_transform = PythonOperator(task_id="transform", python_callable=transform_data)
    t_load = PythonOperator(task_id="load", python_callable=load_data)

    dag.add_task(t_extract)
    dag.add_task(t_transform)
    dag.add_task(t_load)

    # Dependency: extract >> transform >> load
    t_extract >> t_transform >> t_load

    return dag

if __name__ == "__main__":
    db = DatabaseManager("pyliteflow.db")
    scheduler = PyLiteScheduler(db_manager=db)
    
    sample_dag = create_sample_dag()
    scheduler.register_dag(sample_dag)
    
    print(f"Triggering DAG '{sample_dag.dag_id}' manually...")
    run_id = scheduler.trigger_manually(sample_dag.dag_id)
    print(f"DAG execution completed with run_id: {run_id}")
