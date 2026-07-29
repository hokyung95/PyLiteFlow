import sqlite3
import pandas as pd
import streamlit as st
import traceback
import pyliteflow_core
from pyliteflow_core import DatabaseManager, PyLiteScheduler, DAG, PythonOperator, TaskState

st.set_page_config(page_title="PyLiteFlow Dashboard", page_icon="⚡", layout="wide")

DB_PATH = "pyliteflow.db"

@st.cache_resource
def get_scheduler():
    db = DatabaseManager(DB_PATH)
    scheduler = PyLiteScheduler(db_manager=db)
    # Register sample DAG if not already present
    try:
        from example_dag import create_sample_dag
        sample_dag = create_sample_dag()
        scheduler.register_dag(sample_dag)
    except Exception:
        pass
    scheduler.start()
    return scheduler

scheduler = get_scheduler()

def get_connection():
    return sqlite3.connect(DB_PATH, timeout=30.0)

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

def get_registered_dags_summary(scheduler):
    with get_connection() as conn:
        cursor = conn.cursor()
        cursor.execute("SELECT DISTINCT dag_id FROM dag_runs")
        db_dags = {r[0] for r in cursor.fetchall()}

    all_dag_ids = sorted(list(set(scheduler.registered_dags.keys()).union(db_dags)))
    
    dag_rows = []
    for dag_id in all_dag_ids:
        dag_obj = scheduler.registered_dags.get(dag_id)
        if dag_obj:
            schedule = dag_obj.schedule_interval or "Ad-hoc (수동 트리거)"
            task_count = len(dag_obj.tasks)
            task_names = ", ".join(list(dag_obj.tasks.keys()))
            status = "🟢 ACTIVE"
        else:
            schedule = "-"
            task_count = "-"
            task_names = "-"
            status = "⚪ INACTIVE (이력 전용)"
            
        dag_rows.append({
            "DAG ID": dag_id,
            "상태": status,
            "스케줄 (Cron)": schedule,
            "Task 수": task_count,
            "포함 Task 목록": task_names
        })
    return pd.DataFrame(dag_rows), all_dag_ids

def generate_dag_dot(dag_id, scheduler, df_tasks):
    dag = scheduler.registered_dags.get(dag_id)
    task_states = {row['task_id']: row['state'] for _, row in df_tasks.iterrows()} if not df_tasks.empty else {}
    
    color_map = {
        "SUCCESS": ('#d4edda', '#28a745', '#155724'),
        "FAILED": ('#f8d7da', '#dc3545', '#721c24'),
        "RUNNING": ('#cce5ff', '#007bff', '#004085'),
        "PENDING": ('#e2e3e5', '#6c757d', '#383d41'),
        "SKIPPED": ('#fff3cd', '#ffc107', '#856404')
    }

    lines = [
        "digraph DAG {",
        '  rankdir=LR;',
        '  bgcolor="transparent";',
        '  node [shape=box, style="filled,rounded", fontname="Helvetica", penwidth=2];',
        '  edge [color="#6c757d", penwidth=2];'
    ]

    tasks_to_render = set()
    if dag:
        tasks_to_render.update(dag.tasks.keys())
    tasks_to_render.update(task_states.keys())

    for t_id in sorted(tasks_to_render):
        state = task_states.get(t_id, "PENDING")
        fillcolor, bordercolor, textcolor = color_map.get(state, ('#e2e3e5', '#6c757d', '#383d41'))
        label = f"{t_id}\\n[{state}]"
        lines.append(f'  "{t_id}" [label="{label}", fillcolor="{fillcolor}", color="{bordercolor}", fontcolor="{textcolor}"];')

    if dag:
        for t_id, task in dag.tasks.items():
            for down in task.downstream:
                lines.append(f'  "{t_id}" -> "{down.task_id}";')
    
    lines.append("}")
    return "\n".join(lines)

# Sidebar Auto-Refresh Configuration
st.sidebar.markdown("## ⚙️ 설정 & 자동 새로고침")
auto_refresh = st.sidebar.checkbox("🔄 5초 자동 새로고침 (Auto-Refresh)", value=True)
refresh_interval = st.sidebar.slider("새로고침 주기(초):", min_value=2, max_value=30, value=5)

st.title("⚡ PyLiteFlow Pipeline Dashboard")

tab_monitoring, tab_register = st.tabs(["📊 파이프라인 모니터링", "➕ Task/DAG 등록"])

with tab_monitoring:
    df_dags_summary, registered_dag_ids = get_registered_dags_summary(scheduler)

    st.subheader("📌 등록된 DAG 목록")
    st.dataframe(df_dags_summary, use_container_width=True)

    # DAG Filter Selection
    st.markdown("---")
    filter_options = ["전체 (ALL)"] + registered_dag_ids
    selected_dag_filter = st.selectbox("🎯 실행 이력을 조회할 DAG를 선택하세요:", filter_options, index=0)

    dag_arg = None if selected_dag_filter == "전체 (ALL)" else selected_dag_filter
    df_runs = load_dag_runs(dag_filter=dag_arg)

    # Metrics for selected DAG
    c1, c2, c3 = st.columns(3)
    c1.metric(f"총 실행 횟수 ({selected_dag_filter})", len(df_runs))
    c2.metric("성공 횟수", len(df_runs[df_runs['state'] == 'SUCCESS']))
    c3.metric("실패 횟수", len(df_runs[df_runs['state'] == 'FAILED']))

    st.subheader(f"📋 DAG 실행 이력 (`{selected_dag_filter}`)")
    st.dataframe(df_runs, use_container_width=True)

    if not df_runs.empty:
        selected_run = st.selectbox("상세 조회할 Run ID 선택:", df_runs['run_id'].tolist(), key="select_run_id")
        if selected_run:
            df_tasks = load_task_instances(selected_run)
            selected_dag_series = df_runs[df_runs['run_id'] == selected_run]['dag_id']
            selected_dag_id = selected_dag_series.values[0] if not selected_dag_series.empty else ""

            st.subheader(f"🌐 DAG 의존성 & 실행 상태 그래프 (`{selected_dag_id}`)")
            dot_code = generate_dag_dot(selected_dag_id, scheduler, df_tasks)
            st.graphviz_chart(dot_code, use_container_width=True)

            st.subheader("🧩 Task Instances 및 로그")
            st.dataframe(df_tasks[['task_id', 'state', 'start_time', 'end_time', 'result', 'error_message']], use_container_width=True)
            
            selected_task = st.selectbox("로그 선택:", df_tasks['task_id'].tolist(), key="select_task_id")
            log_series = df_tasks[df_tasks['task_id'] == selected_task]['log_content']
            log_text = log_series.values[0] if not log_series.empty else None
            st.code(log_text or "기록된 로그가 없습니다.", language="bash")

with tab_register:
    st.subheader("➕ 신규 Task / DAG 등록")
    st.write("UI에서 동적으로 파이썬 Task를 등록하고 DAG 파이프라인에 추가할 수 있습니다.")

    registered_dag_ids_reg = list(scheduler.registered_dags.keys())
    
    col_dag1, col_dag2 = st.columns(2)
    with col_dag1:
        dag_mode = st.radio("DAG 선택 방식:", ["기존 DAG 선택", "신규 DAG 생성"], horizontal=True)
        if dag_mode == "기존 DAG 선택" and registered_dag_ids_reg:
            selected_dag_id = st.selectbox("등록할 DAG 선택:", registered_dag_ids_reg)
            schedule_cron = (scheduler.registered_dags[selected_dag_id].schedule_interval or "") if selected_dag_id in scheduler.registered_dags else ""
        else:
            selected_dag_id = st.text_input("신규 DAG ID:", value="my_dynamic_pipeline33")
            schedule_cron = st.text_input("Cron 스케줄 표현식 (선택사항, 예: */3 * * * *):", value="*/3 * * * *")

    with col_dag2:
        task_id = st.text_input("신규 Task ID:", value="custom_python_task1")
        
        # Upstream task list if existing DAG selected
        upstream_options = ["(없음)"]
        if selected_dag_id in scheduler.registered_dags:
            upstream_options.extend(list(scheduler.registered_dags[selected_dag_id].tasks.keys()))
        selected_upstream = st.selectbox("상위 의존성 Task (Upstream Task):", upstream_options)

    st.markdown("##### 🐍 Task 실행 파이썬 코드")
    st.caption("Context 딕셔너리(`context['logger']`, `context['run_id']`)를 받아 처리하는 파이썬 함수 코드입니다.")

    default_code = '''def execute_task(context):
    logger = context["logger"]
    run_id = context["run_id"]
    logger.info(f"동적 Task 실행 중... (Run ID: {run_id})")
    
    # 사용자 지정 작업 수행
    result_data = {"status": "completed", "count": 100}
    logger.info(f"작업 완료: {result_data}")
    return result_data
'''
    task_code = st.text_area("파이썬 함수 정의:", value=default_code, height=220)

    btn_col1, btn_col2 = st.columns(2)
    run_immediately = btn_col1.button("🚀 Task 등록 및 바로 실행", type="primary", use_container_width=True)
    register_only = btn_col2.button("💾 Task 등록만 수행", use_container_width=True)

    if run_immediately or register_only:
        if not selected_dag_id or not task_id:
            st.error("DAG ID와 Task ID를 모두 입력해주세요.")
        else:
            try:
                # Compile python snippet
                local_scope = {}
                exec(task_code, globals(), local_scope)
                
                # Find callable function in local_scope
                callable_fn = None
                for name, obj in local_scope.items():
                    if callable(obj):
                        callable_fn = obj
                        break
                
                if callable_fn is None:
                    st.error("입력한 코드에서 실행 가능한 함수(Callable)를 찾을 수 없습니다.")
                else:
                    cron_str = schedule_cron.strip() if (schedule_cron and schedule_cron.strip()) else None
                    # Get or create DAG
                    if selected_dag_id in scheduler.registered_dags:
                        target_dag = scheduler.registered_dags[selected_dag_id]
                        if cron_str:
                            target_dag.schedule_interval = cron_str
                    else:
                        target_dag = DAG(dag_id=selected_dag_id, schedule_interval=cron_str)
                    
                    new_operator = PythonOperator(task_id=task_id, python_callable=callable_fn)
                    target_dag.add_task(new_operator)
                    
                    # Set upstream if specified
                    upstream_id = selected_upstream if selected_upstream != "(없음)" else None
                    if upstream_id and upstream_id != task_id and upstream_id in target_dag.tasks:
                        target_dag.tasks[upstream_id] >> new_operator
                    
                    # Persist to database so Cron trigger is retained permanently
                    scheduler.db.save_dynamic_task(selected_dag_id, cron_str, task_id, upstream_id, task_code)
                    
                    # Register DAG with scheduler
                    scheduler.register_dag(target_dag)
                    st.success(f"Task '{task_id}'가 DAG '{selected_dag_id}' (Cron: {cron_str})에 성공적으로 등록 및 영구 저장되었습니다!")
                    
                    if run_immediately:
                        st.info(f"DAG '{selected_dag_id}' 실행 시작...")
                        run_id = scheduler.trigger_manually(selected_dag_id)
                        st.success(f"🎉 DAG 실행 완료! (Run ID: `{run_id}`)")
                        st.balloons()
            except Exception as ex:
                err_msg = traceback.format_exc()
                st.error(f"Task 등록 중 오류 발생:\n```text\n{err_msg}\n```")

# 5-second Auto-Refresh Loop
if auto_refresh:
    import time
    time.sleep(refresh_interval)
    st.rerun()
