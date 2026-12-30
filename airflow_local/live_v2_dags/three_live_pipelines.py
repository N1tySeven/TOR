"""Manual live-source DAGs; storage is exclusively the dedicated local test SILO."""
from datetime import timedelta
import pendulum
from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator

def make(name,source,steps):
    with DAG(name,schedule=None,start_date=pendulum.datetime(2026,12,30,tz='Asia/Bangkok'),
             catchup=False,max_active_runs=1,
             default_args={'retries':0,'execution_timeout':timedelta(hours=24)},
             tags=['live-source','isolated-silo','1000-record-cap']) as dag:
        previous=None
        for task_id,step in steps:
            task=BashOperator(task_id=task_id,do_xcom_push=False,
                bash_command=f'/home/airflow/pipeline-venv/bin/python -B /opt/repo/airflow_local/pipeline/live_v2_runner.py {source} {step}')
            if previous:previous >> task
            previous=task
    return dag

egp_batch_pipeline=make('egp_batch_pipeline','egp',[
    ('collect_egp_csv','collect'),('clean_egp_csv','clean'),('publish_egp','publish'),('verify_egp','verify')])
dbd_pipeline=make('dbd_pipeline','dbd',[
    ('prepare_jp_no_input','prepare'),('fetch_dbd','fetch'),('publish_dbd','publish'),('verify_dbd','verify')])
rss_pipeline=make('rss_pipeline','rss',[
    ('prepare_department_input','prepare'),('collect_rss','fetch'),('publish_rss','publish'),('verify_rss','verify')])
