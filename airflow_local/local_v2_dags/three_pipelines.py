"""Three manual DAGs in the isolated local SILO integration environment."""
from datetime import timedelta
import pendulum
from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator

def make(name, source, steps):
    with DAG(name, schedule=None, start_date=pendulum.datetime(2026,12,29,tz='Asia/Bangkok'),
             catchup=False,max_active_runs=1,
             default_args={'retries':0,'execution_timeout':timedelta(minutes=10)},
             tags=['isolated-local-v2','fixture-sources']) as dag:
        previous=None
        for task_id,step in steps:
            task=BashOperator(task_id=task_id,
                bash_command=f'python -B /opt/repo/airflow_local/pipeline/local_v2_runner.py {source} {step}',
                do_xcom_push=False)
            if previous: previous >> task
            previous=task
    return dag

egp_batch_pipeline=make('egp_batch_pipeline','egp',[
    ('collect_egp_csv','collect'),('clean_egp_csv','clean'),('publish_egp_minio','publish'),('verify_egp','verify')])
dbd_pipeline=make('dbd_pipeline','dbd',[
    ('prepare_jp_no_input','prepare'),('fetch_dbd','fetch'),('publish_dbd_storage','publish'),('verify_dbd','verify')])
rss_pipeline=make('rss_pipeline','rss',[
    ('prepare_department_input','prepare'),('collect_rss','fetch'),('publish_rss_storage','publish'),('verify_rss','verify')])
