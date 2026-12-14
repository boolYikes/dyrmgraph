from airflow import DAG
from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
from airflow.providers.cncf.kubernetes.secret import Secret
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.standard.operators.empty import EmptyOperator
from callbacks.failure import on_dag_failure_notify, push_and_log
from callbacks.success import on_csv_success_callback
from operators.dict_branch import DictBranchOperator
from operators.fail import FailOperator
from pendulum import datetime

secrets = [
    Secret(
        deploy_type="env",
        deploy_target="MINIO_HOST",
        secret="minio-secret",
        key="MINIO_HOST",
    ),
    Secret(
        deploy_type="env",
        deploy_target="MINIO_PORT",
        secret="minio-secret",
        key="MINIO_PORT",
    ),
    Secret(
        deploy_type="env",
        deploy_target="CSV_INGESTION_BUCKET",
        secret="minio-secret",
        key="INGESTION_BUCKET",
    ),
    Secret(
        deploy_type="env",
        deploy_target="MINIO_ACCESS_KEY",
        secret="minio-secret",
        key="AWS_ACCESS_KEY_ID",
    ),
    Secret(
        deploy_type="env",
        deploy_target="MINIO_SECRET_KEY",
        secret="minio-secret",
        key="AWS_SECRET_ACCESS_KEY",
    ),
    Secret(
        deploy_type="env",
        deploy_target="MANIFEST_PG_USER",
        secret="manifest-pg-secret",
        key="username",
    ),
    Secret(
        deploy_type="env",
        deploy_target="MANIFEST_PG_DB",
        secret="manifest-pg-secret",
        key="db",
    ),
    Secret(
        deploy_type="env",
        deploy_target="MANIFEST_PG_HOST",
        secret="manifest-pg-secret",
        key="host",
    ),
    Secret(
        deploy_type="env",
        deploy_target="MANIFEST_PG_PORT",
        secret="manifest-pg-secret",
        key="port",
    ),
    Secret(
        deploy_type="env",
        deploy_target="MANIFEST_PG_PASSWORD",
        secret="manifest-pg-secret",
        key="password",
    ),
    Secret(
        deploy_type="env",
        deploy_target="XCOM_OUT",
        secret="airflow-secret",
        key="xcom_out",
    ),
]

with DAG(
    dag_id="get_gdelt_csv",
    schedule=None,
    catchup=False,
    start_date=datetime(2026, 6, 11, 0, 0, 0, tz="Asia/Seoul"),
    tags=["gdelt", "manifest", "download"],
    on_failure_callback=on_dag_failure_notify,
    on_success_callback=on_csv_success_callback,
    default_args={
        "owner": "dyrmgraph_airflow",
        "retries": 0,
        "max_active_runs": 1,
    },
) as dag:
    # fmt: off
    download_files = KubernetesPodOperator(
        task_id="t1_download_files",
        kubernetes_conn_id="kubernetes_conn_id",
        name="download-{{ ts_nodash }}",
        namespace="dyrmgraph",
        image="xuanminator/dyrmgraph_ingest:1.0",
        cmds=["python -m ingest.gdelt_csv"],
        image_pull_policy="IfNotPresent",
        get_logs=True,
        in_cluster=True,
        on_finish_action="keep_pod",  # debug
        # on_finish_action="delete_pod",
        deferrable=True,
        env_vars={
            "RUN_ID": "{{ dag_run.run_id }}",
            "MANIFEST": "{{ dag_run.conf | tojson }}",
            "CSV_DOWNLOAD_PATH": "/tmp",
            "CSV_PERM_PATH": "/tmp",
        },
        secrets=secrets,
        poll_interval=30.0,
        logging_interval=5,
        service_account_name="airflow",
        do_xcom_push=True,
    )
    # fmt: on

    # NOTE: no dupe is guaranteed from the upstream DAG,
    # but in case this DAG was triggered as an ad-hoc
    next_step = DictBranchOperator(
        task_id="t2_decide_next_step",
        source_task_id="t1_download_files",
        key="status",
        branch_map={
            "is_new_file": "t3_queue_transform_run",
            "is_dupe_file": "t4_pass_dupe_cases",
            "is_failed": "t5_mark_failed_file_for_cleanup",
        },
    )

    queue_transform_run = SQLExecuteQueryOperator(
        task_id="t3_queue_transform_run",
        conn_id="postgres_conn_id",
        # The table is append only
        sql="""
            INSERT INTO transform_runs (queued_by, file_datetime, status)
            VALUES (
                '{{ dag_run.run_id }}',
                TO_TIMESTAMP(
                    '{{ ti.xcom_pull(task_ids="t1_download_files")["manifest"]["dt"] }}',
                    'YYYYMMDDHH24MISS'
                ),
                'ready'
            )
        """,
    )

    pass_dupe_cases = EmptyOperator(task_id="t4_pass_dupe_cases")

    mark_failed_file_for_cleanup = SQLExecuteQueryOperator(
        task_id="t5_mark_failed_file_for_cleanup",
        conn_id="postgres_conn_id",
        sql="""
            UPDATE csv_file_registry
            SET status = 'failed'
            WHERE ingestion_id = '{{ dag_run.run_id }}'
        """,
    )

    handle_failed_cases = FailOperator(task_id="t6_handle_failed_cases", on_failure_callback=push_and_log)

    download_files >> next_step
    next_step >> [queue_transform_run, pass_dupe_cases, mark_failed_file_for_cleanup]
    mark_failed_file_for_cleanup >> handle_failed_cases
