from airflow import DAG
from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
from airflow.providers.cncf.kubernetes.secret import Secret
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from callbacks.failure import on_dag_failure_notify, push_and_log
from callbacks.success import on_manifest_success_callback
from operators.dict_branch import DictBranchOperator
from operators.fail import FailOperator
from pendulum import datetime

# TODO: add these secrets to the cluster
secrets = [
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
    dag_id="get_gdelt_latest_manifest",
    schedule="*/15 * * * *",
    catchup=False,
    start_date=datetime(2026, 6, 11, 0, 15, 0, tz="Asia/Seoul"),
    tags=["gdelt", "manifest", "latest"],
    on_failure_callback=on_dag_failure_notify,
    on_success_callback=on_manifest_success_callback,
    default_args={
        "owner": "dyrmgraph_airflow",
        "retries": 0,
        "max_active_runs": 1,
        # "retry_delay": duration(minutes=5),
    },
) as dag:
    # fmt: off
    check_manifest_file_is_uploaded = KubernetesPodOperator(
        task_id="t1_check_manifest_file_is_uploaded",
        kubernetes_conn_id="kubernetes_conn_id",
        name="manifest-{{ ts_nodash }}",
        namespace="dyrmgraph",
        image="xuanminator/dyrmgraph_ingest:1.0",
        cmds=["python -m ingest.gdelt_manifest"],
        image_pull_policy="IfNotPresent",
        get_logs=True,
        in_cluster=True,
        on_finish_action="keep_pod",  # debug
        # on_finish_action="delete_pod",
        deferrable=True,
        env_vars={
            "RUN_ID": "{{ dag_run.run_id }}",
        },
        secrets=secrets,
        poll_interval=30.0,
        logging_interval=5,
        service_account_name="airflow",
        do_xcom_push=True,
    )
    # fmt: on

    next_step = DictBranchOperator(
        task_id="t2_decide_next_step",
        source_task_id="t1_check_manifest_file_is_uploaded",
        key="status",
        branch_map={
            "is_new_manifest": "t3_trigger_downstream_dag",
            "is_dupe_manifest": "t4_pass_dupe_cases",
            "is_failed": "t5_handle_failed_cases",
        },
    )

    trigger_downstream_dag = TriggerDagRunOperator(
        task_id="t3_trigger_downstream_dag",
        trigger_dag_id="get_gdelt_csv",
        conf=check_manifest_file_is_uploaded.output,
        wait_for_completion=False,  # not dependent on downstream success
        skip_when_already_exists=True,
    )

    pass_dupe_cases = EmptyOperator(task_id="t4_pass_dupe_cases")

    # NOTE: Now I think dlq should be done on on_failure_callback and do the alert with a separate dag
    # handle_failed_cases = DockerOperator(
    #     task_id="t5_handle_failed_cases",
    #     image="xuanminator/dyrmgraph_ingest:latest",
    #     command="python -m ingest.gdelt_manifest --handle-failed",
    # )
    handle_failed_cases = FailOperator(task_id="t5_handle_failed_cases", on_failure_callback=push_and_log)

    check_manifest_file_is_uploaded >> next_step
    next_step >> [trigger_downstream_dag, pass_dupe_cases, handle_failed_cases]

if __name__ == "__main__":
    dag.test(mark_success_pattern="wait_for_.*|check_manifest_file_is_uploaded")
