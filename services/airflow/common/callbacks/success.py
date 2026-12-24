from airflow.providers.postgres.hooks.postgres import PostgresHook


def on_manifest_success_callback(context):
    hook = PostgresHook(postgres_conn_id="postgres_conn_id")
    duration = context["dag_run"].end_date - context["dag_run"].start_date
    hook.run(
        """
        UPDATE manifest_registry
        SET duration = %s
        WHERE run_id = %s
        """,
        parameters=(
            int(duration.total_seconds()),
            context["run_id"],
        ),
    )


def on_csv_success_callback(context):
    # scalar_handler = lambda cur: cur.fetchone()[0]
    hook = PostgresHook(postgres_conn_id="postgres_conn_id")

    # duration: need a db for manifest + csv dagrun aggregated metrics?
    duration = context["dag_run"].end_date - context["dag_run"].start_date
    hook.run(
        """
        UPDATE csv_file_registry
        SET duration = %s
        WHERE ingestion_id = %s
        """,
        parameters=(
            int(duration.total_seconds()),
            context["run_id"],
        ),
    )


def on_tf_success_callback(context):
    hook = PostgresHook(postgres_conn_id="postgres_conn_id")
    duration = context["dag_run"].end_date - context["dag_run"].start_date
    hook.run(
        """
        UPDATE transform_runs
        SET duration = %s
        WHERE run_id = %s
        """,
        parameters=(
            int(duration.total_seconds()),
            context["run_id"],
        ),
    )

    # aggregated
    # num of files: csv files db

    # logs
    # tf logs: already handled inside tf task
    # manifest-csv logs: dump airflow logs to minio
