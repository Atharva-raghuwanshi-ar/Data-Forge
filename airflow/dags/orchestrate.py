import os
import time

from airflow.sdk import dag, task
from airflow.operators.bash import BashOperator # type: ignore
from airflow.operators.trigger_dagrun import TriggerDagRunOperator # type: ignore

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.jobs import (
            RunLifeCycleState,
            RunResultState
        )

@dag
def orchestrate():

    @task
    def ingest_cdc():

        # 1. Establish connection with Databricks
        ws = WorkspaceClient(
            host=os.environ["DATABRICKS_HOST"],
            token=os.environ["DATABRICKS_TOKEN"]
        )

        print("Connected to Databricks!")

        # 2. Trigger the existing Databricks Job
        job_trigger = ws.jobs.run_now(
            job_id=559950114571209
        )

        run_id = job_trigger.run_id

        print(f"Databricks job triggered! Run ID: {run_id}")

        # 3. Monitor the job until completion
        while True:

            job_run = ws.jobs.get_run(run_id)

            state = job_run.state.life_cycle_state

            print("Current status:", state)

            # Check whether the job has reached a terminal state
            if state in [
                RunLifeCycleState.TERMINATED,
                RunLifeCycleState.SKIPPED,
                RunLifeCycleState.INTERNAL_ERROR
            ]:

                # 4. Check final result
                if job_run.state.result_state == RunResultState.SUCCESS:

                    print("Databricks job completed successfully!")
                    break

                else:
                    raise Exception(
                        f"Databricks job failed! "
                        f"Result: {job_run.state.result_state}"
                    )

            # Wait 10 seconds before checking again
            time.sleep(10)


    @task.bash
    def clean_target():
        return "rm -rf /opt/airflow/walmart_project/target && rm -rf /opt/airflow/walmart_project/logs"

    @task.bash
    def source_freshness(): 
        #manually set the working directory to the dbt project directory
        return "cd /opt/airflow/walmart_project && dbt source freshness"

    silver_technical = BashOperator(
        task_id='silver_technical',
        bash_command="cd /opt/airflow/walmart_project && dbt run --select silver_t"
    )

    silver_technical_test = BashOperator(
        task_id='silver_technical_test',
        bash_command="cd /opt/airflow/walmart_project && dbt test --select silver_t"
    )

    silver_business = BashOperator(
        task_id='silver_business',
        bash_command="cd /opt/airflow/walmart_project && dbt run --select silver_b"
    )

    silver_business_test = BashOperator(
        task_id='silver_business_test',
        bash_command="cd /opt/airflow/walmart_project && dbt test --select silver_b"
    )

    gold_ephemeral = BashOperator(
        task_id='gold_ephemeral',
        bash_command="cd /opt/airflow/walmart_project && dbt run --select gold/ephemeral"
    )

    gold_dimensions = BashOperator(
        task_id='gold_dimensions',
        bash_command="cd /opt/airflow/walmart_project && dbt snapshot"
    )

    gold_facts = BashOperator(
        task_id='gold_facts',
        bash_command="cd /opt/airflow/walmart_project && dbt run --select gold/facts"
    )

    trigger_s3_export = TriggerDagRunOperator(
    task_id="trigger_gold_to_s3",
    trigger_dag_id="walmart_gold_to_s3",
    wait_for_completion=True
    )


    ingest_cdc() >> clean_target() >> source_freshness() >> silver_technical >> silver_technical_test >> silver_business >> silver_business_test >> gold_ephemeral >> gold_dimensions >> gold_facts >> trigger_s3_export

orchestrate_dag = orchestrate()
