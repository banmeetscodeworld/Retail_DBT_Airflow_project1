import time
from airflow.sdk import dag, task
from airflow.providers.standard.operators.bash import BashOperator
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.jobs import RunLifeCycleState, RunResultState
import pendulum

@dag
#(
 #       dag_id="orchestrate",
  #      schedule_interval="0 11 * * *",
   #     catchup=False,
    #    start_date=pendulum.datetime(year=2026, month=7, day=12, tz="UTC"),
#)
def orchestrate():
    #scheduling the DAG
#dbt with airflow
    @task
    def ingest_cdc():
        ws = WorkspaceClient(
        host="host_id",
        token="token_id"
        )

        job_trigger = ws.jobs.run_now(job_id="892875797046536")

        while True:

            job_run = ws.jobs.get_run(job_trigger.run_id)

            if job_run.state.life_cycle_state in [RunLifeCycleState.TERMINATED, RunLifeCycleState.SKIPPED, RunLifeCycleState.INTERNAL_ERROR]:
                if job_run.state.result_state == RunResultState.SUCCESS:
                    print("Job completed successfully!")
                    break 
                else:
                    raise Exception(f"Job failed with state: {job_run.state.result_state}")
                    
            time.sleep(5)  # Wait for 5 seconds before checking the job status again
        
        return "CDC Ingestion Completed"

    @task.bash
    def clean_target():
        return "rm -rf /opt/airflow/retail_project/target && rm -rf /opt/airflow/retail_project/logs"

    @task.bash
    def source_freshness():
        # Run dbt freshness in the mounted project directory and use the local profiles file.
        return "rm -rf /opt/airflow/retail_project/target && cd /opt/airflow/retail_project && dbt source freshness"

    # creating a task only below is not a fn
    silver_technical = BashOperator(
        task_id='silver_technical',
        cwd='/opt/airflow/retail_project',
        bash_command='dbt run --select silver_t'
    )

    silver_technical_tests = BashOperator(
        task_id='silver_technical_tests',
        cwd='/opt/airflow/retail_project',
        bash_command='dbt test --select silver_t'
    )

    silver_business = BashOperator(
            task_id='silver_business',
            cwd='/opt/airflow/retail_project',
            bash_command='dbt run --select silver_b'
        )

    silver_business_tests = BashOperator(
        task_id='silver_business_tests',
        cwd='/opt/airflow/retail_project',
        bash_command='dbt test --select silver_b'
    )

    gold_ephermeral = BashOperator(
        task_id='gold_ephermeral',
        cwd='/opt/airflow/retail_project',
        bash_command='dbt run --select gold/ephermeral'
    )
    gold_dimensions = BashOperator(
            task_id='gold_dimensions',
            cwd='/opt/airflow/retail_project',
            bash_command='dbt snapshot'
        )

    gold_facts = BashOperator(
            task_id='gold_facts',
            cwd='/opt/airflow/retail_project',
            bash_command='dbt run --select gold/fact'
        )
# after creating tasks we define dependency like this (Directed Acyclic Graph - when to run what)
    ingest_cdc() >> clean_target() >> source_freshness() >> silver_technical >> silver_technical_tests  >> silver_business >> silver_business_tests >> gold_ephermeral >> gold_dimensions >> gold_facts

# register the DAG by simply calling the function
orchestrate_dag = orchestrate()