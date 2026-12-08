
import os
import time

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.jobs import (
    RunLifeCycleState,
    RunResultState
)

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
