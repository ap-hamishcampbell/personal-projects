from temporalio import activity
from temporalio.exceptions import ApplicationError


@activity.defn
def greet(value: str) -> str:
    return f"Hello, {value}!"


@activity.defn
def complement(value: str) -> str:
    return f"{value} You have a wonderful sense of humor!"


@activity.defn
def insult(value: str) -> str:
    return f"{value} Your socks don't match!"


@activity.defn
def farewell(value: str) -> str:
    return f"Goodbye, {value}!"


@activity.defn
def uppercase(value: str) -> str:
    return value.upper()


@activity.defn
def lowercase(value: str) -> str:
    return value.lower()


@activity.defn
def retrycheck(value: str) -> str:
    if activity.info().attempt < 3:
        raise ApplicationError(
            f"Intentional retrycheck failure for: {value}",
            type="RetryCheckError",
        )
    return value


@activity.defn
def resetcheck(value: str, original_execution_run_id: str) -> str:
    workflow_run_id = activity.info().workflow_run_id
    if not workflow_run_id or not original_execution_run_id:
        raise ApplicationError(
            "resetcheck requires workflow run IDs",
            type="MissingWorkflowRunId",
            non_retryable=True,
        )
    if workflow_run_id == original_execution_run_id:
        raise ApplicationError(
            f"Workflow has not been reset for: {value}",
            type="ResetCheckError",
        )
    return value
