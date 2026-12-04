from datetime import timedelta

from temporalio import workflow
from temporalio.exceptions import ApplicationError

with workflow.unsafe.imports_passed_through():
    from .activities import complement, farewell, greet, insult, lowercase, resetcheck, uppercase
    from .models import ProcessRequest
    from .workflow_config import WORKFLOW_ACTIVITIES


@workflow.defn
class ProcessWorkflow:
    @workflow.run
    async def run(self, request: ProcessRequest) -> str:
        if workflow.patched("activity-sequences-v1"):
            activities = WORKFLOW_ACTIVITIES.get(request.action_key)
        else:
            legacy_activities = {
                "greet": greet,
                "complement": complement,
                "insult": insult,
                "farewell": farewell,
                "lowercase": lowercase,
                "uppercase": uppercase,
            }
            legacy_activity = legacy_activities.get(request.action_key)
            activities = (legacy_activity,) if legacy_activity else None

        if not activities:
            raise ApplicationError(
                f"Unsupported action key: {request.action_key}",
                type="UnsupportedActionKey",
                non_retryable=True,
            )

        result = request.value
        for selected_activity in activities:
            args = [result]
            if selected_activity is resetcheck:
                # This ID stays the same on replay and across resets.
                args.append(workflow.info().original_execution_run_id)
            result = await workflow.execute_activity(
                selected_activity,
                args=args,
                start_to_close_timeout=timedelta(seconds=30),
            )
        return result
