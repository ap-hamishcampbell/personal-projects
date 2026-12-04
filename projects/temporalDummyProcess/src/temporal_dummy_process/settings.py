import os


DEFAULT_TASK_QUEUE = "temporal-dummy-process"


def temporal_address() -> str:
    return os.environ.get("TEMPORAL_ADDRESS", "localhost:7233")
