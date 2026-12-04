from collections.abc import Callable

from .activities import complement, greet, insult, lowercase, resetcheck, retrycheck, uppercase


WORKFLOW_ACTIVITIES: dict[str, tuple[Callable[..., str], ...]] = {
    "complement": (greet, complement),
    "quietcomplement": (greet, complement, lowercase),
    "insult": (greet, lowercase, insult),
    "loudinsult": (greet, lowercase, insult, uppercase),
    "retrycheck": (retrycheck,),
    "retrytest": (greet, lowercase, retrycheck, complement),
    "resettest": (greet, uppercase, resetcheck, insult),
}
