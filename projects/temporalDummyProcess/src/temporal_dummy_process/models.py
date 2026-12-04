from dataclasses import dataclass


@dataclass
class ProcessRequest:
    action_key: str
    value: str
