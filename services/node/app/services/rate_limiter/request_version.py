from dataclasses import dataclass


@dataclass(frozen=True)
class RequestVersion:
    generation: int
    issued_at_ns: int
