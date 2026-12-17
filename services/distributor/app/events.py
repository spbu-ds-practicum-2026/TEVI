import json
import time


def log_event(event: str, **fields: object) -> None:
    record = {"event": event, "source": "distributor", "ts_ns": time.monotonic_ns(), **fields}
    print(json.dumps(record, separators=(",", ":")), flush=True)
