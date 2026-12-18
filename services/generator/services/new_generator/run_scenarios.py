"""Run against an already started Compose project. See README.md."""

import asyncio
import json
import os
from datetime import datetime
from pathlib import Path

from .framework import EventCollector
from .scenario_t02 import ScenarioT02


async def main() -> None:
    services = Path(os.environ.get("TEVI_SERVICES", Path(__file__).resolve().parents[3]))
    config = json.loads((services / "config/cluster.json").read_text())
    collector = EventCollector(
        services / "docker-compose.yml",
        ["distributor", *(f"node{i}" for i in range(1, config["n0"] + 1))],
        since=datetime.fromisoformat(os.environ["MIDDLEWARE_LOG_SINCE"]),
        project_name=os.environ["COMPOSE_PROJECT_NAME"],
    )
    scenario = ScenarioT02(config, collector, "http://127.0.0.1:8080/v1/check")
    await scenario.run()
    print(f"[PASS] {type(scenario).__name__}")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except Exception as error:
        raise SystemExit(f"[FAIL] {error}") from error
