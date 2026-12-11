import asyncio
from unittest.mock import Mock

import pytest

from app import main


@pytest.fixture
def routing_clock(monkeypatch):
    clock = Mock(return_value=100.0)
    monkeypatch.setattr(main, "monotonic", clock)
    return clock


@pytest.fixture(autouse=True)
def pause_arbiter(monkeypatch):
    async def wait_for_shutdown(period):
        await asyncio.Event().wait()

    monkeypatch.setattr(main, "sleep", wait_for_shutdown)
