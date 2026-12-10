from unittest.mock import Mock

import pytest

from app import main


@pytest.fixture
def routing_clock(monkeypatch):
    clock = Mock(return_value=100.0)
    monkeypatch.setattr(main, "monotonic", clock)
    return clock
