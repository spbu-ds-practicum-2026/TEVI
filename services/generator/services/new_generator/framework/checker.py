from abc import ABC, abstractmethod
from typing import Any

Event = dict[str, Any]


class Checker(ABC):
    """Keep the observations needed to check one property of the system."""

    @abstractmethod
    def process_event(self, event: Event) -> None:
        """Observe an event synchronously. Ignore events outside this checker's scope."""
