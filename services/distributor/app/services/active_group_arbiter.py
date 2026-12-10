from ..config import Config


class ActiveGroupArbiter:
    def __init__(self, config: Config) -> None:
        self._config = config

    def get_active_group(self) -> list[str]:
        return sorted(self._config.nodes)
