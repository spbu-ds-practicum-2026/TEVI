from collections.abc import Callable

from .active_group_arbiter import ActiveGroupArbiter
from .liveness_view import LivenessView


class RoutingView:
    def __init__(
        self,
        liveness_view: LivenessView,
        active_group_arbiter: ActiveGroupArbiter,
        t_start: float,
        clock: Callable[[], float],
    ) -> None:
        self._liveness_view = liveness_view
        self._active_group_arbiter = active_group_arbiter
        self._t_start = t_start
        self._clock = clock
        # The keys are the current candidates, including those whose quarantine has expired.
        self._quarantine_until: dict[str, float] = {}

    def update(self) -> None:
        candidates = set(self._liveness_view.live_nodes()).intersection(
            self._active_group_arbiter.get_active_group()
        )
        deadline = self._clock() + self._t_start
        self._quarantine_until = {
            node_id: self._quarantine_until.get(node_id, deadline)
            for node_id in candidates
        }

    def get_quarantined_ids(self) -> list[str]:
        now = self._clock()
        return sorted(
            node_id for node_id, deadline in self._quarantine_until.items() if now < deadline
        )

    def get_routable_ids(self) -> list[str]:
        now = self._clock()
        return sorted(
            node_id for node_id, deadline in self._quarantine_until.items() if now >= deadline
        )

    def get_snapshot(self) -> tuple[list[str], list[str]]:
        now = self._clock()
        quarantined_ids = []
        routable_ids = []
        for node_id in sorted(self._quarantine_until):
            if now < self._quarantine_until[node_id]:
                quarantined_ids.append(node_id)
            else:
                routable_ids.append(node_id)
        return quarantined_ids, routable_ids
