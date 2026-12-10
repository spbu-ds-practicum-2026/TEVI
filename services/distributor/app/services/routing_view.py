from .liveness_view import LivenessView


class RoutingView:
    def __init__(self, liveness_view: LivenessView) -> None:
        self._liveness_view = liveness_view

    def get_quarantined_ids(self) -> list[str]:
        return []

    def get_routable_ids(self) -> list[str]:
        return self._liveness_view.live_nodes()
