"""D01. Все границы интервалов и длительности заданы в монотонных нс."""

from operator import itemgetter

from .checker import Checker, Event


class DelayChecker(Checker):
    def __init__(self) -> None:
        self.exchanges: list[Event] = []
        self.requests: list[Event] = []
        self.membership: list[Event] = []
        self.routes: list[Event] = []

    def process_event(self, event: Event) -> None:
        kind = event["event"]
        if kind == "gossip_exchange":
            self.exchanges.append(event)
        elif kind in ("forward_attempt", "admission"):
            self.requests.append(event)
        elif kind == "routing_changed" or (kind == "init" and event["source"] == "distributor"):
            self.routes.append(event)
        elif kind in ("init", "membership_changed"):
            self.membership.append(event)

    def gossip(self, start: int, end: int) -> list[int]:
        return [e["ts_ns"] - e["started_at_ns"] for e in self.exchanges
                if e["success"] and start <= e["started_at_ns"] <= e["ts_ns"] < end]

    def request_delays(self, start: int, end: int) -> list[int]:
        pending = {}
        samples = []
        for e in sorted(self.requests, key=lambda e: (e["ts_ns"], e["event"] == "admission")):
            ts = e["ts_ns"]
            if not start <= ts < end:
                continue
            user, request = e["user_id"], e["request_id"]
            if e["event"] == "forward_attempt":
                # В рамках запроса распределитель выбирает каждый узел не более раза.
                pending[user, request, e["node_id"]] = ts
            else:
                sent = pending.pop((user, request, e["source"]), None)
                if sent is not None:
                    samples.append(ts - sent)
        return samples

    def _changes(self, target: str, observers: set[str], end: int):
        for event in sorted(self.membership, key=itemgetter("ts_ns")):
            if event["ts_ns"] >= end:
                break
            if event["source"] not in observers:
                continue
            rows = event["table"] if event["event"] == "init" else event["changes"]
            for row in rows:
                if row["node_id"] == target:
                    yield event, (row["status"], row["incarnation"])

    def sync(self, target: str, status: str, observers: set[str], start: int, end: int) -> list[int]:
        """Одна выборка на полностью распространённую версию записи."""
        current = {}
        first = {}
        excluded = set()
        samples = []
        for event, state in self._changes(target, observers, end):
            node, ts = event["source"], event["ts_ns"]
            previous = current.get(node)
            if previous == state:
                continue
            if previous is not None:
                # Один участник уже заменил версию до завершения распространения.
                excluded.add(previous)
            current[node] = state
            if ts < start:
                excluded.add(state)
            if state[0] != status or state in excluded:
                continue
            first.setdefault(state, ts)
            if all(current.get(n) == state for n in observers):
                samples.append(ts - first[state])
                excluded.add(state)
        return samples

    def route(self, target: str, observers: set[str], start: int, end: int,
              *, stage: int | None = None) -> list[int]:
        dead = next((e["ts_ns"] for e, state in self._changes(target, observers, end)
                     if e["ts_ns"] >= start and e["event"] == "membership_changed"
                     and state[0] == "dead"), None)
        if dead is None:
            return []
        routed = False
        removed = None
        for e in sorted(self.routes, key=itemgetter("ts_ns")):
            ts = e["ts_ns"]
            if ts >= end:
                break
            present = target in e["routable_ids"]
            if e["event"] == "routing_changed" and ts >= start and routed and not present:
                removed = ts
            if present and removed is not None:
                return []  # Исключение не сохранилось до восстановления.
            routed = present
        if removed is None or any(e["event"] == "forward_attempt" and e["node_id"] == target
                                  and removed <= e["ts_ns"] < end for e in self.requests):
            return []
        difference = removed - dead
        delay = max(0, difference)
        if stage is not None:
            print(f"[D_ROUTE] stage={stage} node={target}")
            print(f"  Excluded at: {removed} ns")
            print(f"  Dead at: {dead} ns")
            print(f"  Raw difference: {difference / 1e9:+.9f} s")
            print(f"  D_route: {delay / 1e9:.9f} s")
        return [delay]
