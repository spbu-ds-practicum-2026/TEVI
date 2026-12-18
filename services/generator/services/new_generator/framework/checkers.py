"""State reconstructed from the structured logs, independently of any scenario."""

from bisect import bisect_left, bisect_right, insort_right
from collections import Counter, defaultdict
from operator import itemgetter

from .checker import Checker, Event

_timestamp = itemgetter(0)


class LimitChecker(Checker):
    """Keep (time, node, request) for every admission. Both window ends are inclusive."""

    def __init__(self, L: int, T: float) -> None:
        self.limit = L
        self.window_ns = round(T * 1_000_000_000)
        self._history: dict[str, list[tuple[int, str, str]]] = defaultdict(list)
        self._max: dict[str, int] = defaultdict(int)

    def process_event(self, event: Event) -> None:
        if event["event"] != "admission":
            return
        user = str(event["user_id"])
        ts = event["ts_ns"]
        rows = self._history[user]
        insort_right(rows, (ts, event["source"], str(event["request_id"])), key=_timestamp)

        # A count can only increase at an admission. For a late arrival also
        # check later right endpoints whose windows still include this timestamp.
        end = bisect_right(rows, ts + self.window_ns, key=_timestamp)
        right = bisect_right(rows, ts, key=_timestamp)
        while True:
            at = rows[right - 1][0]
            left = bisect_left(rows, at - self.window_ns, key=_timestamp)
            count = right - left
            self._max[user] = max(self._max[user], count)
            if count > self.limit:
                raise AssertionError(
                    f"user={user} окно [{at - self.window_ns}, {at}] нс: "
                    f"{count} допусков при L={self.limit}, request={event['request_id']}"
                )
            if right == end:
                break
            right = bisect_right(rows, rows[right][0], lo=right, key=_timestamp)

    def get_count(self, user_id: str | int, ts_ns: int) -> int:
        rows = self._history.get(str(user_id), [])
        return (bisect_right(rows, ts_ns, key=_timestamp)
                - bisect_left(rows, ts_ns - self.window_ns, key=_timestamp))

    def get_max(self, user_id: str | int) -> int:
        return self._max.get(str(user_id), 0)

    def get_max_by_node(self, user_id: str | int) -> Counter[str]:
        """Independent per-node maxima over all inclusive windows of this user."""
        rows = self._history.get(str(user_id), [])
        counts = Counter()
        maxima = Counter()
        left = 0
        for ts, node, _ in rows:
            while rows[left][0] < ts - self.window_ns:
                counts[rows[left][1]] -= 1
                left += 1
            counts[node] += 1
            # Only the node receiving this admission can set a new maximum.
            maxima[node] = max(maxima[node], counts[node])
        return maxima

    def peak_by_node(self, user_id: str | int, request_ids: set[str]) -> Counter[str]:
        """Counts in the first busiest window restricted to the supplied requests."""
        rows = [r for r in self._history.get(str(user_id), []) if r[2] in request_ids]
        left = start = size = 0
        for right, (ts, _, _) in enumerate(rows):
            while rows[left][0] < ts - self.window_ns:
                left += 1
            if right - left + 1 > size:
                start, size = left, right - left + 1
        return Counter(node for _, node, _ in rows[start:start + size])


class MembershipChecker(Checker):
    def __init__(self) -> None:
        self._tables: dict[str, dict[str, tuple[str, int]]] = {}

    def process_event(self, event: Event) -> None:
        source = event["source"]
        if source == "distributor":
            return
        if event["event"] == "init":
            self._tables[source] = {}
            entries = event["table"]
        elif event["event"] == "membership_changed":
            entries = event["changes"]
        else:
            return
        for row in entries:
            self._tables[source][row["node_id"]] = (row["status"], row["incarnation"])

    def get_table(self, node_id: str) -> dict[str, tuple[str, int]]:
        return self._tables[node_id].copy()

    def consistent(self, nodes: set[str], status: str | None = None) -> bool:
        if not nodes or self._tables.keys() != nodes:
            return False
        table = next(iter(self._tables.values()))
        return (table.keys() == nodes and all(t == table for t in self._tables.values())
                and (status is None or all(s == status for s, _ in table.values())))


class QuotaChecker(Checker):
    def __init__(self) -> None:
        self.quotas: dict[str, tuple[int, int]] = {}

    def process_event(self, event: Event) -> None:
        if event["source"] != "distributor" and event["event"] in ("init", "quota_changed"):
            self.quotas[event["source"]] = event["n"], event["q"]

    def matches(self, nodes: set[str], n: int, q: int) -> bool:
        return self.quotas == dict.fromkeys(nodes, (n, q))


class RoutingChecker(Checker):
    def __init__(self, verbose: bool = False) -> None:
        self.verbose = verbose
        self.initialized = False
        self.routable_ids: list[str] = []

    def process_event(self, event: Event) -> None:
        if event["source"] != "distributor":
            return
        if event["event"] == "init":
            self.initialized = True
        if event["event"] in ("init", "routing_changed"):
            self.routable_ids = list(event["routable_ids"])
        elif event["event"] == "forward_attempt" and self.verbose:
            print(f"[SEND] user={event['user_id']} request={event['request_id']} node={event['node_id']}")
