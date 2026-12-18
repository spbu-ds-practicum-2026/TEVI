"""State reconstructed from the structured logs, independently of any scenario."""

from bisect import bisect_left, bisect_right, insort_right
from collections import Counter, defaultdict
from dataclasses import dataclass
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


@dataclass(frozen=True)
class MembershipChange:
    ts_ns: int
    status: str
    incarnation: int


class MembershipChecker(Checker):
    def __init__(self, verbose: bool = False) -> None:
        self.verbose = verbose
        self.inits: dict[str, list[Event]] = defaultdict(list)
        self.generations: dict[str, int] = {}
        self.history: dict[tuple[str, str], list[MembershipChange]] = defaultdict(list)
        self._tables: dict[str, dict[str, tuple[str, int]]] = {}

    def process_event(self, event: Event) -> None:
        source = event["source"]
        if source == "distributor":
            return
        if event["event"] == "init":
            self.inits[source].append(event)
            self.generations[source] = event["generation"]
            self._tables[source] = {}
            entries = event["table"]
        elif event["event"] == "membership_changed":
            entries = event["changes"]
        else:
            return
        for row in entries:
            node, status, inc = row["node_id"], row["status"], row["incarnation"]
            changes = self.history[source, node]
            if self.verbose and changes:
                previous = changes[-1]
                if previous.status != status:
                    print(f"[MEMBERSHIP] {source}: {node} -> {status.capitalize()}")
                if previous.incarnation != inc:
                    print(f"[INCARNATION] {source}: {node} {previous.incarnation} -> {inc}")
            changes.append(MembershipChange(event["ts_ns"], status, inc))
            self._tables[source][node] = (status, inc)

    def dead_since(self, observer: str, node: str, at_ns: int) -> int | None:
        """Local Dead record still in effect at the requested instant."""
        for change in reversed(self.history[observer, node]):
            if change.ts_ns <= at_ns:
                return change.ts_ns if change.status == "dead" else None
        return None

    def get_table(self, node_id: str) -> dict[str, tuple[str, int]]:
        return self._tables[node_id].copy()

    def consistent(self, nodes: set[str], status: str | None = None) -> bool:
        if not nodes or self._tables.keys() != nodes:
            return False
        table = next(iter(self._tables.values()))
        return (table.keys() == nodes and all(t == table for t in self._tables.values())
                and (status is None or all(s == status for s, _ in table.values())))


class QuotaChecker(Checker):
    def __init__(self, verbose: bool = False) -> None:
        self.verbose = verbose
        self.quotas: dict[str, tuple[int, int]] = {}
        self.history: dict[str, list[Event]] = defaultdict(list)

    def process_event(self, event: Event) -> None:
        node = event["source"]
        if node != "distributor" and event["event"] in ("init", "quota_changed"):
            if self.verbose and node in self.quotas:
                n, q = self.quotas[node]
                print(f"[QUOTA] {node}: {q} -> {event['q']} (n={n} -> {event['n']})")
            self.quotas[node] = event["n"], event["q"]
            self.history[node].append(event)

    def matches(self, nodes: set[str], n: int, q: int) -> bool:
        return self.quotas == dict.fromkeys(nodes, (n, q))


class RoutingChecker(Checker):
    def __init__(self, verbose: bool = False, show_changes: bool = False) -> None:
        self.verbose = verbose
        self.show_changes = show_changes
        self.initialized = False
        self.routable_ids: list[str] = []
        self.history: list[Event] = []
        self.attempts: list[Event] = []

    def process_event(self, event: Event) -> None:
        if event["source"] != "distributor":
            return
        if event["event"] == "init":
            self.initialized = True
        if event["event"] in ("init", "routing_changed"):
            self.routable_ids = list(event["routable_ids"])
            self.history.append(event)
            if self.show_changes:
                print("[ROUTING]", ", ".join(self.routable_ids) or "∅")
        elif event["event"] == "forward_attempt":
            self.attempts.append(event)
            if self.verbose:
                print(f"[SEND] user={event['user_id']} request={event['request_id']} node={event['node_id']}")

    def check_no_attempts(self, node: str, start_ns: int, end_ns: int) -> None:
        for attempt in self.attempts:
            if attempt["node_id"] == node and start_ns <= attempt["ts_ns"] < end_ns:
                raise AssertionError(f"{node}: пересылка {attempt['request_id']} в {attempt['ts_ns']} "
                                     f"в запрещённом интервале [{start_ns}, {end_ns})")


@dataclass
class Quarantine:
    start_ns: int
    deadline_ns: int
    end_ns: int | None = None
    reason: str | None = None


class QuarantineChecker(Checker):
    def __init__(self, t_start: float, verbose: bool = False) -> None:
        self.duration_ns = round(t_start * 1_000_000_000)
        self.verbose = verbose
        self.current: dict[str, Quarantine] = {}
        self.history: dict[str, list[Quarantine]] = defaultdict(list)

    def process_event(self, event: Event) -> None:
        if event["source"] != "distributor":
            return
        if event["event"] == "quarantine_started":
            node, deadline = event["node_id"], event["deadline_ns"]
            if node in self.current:
                raise AssertionError(f"{node}: повторное начало карантина")
            period = Quarantine(deadline - self.duration_ns, deadline)
            self.current[node] = period
            self.history[node].append(period)
            if self.verbose:
                print(f"[QUARANTINE] {node}: started")
        elif event["event"] == "quarantine_ended":
            node, end, reason = event["node_id"], event["ts_ns"], event["reason"]
            if node not in self.current or reason not in ("expired", "removed"):
                raise AssertionError(f"{node}: некорректное завершение карантина ({reason})")
            period = self.current[node]
            if reason == "expired" and end < period.deadline_ns:
                raise AssertionError(f"{node}: карантин истёк в {end} до срока {period.deadline_ns}")
            period.end_ns, period.reason = end, reason
            del self.current[node]
            if self.verbose:
                print(f"[QUARANTINE] {node}: {reason} | {(end - period.start_ns) / 1e9:.3f} s")


def check_hold(membership: MembershipChecker, observer: str, excluded: str,
               raised_at_ns: int, t_hold: float, tolerance_ns: int = 1_000_000) -> float:
    """Compare a particular local quota increase with its corresponding Dead record."""
    dead = membership.dead_since(observer, excluded, raised_at_ns)
    if dead is None:
        raise AssertionError(f"{observer}: при повышении квоты в {raised_at_ns} нет Dead для {excluded}")
    elapsed = raised_at_ns - dead
    if elapsed + tolerance_ns < round(t_hold * 1e9):
        raise AssertionError(f"{observer}: T_hold для {excluded} {elapsed / 1e9:.6f} с < {t_hold} с")
    return elapsed / 1e9
