from collections.abc import Callable

from ..membership.membership_table import MembershipView, Status

class QuotaCalculator:
    def __init__(
            self, 
            limit: int, 
            n_0: int, 
            membership_reader: Callable[[], tuple[MembershipView, ...]], 
            hold_ns: int
        ):
        self.limit = limit
        self.n_0 = n_0
        self._membership_reader = membership_reader
        self.hold_ns = hold_ns

    def quota_ns(self, now_ns: int) -> tuple[int, int]:
        members = self.read_membership();
        n = len(members)

        for member in members:
            if member.status in [Status.ALIVE, Status.SUSPECT]:
                continue
            
            if member.dead_since_ns + self.hold_ns < now_ns:
                n -= 1

        q = self.limit // n
        return (n, q)

    def read_membership(self) -> tuple[MembershipView, ...]:
        return self._membership_reader();
