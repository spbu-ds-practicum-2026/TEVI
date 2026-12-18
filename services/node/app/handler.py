from __future__ import annotations

import json
import logging

from .services.rate_limiter.quota_observer import QuotaObserver
from .services.rate_limiter.rate_limiter import RateLimiter
from .services.rate_limiter.request_version import RequestVersion
from .transport import Transport, TransportError

log = logging.getLogger(__name__)
log_events = logging.getLogger("events")


class NodeHandler:
    def __init__(self, table, limiter: RateLimiter, transport: Transport, *,
                 observer: QuotaObserver, self_id: str, target_addr: str,
                 handle_timeout_s: float = 0.5) -> None:
        self._table = table
        self._limiter = limiter
        self._observer = observer
        self._transport = transport
        self._self_id = self_id
        self._target = target_addr
        self._t_handle = handle_timeout_s

    async def handle(self, raw: bytes, headers: dict):
        user_id = headers.get("x-user-id")
        if not user_id:
            return 400, {"error": "missing X-User-Id"}
        request_id = headers.get("x-request-id", "")

        if not self._table.self_ready():
            return 503, {"error": "startup hold"}

        gen = headers.get("x-node-generation")
        issued = headers.get("x-node-issued-at-ns")
        if not all(isinstance(v, str) and v.isascii() and v.isdecimal() for v in (gen, issued)):
            return 503, {"error": "invalid version"}
        try:
            version = RequestVersion(generation=int(gen), issued_at_ns=int(issued))
        except ValueError:
            return 503, {"error": "invalid version"}

        decision = self._limiter.allow(user_id, version)
        if decision.reason == "invalid_version":
            return 503, {"error": "invalid version"}
        if not decision.allowed:
            self._observer.observe(self._limiter.clock_ns())
            return 429, {"error": "quota exhausted"}

        self._observer.observe(decision.admitted_at_ns)
        log_events.info(json.dumps({
            "event": "admission", "source": self._self_id,
            "ts_ns": decision.admitted_at_ns, "user_id": user_id,
            "request_id": request_id,
            "n": decision.n, "q": decision.q}, ensure_ascii=False))

        fwd_headers = {"X-Request-Id": request_id}
        req_ctype = headers.get("content-type")
        if req_ctype is not None:
            fwd_headers["Content-Type"] = req_ctype

        try:
            status, body, ctype = await self._transport.post_raw(
                self._target, "/handle", raw,
                timeout_s=self._t_handle,
                headers=fwd_headers,
            )
        except TransportError as exc:
            log.warning("target %s failed: %s", self._target, exc)
            return 502, {"error": "target unavailable"}

        return status, body, ctype
