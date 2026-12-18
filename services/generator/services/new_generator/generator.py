import asyncio
import math
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from itertools import count

import httpx


_REQUEST_TIMEOUT = 5.0


@dataclass(frozen=True, slots=True)
class RequestResult:
    received_at: datetime
    user_id: str
    request_id: str
    status: int | str


@dataclass(slots=True)
class _User:
    stopping: asyncio.Event
    task: asyncio.Task[None]


class Generator:
    """Send requests and deliver results on the caller's asyncio event loop."""
    def __init__(self, url: str, interval: float, on_result: Callable[[RequestResult], None],) -> None:
        if not math.isfinite(interval) or interval <= 0:
            raise ValueError("interval must be a finite number greater than zero")
        try:
            self._url = httpx.URL(url)
        except httpx.InvalidURL as error:
            raise ValueError(f"Invalid distributor URL: {error}") from error
        if self._url.scheme not in {"http", "https"} or not self._url.host:
            raise ValueError("url must be an absolute HTTP or HTTPS URL")

        self._interval = interval
        self._on_result = on_result
        self._request_ids = count(1)
        self._users: dict[str, _User] = {}
        self._failure: Exception | None = None
        self._failed = asyncio.Event()
        self._close_task: asyncio.Task[None] | None = None
        self._client = httpx.AsyncClient(
            timeout=None,
            trust_env=False,
            limits=httpx.Limits(max_connections=None, max_keepalive_connections=20))

    def start(self, user_id: str | int) -> None:
        """Schedule requests for a user on the running event loop."""
        if self._close_task is not None:
            raise RuntimeError("The generator is closed")
        user_id = str(user_id)
        if not user_id.isascii() or not user_id.isprintable() or user_id != user_id.strip():
            raise ValueError("user_id must be nonempty printable ASCII without surrounding spaces")
        if user_id in self._users:
            return

        loop = asyncio.get_running_loop()
        stopping = asyncio.Event()
        task = loop.create_task(self._generate(user_id, stopping))
        task.add_done_callback(self._observe_failure)
        self._users[user_id] = _User(stopping, task)

    async def stop(self, user_id: str | int) -> None:
        """Stop scheduling requests for a user and wait for their results."""
        user = self._users.get(str(user_id))
        if user is not None:
            await self._stop_users((user,))

    async def stop_all(self) -> None:
        """Stop all current users before waiting for any pending results."""
        await self._stop_users(tuple(self._users.values()))

    async def close(self) -> None:
        """Drain the generator and close its HTTP client."""
        if self._close_task is None:
            self._close_task = asyncio.create_task(self._close())
        await asyncio.shield(self._close_task)

    async def wait_failure(self) -> Exception:
        """Wait for an unexpected background error, including a failed callback."""
        await self._failed.wait()
        assert self._failure is not None
        return self._failure

    def _record_failure(self, error: Exception) -> None:
        if self._failure is None:
            self._failure = error
            self._failed.set()

    def _observe_failure(self, task: asyncio.Task[None]) -> None:
        if not task.cancelled() and isinstance(error := task.exception(), Exception):
            self._record_failure(error)

    @staticmethod
    async def _stop_users(users: tuple[_User, ...]) -> None:
        for user in users:
            user.stopping.set()
        if users:
            results = await asyncio.gather(
                *(asyncio.shield(user.task) for user in users), return_exceptions=True,
            )
            for result in results:
                if isinstance(result, BaseException):
                    raise result

    async def _close(self) -> None:
        try:
            await self.stop_all()
        finally:
            await self._client.aclose()

    async def _generate(self, user_id: str, stopping: asyncio.Event) -> None:
        pending: set[asyncio.Task[None]] = set()
        try:
            while not stopping.is_set():
                request_id = str(next(self._request_ids))
                task = asyncio.create_task(self._send(user_id, request_id))
                pending.add(task)
                task.add_done_callback(self._observe_failure)
                task.add_done_callback(pending.discard)

                try:
                    async with asyncio.timeout(self._interval):
                        await stopping.wait()
                except TimeoutError:
                    pass

        finally:
            try:
                await asyncio.gather(*pending, return_exceptions=True)
            finally:
                del self._users[user_id]

    async def _send(self, user_id: str, request_id: str) -> None:
        headers = {"X-User-Id": user_id, "X-Request-Id": request_id}
        status: int | str
        try:
            async with asyncio.timeout(_REQUEST_TIMEOUT):
                response = await self._client.post(self._url, headers=headers, json={"message": "demo"})
            status = response.status_code
        except (TimeoutError, httpx.TimeoutException):
            status = "TIMEOUT"
        except httpx.RequestError as error:
            status = type(error).__name__

        result = RequestResult(datetime.now().astimezone(), user_id, request_id, status)
        try:
            self._on_result(result)
        except Exception as error:
            self._record_failure(error)
            asyncio.get_running_loop().call_exception_handler({"message": "Generator result callback failed", "exception": error})
