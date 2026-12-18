import asyncio
import math
from abc import ABC, abstractmethod
from collections.abc import Callable, Iterable

from ..generator import Generator, RequestResult
from .checker import Checker, Event
from .collector import EventCollector

Condition = Callable[[], bool]


class Scenario(ABC):
    """Run one test and own the lifetimes of its generator and log collector."""

    def __init__(
        self, generator: Generator, collector: EventCollector, checkers: Iterable[Checker] = (),
    ) -> None:
        self.generator = generator
        self.collector = collector
        self.checkers = tuple(checkers)
        self._changed = asyncio.Event()
        self._failure: asyncio.Future[Exception] | None = None
        self._events: asyncio.Task[None] | None = None
        self._generator_failure: asyncio.Task[None] | None = None
        self._finish: asyncio.Task[None] | None = None

    @abstractmethod
    async def check_scenario(self) -> None:
        """Perform the test. Raise an exception if the requirements are violated."""

    def process_result(self, result: RequestResult) -> None:
        """Optionally store the information needed from a client request."""

    def on_result(self, result: RequestResult) -> None:
        """Forward a Generator callback and wake an active condition wait."""
        try:
            self.process_result(result)
        except Exception as error:
            self._record_failure(error)
        finally:
            self._changed.set()

    def process_event(self, event: Event) -> None:
        """Pass the event to every checker in the order they were registered."""
        for checker in self.checkers:
            try:
                checker.process_event(event)
            except Exception as error:
                self._record_failure(error)

    async def wait_until(self, condition: Condition, timeout: float) -> None:
        """Recheck a synchronous condition on log events and client results."""
        if self._failure is None:
            raise RuntimeError("wait_until() is available inside run()")
        if not math.isfinite(timeout) or timeout < 0:
            raise ValueError("timeout must be finite and nonnegative")
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout
        self._changed.clear()
        self._raise_if_failed()
        if condition():
            return

        timer = asyncio.timeout_at(deadline)
        try:
            async with timer:
                while loop.time() < deadline:
                    await self._changed.wait()
                    if loop.time() >= deadline:
                        break
                    self._changed.clear()
                    self._raise_if_failed()
                    if condition():
                        return
        except TimeoutError:
            if not timer.expired():
                raise
        raise TimeoutError(f"Scenario condition was not met within {timeout:g} seconds")

    async def finish_observations(self) -> None:
        """Stop the load, drain client results, and apply the final log records."""
        if self._events is None:
            raise RuntimeError("Observations have not started")
        if self._finish is None:
            self._finish = asyncio.create_task(self._finish_observations())
        await asyncio.shield(self._finish)
        self._raise_if_failed()

    async def run(self) -> None:
        """Return after a successful test and cleanup, or propagate the failure."""
        if self._failure is not None:
            raise RuntimeError("Create a new scenario for each run")

        self._failure = asyncio.get_running_loop().create_future()
        errors: list[BaseException] = []
        body = None
        try:
            await self.collector.start()
            self._events = asyncio.create_task(self._dispatch_events())
            self._generator_failure = asyncio.create_task(self._watch_generator())
            body = asyncio.create_task(self.check_scenario())
            await asyncio.wait((body, self._failure), return_when=asyncio.FIRST_COMPLETED)
        except BaseException as error:
            errors.append(error)

        shutdown = asyncio.create_task(self._shutdown(body, errors))
        while not shutdown.done():
            try:
                await asyncio.shield(shutdown)
            except asyncio.CancelledError as error:
                errors.append(error)
        shutdown.result()

        if self._failure.done():
            errors.append(self._failure.result())
        unique = list({id(error): error for error in errors}.values())
        if len(unique) == 1:
            raise unique[0]
        if unique:
            raise BaseExceptionGroup("Scenario failed", unique)

    async def _dispatch_events(self) -> None:
        try:
            while (event := await self.collector.next_event()) is not None:
                try:
                    self.process_event(event)
                except Exception as error:
                    self._record_failure(error)
                self._changed.set()
                await asyncio.sleep(0)
        except Exception as error:
            self._record_failure(error)

    async def _watch_generator(self) -> None:
        try:
            error = await self.generator.wait_failure()
        except Exception as watcher_error:
            error = watcher_error
        self._record_failure(error)

    def _record_failure(self, error: Exception) -> None:
        if self._failure is None:
            raise error
        if not self._failure.done():
            self._failure.set_result(error)
        self._changed.set()

    def _raise_if_failed(self) -> None:
        if self._failure is not None and self._failure.done():
            raise self._failure.result()

    async def _finish_observations(self) -> None:
        assert self._events is not None
        try:
            await self.generator.stop_all()
        except Exception as error:
            self._record_failure(error)
        await self.collector.stop()
        await self._events

    async def _shutdown(self, body: asyncio.Task[None] | None, errors: list[BaseException]) -> None:
        if body is not None:
            cancelled = body.cancel()
            try:
                await body
            except asyncio.CancelledError as error:
                if not cancelled:
                    errors.append(error)
            except BaseException as error:
                errors.append(error)

        if self._events is not None:
            try:
                await self.finish_observations()
            except BaseException as error:
                errors.append(error)

        for close in (self.collector.close, self.generator.close):
            try:
                await close()
            except BaseException as error:
                errors.append(error)

        if self._events is not None:
            try:
                await self._events
            except BaseException as error:
                errors.append(error)
        if self._generator_failure is not None:
            if not self._generator_failure.done():
                self._generator_failure.cancel()
            try:
                await self._generator_failure
            except asyncio.CancelledError:
                pass
            except BaseException as error:
                errors.append(error)
