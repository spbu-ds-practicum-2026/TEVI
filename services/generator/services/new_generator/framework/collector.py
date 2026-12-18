import asyncio
import json
import math
import os
import re
import signal
from collections import defaultdict
from collections.abc import AsyncIterator, Callable, Iterable
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path

from .checker import Event

_COMPOSE_PREFIX = re.compile(rb"^([\w.-]+)\s*\|\s*")
_RFC3339 = rb"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,9})?(?:Z|[+-]\d{2}:\d{2})"
_TIMESTAMP_PREFIX = re.compile(rb"^" + _RFC3339 + rb"\s+")


class LogCollectionError(RuntimeError):
    """The log stream could not be read or verified."""


def _invalid_json_constant(value: str) -> None:
    raise ValueError(f"{value} is not valid JSON")


def _parse_line(line: bytes) -> tuple[str, bytes, Event] | None:
    line = line.strip()
    prefix = _COMPOSE_PREFIX.match(line)
    record = line[prefix.end():] if prefix else line
    payload = _TIMESTAMP_PREFIX.sub(b"", record, count=1)
    if not payload.startswith(b"{"):
        return None

    try:
        event = json.loads(payload, parse_constant=_invalid_json_constant)
    except ValueError as error:
        origin = prefix[1].decode() if prefix else "Docker Compose"
        raise LogCollectionError(f"{origin}: invalid JSON event: {error}") from error
    if "event" not in event and not {"source", "ts_ns"} <= event.keys():
        return None
    if (
        not isinstance(event.get("event"), str)
        or not event["event"].strip()
        or not isinstance(event.get("source"), str)
        or not event["source"].strip()
        or type(event.get("ts_ns")) is not int
        or event["ts_ns"] < 0
    ):
        origin = prefix[1].decode() if prefix else "Docker Compose"
        raise LogCollectionError(f"{origin}: invalid event, source or ts_ns")

    # Keep Docker's timestamp for comparing the two reads. The event stays intact.
    stream = prefix[1].decode() if prefix else event["source"]
    return stream, record, event


@asynccontextmanager
async def _subprocess(
    command: tuple[str, ...],
) -> AsyncIterator[tuple[asyncio.subprocess.Process, asyncio.Task[bytes]]]:
    try:
        process = await asyncio.create_subprocess_exec(
            *command, stdin=asyncio.subprocess.DEVNULL,
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
            limit=1024 * 1024, start_new_session=os.name == "posix",
        )
    except OSError as error:
        raise LogCollectionError(f"Cannot start {command[0]}: {error}") from error

    diagnostics = asyncio.create_task(process.stderr.read())
    try:
        yield process, diagnostics
    finally:
        if process.returncode is None or not process.stdout.at_eof() or not diagnostics.done():
            try:
                if os.name == "posix":
                    # The Docker CLI can leave its Compose plugin holding the pipes.
                    os.killpg(process.pid, signal.SIGKILL)
                elif process.returncode is None:
                    process.kill()
            except ProcessLookupError:
                pass
        # A subprocess wait can stall with unread pipe data even after a kill.
        while await process.stdout.read(65536):
            pass
        await process.wait()
        await diagnostics


async def _check_exit(
    process: asyncio.subprocess.Process,
    diagnostics: asyncio.Task[bytes],
    operation: str,
    statuses: tuple[int, ...] = (0,),
) -> None:
    status = await process.wait()
    stderr = (await diagnostics).decode(errors="replace").strip()
    if status not in statuses or "can't retrieve logs" in stderr.lower():
        detail = f": {stderr}" if stderr else ""
        raise LogCollectionError(f"{operation} exited with status {status}{detail}")


class EventCollector:
    """Read live Compose logs and verify the retained journal at a fixed boundary."""

    def __init__(
        self,
        compose_file: str | Path,
        services: Iterable[str],
        *,
        since: datetime,
        project_name: str | None = None,
        command_timeout: float = 30,
        validate_event: Callable[[Event], None] | None = None,
    ) -> None:
        self._services = tuple(services)
        if not self._services or len(set(self._services)) != len(self._services):
            raise ValueError("Select distinct Compose services")
        if any(not service or service.startswith("-") for service in self._services):
            raise ValueError("Invalid Compose service name")
        if since.utcoffset() is None:
            raise ValueError("since must have a time zone")
        if not math.isfinite(command_timeout) or command_timeout <= 0:
            raise ValueError("command_timeout must be positive and finite")

        self._since = since.astimezone(timezone.utc).isoformat()
        self._timeout = command_timeout
        self._validate_event = validate_event
        self._compose = ("docker", "compose", "-f", str(compose_file))
        if project_name is not None:
            self._compose += ("-p", project_name)

        self._containers: dict[bytes, bytes] = {}
        self._published: dict[str, list[bytes]] = defaultdict(list)
        self._queue: asyncio.Queue[Event | None] = asyncio.Queue()
        self._error: Exception | None = None
        self._ended = False
        self._closed = False
        self._ready = asyncio.Event()
        self._follow: asyncio.Task[None] | None = None
        self._process: asyncio.subprocess.Process | None = None
        self._stopping_follow = False
        self._finish: asyncio.Task[None] | None = None

    async def start(self) -> None:
        """Start following retained and live logs from the beginning of the run."""
        if self._closed or self._follow is not None:
            raise RuntimeError("The collector can only be started once")
        self._containers = await self._container_ids()
        self._follow = asyncio.create_task(self._read_follow())

    async def next_event(self) -> Event | None:
        """Read the next event, or return None at the verified end of the stream."""
        if self._follow is None and not self._ended:
            raise RuntimeError("Start the collector before reading events")
        event = await self._queue.get()
        if event is None:
            self._queue.put_nowait(None)
            if self._error is not None:
                raise self._error
        return event

    async def stop(self) -> None:
        """Seal and verify the log interval, leaving remaining events available."""
        if self._finish is None:
            if self._follow is None or self._closed:
                raise RuntimeError("The collector is not running")
            self._finish = asyncio.create_task(self._read_to_end())
        await asyncio.shield(self._finish)

    async def close(self) -> None:
        """Release subprocesses. Closing an unsealed stream cannot verify it."""
        if self._closed:
            return
        self._closed = True
        if self._finish is not None:
            # stop() and next_event() report errors; close() only frees resources.
            await asyncio.gather(asyncio.shield(self._finish), return_exceptions=True)
            return
        try:
            if self._follow is not None:
                await self._stop_follow()
        finally:
            self._published.clear()
            self._end(LogCollectionError("Log collection closed before verification"))

    async def _command(self, command: tuple[str, ...], operation: str) -> bytes:
        try:
            async with asyncio.timeout(self._timeout), _subprocess(command) as (process, diagnostics):
                output = await process.stdout.read()
                await _check_exit(process, diagnostics, operation)
                return output.strip()
        except TimeoutError as error:
            raise LogCollectionError(f"{operation} timed out") from error

    async def _container_ids(self) -> dict[bytes, bytes]:
        output = await self._command(
            self._compose + ("ps", "--all", "--format", "{{.Service}} {{.ID}}", *self._services),
            "Reading Compose containers",
        )
        containers = {}
        for line in output.splitlines():
            service, _, container = line.partition(b" ")
            if not container or service in containers:
                raise LogCollectionError("Expected one retained container per selected Compose service")
            containers[service] = container
        if containers.keys() != {service.encode() for service in self._services}:
            raise LogCollectionError("A selected Compose service has no retained container")
        return containers

    def _log_command(self, *options: str) -> tuple[str, ...]:
        return self._compose + (
            "logs", "--no-color", "--timestamps", "--since", self._since,
            *options, *self._services,
        )

    def _read_event(self, line: bytes) -> tuple[str, bytes, Event] | None:
        parsed = _parse_line(line)
        if parsed is not None and self._validate_event is not None:
            stream, _, event = parsed
            try:
                self._validate_event(event)
            except Exception as error:
                raise LogCollectionError(f"{stream}: invalid {event['event']} event: {error}") from error
        return parsed

    async def _read_follow(self) -> None:
        try:
            async with _subprocess(self._log_command("--follow")) as (process, diagnostics):
                self._process = process
                self._ready.set()
                async for line in process.stdout:
                    if self._stopping_follow:
                        continue  # The snapshot supplies unpublished lines.
                    parsed = self._read_event(line)
                    if parsed is not None:
                        stream, record, event = parsed
                        history = self._published[stream]
                        self._require_initial_event(stream, event, len(history))
                        history.append(record)
                        self._queue.put_nowait(event)
                    await asyncio.sleep(0)

                # Compose can translate a deliberate SIGTERM into exit status 130.
                statuses = (
                    (0, -signal.SIGTERM, 128 + signal.SIGTERM, 128 + signal.SIGINT)
                    if self._stopping_follow else (0,)
                )
                try:
                    async with asyncio.timeout(self._timeout):
                        await _check_exit(process, diagnostics, "Following Compose logs", statuses)
                except TimeoutError as error:
                    raise LogCollectionError("Compose log output closed while its process was running") from error
                if not self._stopping_follow:
                    raise LogCollectionError("Compose log stream ended before stop()")
        except Exception as error:
            self._end(error)
        finally:
            self._ready.set()

    async def _stop_follow(self) -> None:
        if self._follow is None:
            return
        try:
            async with asyncio.timeout(self._timeout):
                await self._ready.wait()
                process = self._process
                if process is not None and process.returncode is None and not process.stdout.at_eof():
                    try:
                        process.terminate()
                    except ProcessLookupError:
                        pass
                    else:
                        self._stopping_follow = True
                await asyncio.shield(self._follow)
        except TimeoutError as error:
            self._follow.cancel()
            await asyncio.gather(self._follow, return_exceptions=True)
            raise LogCollectionError("Stopping the live Compose log reader timed out") from error

    async def _read_to_end(self) -> None:
        try:
            await self._stop_follow()
            if self._error is not None:
                raise self._error
            until = await self._command(
                ("docker", "info", "--format", "{{.SystemTime}}"), "Reading the Docker daemon clock",
            )
            if not re.fullmatch(_RFC3339, until):
                raise LogCollectionError("Docker returned an invalid log cutoff timestamp")
            try:
                async with asyncio.timeout(self._timeout):
                    await self._read_snapshot(until.decode())
            except TimeoutError as error:
                raise LogCollectionError("Reading the final Compose logs timed out") from error
            if await self._container_ids() != self._containers:
                raise LogCollectionError("Selected Compose containers changed during the run")
        except Exception as error:
            self._end(error)
            raise
        else:
            self._end()
        finally:
            self._published.clear()

    async def _read_snapshot(self, until: str) -> None:
        counts: dict[str, int] = defaultdict(int)
        async with _subprocess(self._log_command("--until", until)) as (process, diagnostics):
            async for line in process.stdout:
                parsed = self._read_event(line)
                if parsed is not None:
                    stream, record, event = parsed
                    index = counts[stream]
                    counts[stream] += 1
                    self._require_initial_event(stream, event, index)
                    history = self._published.get(stream, ())
                    if index >= len(history):
                        self._queue.put_nowait(event)
                    elif history[index] != record:
                        raise LogCollectionError(f"{stream}: final log differs from the live log")
                await asyncio.sleep(0)
            await _check_exit(process, diagnostics, "Reading final Compose logs")

        for stream, history in self._published.items():
            if counts.get(stream, 0) < len(history):
                raise LogCollectionError(f"{stream}: final log is missing previously observed events")
        if len(counts) != len(self._containers):
            raise LogCollectionError("The final log does not contain init for every selected container")

    @staticmethod
    def _require_initial_event(stream: str, event: Event, index: int) -> None:
        if index == 0 and event["event"] != "init":
            raise LogCollectionError(f"{stream}: structured log does not start with init")

    def _end(self, error: Exception | None = None) -> None:
        if not self._ended:
            self._ended = True
            self._error = error
            self._queue.put_nowait(None)
