import asyncio
import json
import os
import sys
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import patch

import httpx

from ...generator import Generator
from .. import Checker, EventCollector, LogCollectionError, Scenario


_DOCKER = """
import os
import signal
import sys

args = sys.argv[1:]
if args[0] == "info":
    print("2026-01-01T00:01:00.123456789Z")
elif "ps" in args:
    for service in args[args.index("--format") + 2:]:
        print(f"{service} id-{service}")
elif "--follow" in args:
    if "LIVE_IGNORE_TERM" in os.environ:
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
    else:
        signal.signal(signal.SIGTERM, lambda *_: sys.exit(130))
    print(os.environ["LIVE_LOG"], flush=True)
    if "LIVE_EXIT" not in os.environ:
        while True:
            signal.pause()
elif "--until" in args:
    assert args[args.index("--until") + 1] == "2026-01-01T00:01:00.123456789Z"
    print(os.environ["FINAL_LOG"])
else:
    sys.exit(2)
"""


def _record(event, stream, ts_ns, **fields):
    payload = json.dumps({"event": event, "source": stream, "ts_ns": ts_ns, **fields})
    return f"{stream:<12} | 2026-01-01T00:00:02.000000001Z {payload}"


class EventCollectorTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        directory = Path(self.enterContext(tempfile.TemporaryDirectory()))
        command = directory / "docker"
        command.write_text(f"#!{sys.executable}\n{_DOCKER}")
        command.chmod(0o700)
        self.enterContext(patch.dict(os.environ, {"PATH": f"{directory}{os.pathsep}{os.environ['PATH']}"}))
        self.collector = EventCollector(
            "unused-compose.yml", ("node", "distributor"),
            since=datetime(2026, 1, 1, tzinfo=timezone.utc), command_timeout=2,
        )
        self.addAsyncCleanup(self.collector.close)

    async def test_reconciles_per_container_and_keeps_identical_occurrences(self):
        init_node = _record("init", "node-1", 1)
        init_distributor = _record("init", "distributor-1", 2)
        admission = _record("admission", "node-1", 3, request_id="same")
        later = _record("init", "node-1", 9)
        live = "\n".join(("node-1 | normal startup message", init_node, init_distributor, admission))
        snapshot = "\n".join((init_distributor, init_node, admission, admission, later))
        self.enterContext(patch.dict(os.environ, {"LIVE_LOG": live, "FINAL_LOG": snapshot}))

        await self.collector.start()
        observed = [await self.collector.next_event() for _ in range(3)]
        await self.collector.stop()
        while (event := await self.collector.next_event()) is not None:
            observed.append(event)

        self.assertEqual([event["event"] for event in observed], ["init", "init", "admission", "admission", "init"])
        self.assertEqual(observed[2:4], [observed[2]] * 2)
        self.assertEqual(observed[-1]["ts_ns"], 9)
        await self.collector.close()
        await self.collector.close()

    async def test_missing_live_record_is_a_failure(self):
        node = _record("init", "node-1", 1)
        distributor = _record("init", "distributor-1", 2)
        snapshot = "\n".join((node, distributor))
        live = "\n".join((snapshot, _record("admission", "node-1", 3)))
        self.enterContext(patch.dict(os.environ, {"LIVE_LOG": live, "FINAL_LOG": snapshot}))
        await self.collector.start()
        for _ in range(3):
            await self.collector.next_event()
        with self.assertRaisesRegex(LogCollectionError, "missing previously observed"):
            await self.collector.stop()
        with self.assertRaisesRegex(LogCollectionError, "missing previously observed"):
            await self.collector.next_event()

    async def test_requires_init_for_each_container(self):
        node = _record("init", "node-1", 1)
        self.enterContext(patch.dict(os.environ, {"LIVE_LOG": node, "FINAL_LOG": node}))
        await self.collector.start()
        await self.collector.next_event()
        with self.assertRaisesRegex(LogCollectionError, "init for every"):
            await self.collector.stop()

    async def test_unexpected_eof_is_reported(self):
        self.enterContext(patch.dict(os.environ, {"LIVE_LOG": "service started", "LIVE_EXIT": "1"}))
        await self.collector.start()
        with self.assertRaisesRegex(LogCollectionError, "ended before stop"):
            await asyncio.wait_for(self.collector.next_event(), 2)

    async def test_invalid_structured_log_is_reported_without_more_lines(self):
        bad_event = _record("init", "node-1", True)
        self.enterContext(patch.dict(os.environ, {"LIVE_LOG": bad_event}))
        await self.collector.start()
        with self.assertRaisesRegex(LogCollectionError, "invalid event, source or ts_ns"):
            await asyncio.wait_for(self.collector.next_event(), 2)

    async def test_unresponsive_follow_process_is_reaped(self):
        collector = EventCollector(
            "unused-compose.yml", ("node",),
            since=datetime(2026, 1, 1, tzinfo=timezone.utc), command_timeout=0.5,
        )
        self.addAsyncCleanup(collector.close)
        node = _record("init", "node-1", 1)
        self.enterContext(patch.dict(os.environ, {"LIVE_LOG": node, "LIVE_IGNORE_TERM": "1"}))
        await collector.start()
        await asyncio.wait_for(collector.next_event(), 2)
        with self.assertRaisesRegex(LogCollectionError, "Stopping the live Compose log reader timed out"):
            await asyncio.wait_for(collector.stop(), 2)
        with self.assertRaises(LogCollectionError):
            await asyncio.wait_for(collector.next_event(), 2)


class _MemoryCollector:
    def __init__(self):
        self.events = asyncio.Queue()
        self.stopped = False
        self.closed = False

    async def start(self):
        pass

    async def next_event(self):
        event = await self.events.get()
        if isinstance(event, Exception):
            raise event
        return event

    async def stop(self):
        self.stopped = True
        self.events.put_nowait({"event": "last", "source": "node", "ts_ns": 10})
        self.events.put_nowait(None)

    async def close(self):
        self.closed = True


class _RecordingChecker(Checker):
    def __init__(self):
        self.events = []

    def process_event(self, event):
        self.events.append(event["event"])


class _Exercise(Scenario):
    def __init__(self, generator, collector, checkers, action):
        super().__init__(generator, collector, checkers)
        self._action = action
        self.results = []

    async def check_scenario(self):
        await self._action(self)

    def process_result(self, result):
        self.results.append(result)


class ScenarioTests(unittest.IsolatedAsyncioTestCase):
    def make_scenario(self, action, handle, checkers=()):
        collector = _MemoryCollector()
        client = httpx.AsyncClient(transport=httpx.MockTransport(handle))
        with patch.object(httpx, "AsyncClient", return_value=client):
            generator = Generator("http://distributor/v1/check", 60, lambda result: scenario.on_result(result))
        scenario = _Exercise(generator, collector, checkers, action)
        self.addAsyncCleanup(generator.close)
        return scenario

    async def test_callback_wakes_wait_and_finish_delivers_remaining_logs(self):
        first = _RecordingChecker()
        second = _RecordingChecker()

        async def action(scenario):
            scenario.generator.start("u")
            await scenario.wait_until(lambda: bool(scenario.results), 2)
            self.assertEqual(scenario.results[0].status, 429)
            self.assertEqual(first.events, [])
            await scenario.finish_observations()
            self.assertEqual(first.events, ["last"])
            self.assertEqual(second.events, first.events)

        scenario = self.make_scenario(action, lambda request: httpx.Response(429), (first, second))
        await scenario.run()
        self.assertTrue(scenario.collector.closed)

    async def test_deadline_is_absolute_under_continuous_events(self):
        checker = _RecordingChecker()

        async def action(scenario):
            async def publish():
                while True:
                    scenario.collector.events.put_nowait({"event": "tick", "source": "node", "ts_ns": 1})
                    await asyncio.sleep(0)

            producer = asyncio.create_task(publish())
            try:
                await scenario.wait_until(lambda: False, 0.02)
            finally:
                producer.cancel()
                await asyncio.gather(producer, return_exceptions=True)

        scenario = self.make_scenario(action, lambda request: httpx.Response(200), (checker,))
        with self.assertRaisesRegex(TimeoutError, "0.02 seconds"):
            await asyncio.wait_for(scenario.run(), 2)
        self.assertIn("tick", checker.events)
        self.assertEqual(checker.events[-1], "last")
        self.assertTrue(scenario.collector.closed)

    async def test_deadline_without_any_observations(self):
        async def action(scenario):
            await scenario.wait_until(lambda: True, 0)
            await scenario.wait_until(lambda: False, 0.02)

        scenario = self.make_scenario(action, lambda request: httpx.Response(200))
        with self.assertRaisesRegex(TimeoutError, "0.02 seconds"):
            await asyncio.wait_for(scenario.run(), 2)
        self.assertTrue(scenario.collector.closed)

    async def test_collector_fault_interrupts_body_and_closes(self):
        async def action(scenario):
            scenario.collector.events.put_nowait(LogCollectionError("log connection lost"))
            await asyncio.Event().wait()

        scenario = self.make_scenario(action, lambda request: httpx.Response(200))
        with self.assertRaisesRegex(LogCollectionError, "log connection lost"):
            await asyncio.wait_for(scenario.run(), 2)
        self.assertTrue(scenario.collector.stopped)
        self.assertTrue(scenario.collector.closed)

    async def test_generator_fault_interrupts_body_and_closes(self):
        def faulty_transport(request):
            raise RuntimeError("generator task failed")

        async def action(scenario):
            scenario.generator.start("u")
            await asyncio.Event().wait()

        scenario = self.make_scenario(action, faulty_transport)
        with self.assertRaisesRegex(RuntimeError, "generator task failed"):
            await asyncio.wait_for(scenario.run(), 2)
        self.assertTrue(scenario.collector.stopped)
        self.assertTrue(scenario.collector.closed)

    async def test_collects_in_flight_result_even_on_cancellation(self):
        sent = asyncio.Event()
        release = asyncio.Event()

        async def handle(request):
            sent.set()
            await release.wait()
            return httpx.Response(503)

        async def action(scenario):
            scenario.generator.start("u")
            await asyncio.Event().wait()

        scenario = self.make_scenario(action, handle)
        running = asyncio.create_task(scenario.run())
        await asyncio.wait_for(sent.wait(), 2)
        running.cancel()
        release.set()
        with self.assertRaises(asyncio.CancelledError):
            await asyncio.wait_for(running, 2)
        self.assertEqual([result.status for result in scenario.results], [503])
        self.assertTrue(scenario.collector.closed)
