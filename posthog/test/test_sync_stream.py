import asyncio

import unittest

from posthog.sync_stream import iter_async_stream, timed_stream


class StreamTest(unittest.TestCase):
    def test_deadline_stops_a_stream_stalled_after_its_first_chunk(self):
        closed = []

        async def waiting():
            try:
                yield b"start"
                await asyncio.Event().wait()
            finally:
                closed.append(True)

        iterator = iter_async_stream(lambda: timed_stream(waiting(), timeout=0, idle_interval=1))
        self.assertEqual(next(iterator), b"start")
        with self.assertRaises(TimeoutError):
            next(iterator)
        self.assertEqual(closed, [True])

    def test_client_disconnect_while_idle_cancels_upstream(self):
        closed = []

        async def waiting():
            try:
                await asyncio.Event().wait()
                yield b"unreachable"
            finally:
                closed.append(True)

        iterator = iter_async_stream(lambda: timed_stream(waiting(), timeout=60, idle_interval=0))
        self.assertIsNone(next(iterator))
        iterator.close()
        self.assertEqual(closed, [True])

    def test_buffered_last_chunk_is_delivered_before_completion(self):
        async def stream():
            for number in range(3):
                yield number

        self.assertEqual(
            list(iter_async_stream(lambda: timed_stream(stream(), timeout=60, idle_interval=1))), [0, 1, 2]
        )

    def test_client_disconnect_closes_stream_without_reading_ahead(self):
        events = []

        async def stream():
            try:
                events.append("read")
                yield b"a"
                events.append("read")
                yield b"b"
            finally:
                await asyncio.sleep(0)
                events.append("closed")

        iterator = iter_async_stream(stream)
        self.assertEqual(next(iterator), b"a")
        iterator.close()
        self.assertEqual(events, ["read", "closed"])

    def test_failure_reaches_consumer_after_first_chunk(self):
        async def stream():
            yield b"partial"
            raise ValueError("failed")

        iterator = iter_async_stream(stream)
        self.assertEqual(next(iterator), b"partial")
        with self.assertRaisesRegex(ValueError, "failed"):
            next(iterator)
