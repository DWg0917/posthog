import asyncio
from collections.abc import AsyncGenerator, Callable, Iterator
from contextlib import aclosing


async def timed_stream[T](
    stream: AsyncGenerator[T], *, timeout: float, idle_interval: float
) -> AsyncGenerator[T | None]:
    """Yield None during idle periods so the caller can check cancellation or send a heartbeat."""
    queue: asyncio.Queue[T] = asyncio.Queue(maxsize=1)

    async def produce() -> None:
        # WSGI advances each chunk in a new task. The deadline must stay on one task for the entire request.
        async with asyncio.timeout(timeout), aclosing(stream):
            async for item in stream:
                await queue.put(item)

    producer = asyncio.create_task(produce())
    read: asyncio.Task[T] | None = None
    try:
        while not producer.done() or not queue.empty():
            read = asyncio.create_task(queue.get())
            while not read.done() and not producer.done():
                done, _ = await asyncio.wait(
                    (read, producer), timeout=idle_interval, return_when=asyncio.FIRST_COMPLETED
                )
                if not done:
                    yield None
            if read.done() or not queue.empty():
                yield await read
        await producer
    finally:
        producer.cancel()
        if read is not None:
            read.cancel()
        await asyncio.gather(producer, *([read] if read else []), return_exceptions=True)


def iter_async_stream[T](factory: Callable[[], AsyncGenerator[T]]) -> Iterator[T]:
    async def take(stream: AsyncGenerator[T]) -> T:
        return await anext(stream)

    async def close(stream: AsyncGenerator[T]) -> None:
        await stream.aclose()

    with asyncio.Runner() as runner:
        stream = factory()
        try:
            while True:
                try:
                    item = runner.run(take(stream))
                except StopAsyncIteration:
                    return
                yield item
        finally:
            runner.run(close(stream))
