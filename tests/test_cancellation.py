import asyncio

import pytest
from a2a import InMemoryTaskRunner, Message, TaskState


@pytest.mark.asyncio
@pytest.mark.parametrize("started", [False, True])
async def test_cancel_notifies_waiter_and_existing_subscriber(started):
    runner = InMemoryTaskRunner()
    entered = asyncio.Event()

    async def handler(task, emit_status, check_cancelled):
        entered.set()
        await asyncio.Event().wait()

    task = await runner.submit_task("ctx", Message.from_text("hi"), handler)
    if started:
        await asyncio.wait_for(entered.wait(), 1)
    stream = runner.subscribe_task(task.id)
    await anext(stream)
    if started:
        waiter = asyncio.create_task(runner.wait_task(task.id, timeout=1))
        await asyncio.sleep(0)

    assert runner.cancel_task(task.id, "stop")
    assert not runner.cancel_task(task.id)
    assert runner.get_task(task.id).status.state == TaskState.CANCELED
    assert runner._completion_events[task.id].is_set()
    if started:
        assert (await waiter).status.state == TaskState.CANCELED
    event = await asyncio.wait_for(anext(stream), 1)
    assert event.status_update.status.state == TaskState.CANCELED
    assert event.status_update.status.message == "stop"
    with pytest.raises(StopAsyncIteration):
        await asyncio.wait_for(anext(stream), 1)
    assert not runner._subscribers[task.id]


@pytest.mark.asyncio
async def test_immediate_cancellation_is_terminal():
    runner = InMemoryTaskRunner()

    async def handler(task, emit_status, check_cancelled):
        assert runner.cancel_task(task.id, "original reason")
        await emit_status("late update")
        return "ignored", []

    task, _ = await runner.execute_immediate("ctx", Message.from_text("hi"), handler)
    assert task.status.state == TaskState.CANCELED
    assert task.status.message == "original reason"
