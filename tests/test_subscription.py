import pytest
from a2a import InMemoryTaskRunner, Message, TaskState


@pytest.mark.asyncio
@pytest.mark.parametrize("terminal", [False, True])
async def test_early_aclose_unregisters_initial_snapshot(terminal):
    runner = InMemoryTaskRunner()
    task = runner.store.create_task(
        task_id="task", context_id="ctx", initial_message=Message.from_text("hi")
    )
    if terminal:
        runner.store.update_status(task.id, TaskState.COMPLETED)
    for _ in range(3):
        stream = runner.subscribe_task(task.id)
        await anext(stream)
        assert len(runner._subscribers[task.id]) == 1
        await stream.aclose()
        assert not runner._subscribers[task.id]


@pytest.mark.asyncio
async def test_slow_subscriber_reconnects_to_latest_snapshot():
    runner = InMemoryTaskRunner()
    task = runner.store.create_task(
        task_id="task", context_id="ctx", initial_message=Message.from_text("hi")
    )
    stream = runner.subscribe_task(task.id)
    snapshot = await anext(stream)
    for _ in range(129):
        await runner._emit_stream_response(task.id, snapshot)
    with pytest.raises(BufferError):
        await anext(stream)
    assert not runner._subscribers[task.id]
    runner.cancel_task(task.id)
    updates = [item async for item in runner.subscribe_task(task.id)]
    assert updates[-1].task.status.state == TaskState.CANCELED
