from unittest.mock import AsyncMock

import pytest
from a2a import A2AJsonRpcDispatcher, InMemoryTaskRunner, Message, TaskState
from a2a.store import InMemoryTaskStore, SqliteTaskStore


@pytest.fixture(params=["memory", "sqlite"])
def dispatcher(request):
    store = (
        InMemoryTaskStore()
        if request.param == "memory"
        else SqliteTaskStore(":memory:")
    )
    for index in range(45):
        key = f"t{index:02}"
        store.create_task(key, "ctx", Message.from_text("hello"))
        store.update_status(
            key, TaskState.COMPLETED if index % 2 else TaskState.WORKING
        )
    if isinstance(store, SqliteTaskStore):
        # Force a tie across every page boundary.
        with store.conn:
            store.conn.execute(
                "UPDATE a2a_tasks SET updated_at = '2026-01-01T00:00:00Z'"
            )
    yield A2AJsonRpcDispatcher(InMemoryTaskRunner(store), AsyncMock())
    if isinstance(store, SqliteTaskStore):
        store.conn.close()


async def call(dispatcher, **params):
    return await dispatcher.dispatch(
        {"jsonrpc": "2.0", "method": "ListTasks", "id": 1, "params": params}
    )


@pytest.mark.asyncio
async def test_ordered_sdk_pages(dispatcher):
    params = dict(
        status="TASK_STATE_COMPLETED",
        contextId="ctx",
        pageSize=7,
        historyLength=0,
        includeArtifacts=False,
    )
    ids = []
    for expected in (7, 7, 7, 1):
        page = (await call(dispatcher, **params))["result"]
        assert len(page["tasks"]) == expected
        assert all(not t["history"] for t in page["tasks"])
        ids.extend(t["id"] for t in page["tasks"])
        params["pageToken"] = page["nextPageToken"]
    assert params["pageToken"] is None
    assert ids == [f"t{i:02}" for i in range(43, 0, -2)]


@pytest.mark.asyncio
async def test_legacy_exact_boundary(dispatcher):
    page = (await call(dispatcher, state="completed", limit=22))["result"]
    assert len(page["tasks"]) == 22
    assert page["nextPageToken"] is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "params",
    [
        {"pageToken": "missing"},
        {"pageToken": "t01", "state": "working"},
        {"status": "unknown"},
        {"pageSize": -1},
        {"pageSize": True},
        {"statusTimestampAfter": "unsupported"},
        {"limit": 2, "pageSize": 3},
    ],
)
async def test_invalid_options_are_explicit(dispatcher, params):
    assert (await call(dispatcher, **params))["error"]["code"] == -32602
