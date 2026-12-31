from __future__ import annotations

import asyncio
import logging
import uuid
from typing import Any, AsyncGenerator

from ..models.events import StreamResponse, TaskArtifactUpdateEvent, TaskStatusUpdateEvent
from ..models.message import Message
from ..models.task import Task, TaskState
from ..store.base import BaseTaskStore
from ..store.memory import InMemoryTaskStore
from .base import BaseTaskRunner, TaskExecutionHandler

LOGGER = logging.getLogger(__name__)


class InMemoryTaskRunner(BaseTaskRunner):
    def __init__(self, store: BaseTaskStore | None = None) -> None:
        self.store: BaseTaskStore = store or InMemoryTaskStore()
        self._subscribers: dict[str, list[asyncio.Queue[StreamResponse | None]]] = {}
        self._cancel_events: dict[str, asyncio.Event] = {}
        self._completion_events: dict[str, asyncio.Event] = {}
        self._active_async_tasks: dict[str, asyncio.Task[Any]] = {}

    def _ensure_events(self, task_id: str) -> None:
        if task_id not in self._cancel_events:
            self._cancel_events[task_id] = asyncio.Event()
        if task_id not in self._completion_events:
            self._completion_events[task_id] = asyncio.Event()
        if task_id not in self._subscribers:
            self._subscribers[task_id] = []

    async def _emit_stream_response(self, task_id: str, response: StreamResponse) -> None:
        self._publish(task_id, response)

    def _publish(self, task_id: str, response: StreamResponse) -> None:
        queues = self._subscribers.get(task_id, [])
        for queue in list(queues):
            if queue.full():
                # Never silently drop an event and pretend the stream is complete.
                queues.remove(queue)
                while not queue.empty():
                    queue.get_nowait()
                queue.put_nowait(None)
            else:
                queue.put_nowait(response)

    async def execute_immediate(
        self,
        context_id: str,
        message: Message,
        handler: TaskExecutionHandler,
        metadata: dict[str, Any] | None = None,
        task_id: str | None = None,
    ) -> tuple[Task, Message]:
        task_id = task_id or str(uuid.uuid4())
        self._ensure_events(task_id)

        task = self.store.create_task(
            task_id=task_id,
            context_id=context_id,
            initial_message=message,
            metadata=metadata,
        )

        async def emit_status(step_msg: str, details: dict[str, Any] | None = None) -> None:
            if self._cancel_events[task_id].is_set():
                return
            new_status = self.store.update_status(
                task_id, TaskState.WORKING, message=step_msg, details=details
            )
            event = TaskStatusUpdateEvent(task_id=task_id, context_id=context_id, status=new_status)
            await self._emit_stream_response(task_id, StreamResponse(status_update=event))

        await emit_status("Task started")

        def check_cancelled() -> bool:
            return self._cancel_events[task_id].is_set()

        try:
            output_text, artifacts = await handler(task, emit_status, check_cancelled)
            if check_cancelled():
                updated_task = self.store.get_task(task_id) or task
                return updated_task, Message.from_text(
                    "Task was canceled", role="agent", context_id=context_id
                )

            for art in artifacts:
                self.store.add_artifact(task_id, art)
                art_event = TaskArtifactUpdateEvent(
                    task_id=task_id, context_id=context_id, artifact=art
                )
                await self._emit_stream_response(task_id, StreamResponse(artifact_update=art_event))

            agent_message = Message.from_text(output_text, role="agent", context_id=context_id)
            self.store.append_message(task_id, agent_message)
            await self._emit_stream_response(task_id, StreamResponse(message=agent_message))

            final_status = self.store.update_status(
                task_id, TaskState.COMPLETED, message="Task completed successfully"
            )
            final_task = self.store.get_task(task_id) or task
            final_event = TaskStatusUpdateEvent(
                task_id=task_id, context_id=context_id, status=final_status
            )
            await self._emit_stream_response(
                task_id, StreamResponse(status_update=final_event, task=final_task)
            )
            self._completion_events[task_id].set()

            return final_task, agent_message
        except Exception as exc:
            if check_cancelled():
                raise
            LOGGER.exception("Immediate task %s failed: %s", task_id, exc)
            fail_status = self.store.update_status(task_id, TaskState.FAILED, message=str(exc))
            fail_event = TaskStatusUpdateEvent(
                task_id=task_id, context_id=context_id, status=fail_status
            )
            await self._emit_stream_response(task_id, StreamResponse(status_update=fail_event))
            self._completion_events[task_id].set()
            raise

    async def submit_task(
        self,
        context_id: str,
        message: Message,
        handler: TaskExecutionHandler,
        metadata: dict[str, Any] | None = None,
        task_id: str | None = None,
        execution_timeout: float = 180.0,
    ) -> Task:
        """Asynchronously submit task and return initial Task record.

        Args:
            execution_timeout: Hard ceiling in seconds before the background task
                is automatically transitioned to FAILED with error code
                ``TASK_EXECUTION_TIMEOUT``.  Defaults to 180 s.
        """
        task_id = task_id or str(uuid.uuid4())
        self._ensure_events(task_id)

        task = self.store.create_task(
            task_id=task_id,
            context_id=context_id,
            initial_message=message,
            metadata=metadata,
        )

        bg_coro = self._run_background_task(task, handler, execution_timeout=execution_timeout)
        bg_task = asyncio.create_task(bg_coro)
        self._active_async_tasks[task_id] = bg_task

        def cleanup_task(t: asyncio.Task[Any]) -> None:
            self._active_async_tasks.pop(task_id, None)

        bg_task.add_done_callback(cleanup_task)
        return task

    async def _run_background_task(
        self,
        task: Task,
        handler: TaskExecutionHandler,
        execution_timeout: float = 180.0,
    ) -> None:
        task_id = task.id
        context_id = task.context_id

        async def emit_status(step_msg: str, details: dict[str, Any] | None = None) -> None:
            if self._cancel_events[task_id].is_set():
                return
            new_status = self.store.update_status(
                task_id, TaskState.WORKING, message=step_msg, details=details
            )
            event = TaskStatusUpdateEvent(task_id=task_id, context_id=context_id, status=new_status)
            await self._emit_stream_response(task_id, StreamResponse(status_update=event))

        await emit_status("Task started")

        def check_cancelled() -> bool:
            return self._cancel_events[task_id].is_set()

        try:
            try:
                output_text, artifacts = await asyncio.wait_for(
                    handler(task, emit_status, check_cancelled),
                    timeout=execution_timeout,
                )
            except asyncio.TimeoutError:
                if check_cancelled():
                    return
                LOGGER.warning(
                    "Background task %s exceeded execution ceiling of %.1f s; marking FAILED.",
                    task_id,
                    execution_timeout,
                )
                self.store.update_status(
                    task_id,
                    TaskState.FAILED,
                    message=(
                        f"Task execution timed out: exceeded ceiling of"
                        f" {execution_timeout} seconds."
                    ),
                    details={
                        "error_code": "TASK_EXECUTION_TIMEOUT",
                        "timeout_seconds": execution_timeout,
                    },
                )
                fail_task = self.store.get_task(task_id) or task
                fail_event = TaskStatusUpdateEvent(
                    task_id=task_id, context_id=context_id, status=fail_task.status
                )
                await self._emit_stream_response(task_id, StreamResponse(status_update=fail_event))
                return

            if check_cancelled():
                return

            for art in artifacts:
                self.store.add_artifact(task_id, art)
                art_event = TaskArtifactUpdateEvent(
                    task_id=task_id, context_id=context_id, artifact=art
                )
                await self._emit_stream_response(task_id, StreamResponse(artifact_update=art_event))

            agent_message = Message.from_text(output_text, role="agent", context_id=context_id)
            self.store.append_message(task_id, agent_message)
            await self._emit_stream_response(task_id, StreamResponse(message=agent_message))

            final_status = self.store.update_status(
                task_id, TaskState.COMPLETED, message="Task completed successfully"
            )
            final_task = self.store.get_task(task_id) or task
            final_event = TaskStatusUpdateEvent(
                task_id=task_id, context_id=context_id, status=final_status
            )
            await self._emit_stream_response(
                task_id, StreamResponse(status_update=final_event, task=final_task)
            )
        except Exception as exc:
            if check_cancelled():
                return
            LOGGER.exception("Background task %s failed: %s", task_id, exc)
            fail_status = self.store.update_status(task_id, TaskState.FAILED, message=str(exc))
            fail_event = TaskStatusUpdateEvent(
                task_id=task_id, context_id=context_id, status=fail_status
            )
            await self._emit_stream_response(task_id, StreamResponse(status_update=fail_event))
        finally:
            self._completion_events[task_id].set()

    async def subscribe_task(self, task_id: str) -> AsyncGenerator[StreamResponse, None]:
        self._ensure_events(task_id)
        queue: asyncio.Queue[StreamResponse | None] = asyncio.Queue(maxsize=128)
        self._subscribers[task_id].append(queue)

        terminal = {TaskState.COMPLETED, TaskState.FAILED, TaskState.CANCELED}
        try:
            task = self.store.get_task(task_id)
            if task:
                snapshot = TaskStatusUpdateEvent(
                    task_id=task.id, context_id=task.context_id, status=task.status
                )
                # The store can mutate task.status while the initial yield is suspended.
                was_terminal = snapshot.status.state in terminal
                yield StreamResponse(status_update=snapshot)
                if was_terminal:
                    yield StreamResponse(task=task)
                    return

            while True:
                response = await queue.get()
                if response is None:
                    raise BufferError("Subscriber fell behind. Reconnect for current task state.")
                yield response
                if response.task and response.task.status.state in terminal:
                    return
                if response.status_update and response.status_update.status.state in terminal:
                    return
        finally:
            if queue in self._subscribers.get(task_id, []):
                self._subscribers[task_id].remove(queue)

    async def wait_task(self, task_id: str, timeout: float = 180.0) -> Task | None:
        self._ensure_events(task_id)
        task = self.store.get_task(task_id)
        if task and task.status.state in {TaskState.COMPLETED, TaskState.FAILED, TaskState.CANCELED}:
            return task

        await asyncio.wait_for(self._completion_events[task_id].wait(), timeout=timeout)
        return self.store.get_task(task_id)

    def cancel_task(self, task_id: str, reason: str = "Canceled by user") -> bool:
        self._ensure_events(task_id)
        task = self.store.get_task(task_id)
        if not task:
            return False
        if task.status.state in {TaskState.COMPLETED, TaskState.FAILED, TaskState.CANCELED}:
            return False

        status = self.store.update_status(task_id, TaskState.CANCELED, message=reason)
        self._cancel_events[task_id].set()
        self._completion_events[task_id].set()
        event = TaskStatusUpdateEvent(
            task_id=task_id, context_id=task.context_id, status=status
        )
        self._publish(task_id, StreamResponse(status_update=event))
        bg = self._active_async_tasks.get(task_id)
        if bg and not bg.done():
            bg.cancel()
        return True

    def get_task(self, task_id: str) -> Task | None:
        return self.store.get_task(task_id)

    def list_tasks(
        self,
        context_id: str | None = None,
        state: TaskState | None = None,
        limit: int = 20,
    ) -> list[Task]:
        return self.store.list_tasks(context_id=context_id, state=state, limit=limit)
