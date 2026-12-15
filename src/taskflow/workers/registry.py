"""Explicit allow-listed task handler registry."""

from collections.abc import Callable, Coroutine
from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True, slots=True)
class TaskContext:
    job_id: str
    worker_id: str
    fencing_token: int


TaskHandler = Callable[[TaskContext, dict[str, Any]], Coroutine[Any, Any, None]]


class UnknownTaskType(LookupError):
    """Raised when a queued task name is not explicitly registered."""


class TaskRegistry:
    def __init__(self) -> None:
        self._handlers: dict[str, TaskHandler] = {}

    def register(self, task_type: str, handler: TaskHandler) -> None:
        if not task_type:
            raise ValueError("task_type must not be empty")
        if task_type in self._handlers:
            raise ValueError(f"task_type {task_type!r} is already registered")
        self._handlers[task_type] = handler

    def resolve(self, task_type: object) -> TaskHandler:
        if not isinstance(task_type, str) or not task_type:
            raise UnknownTaskType("queued message must contain a non-empty task_type")
        try:
            return self._handlers[task_type]
        except KeyError as error:
            raise UnknownTaskType(f"task_type {task_type!r} is not registered") from error
