"""Task registry and decorator for registering task handlers."""

from collections.abc import Callable
from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class TaskDef:
    name: str
    func: Callable[..., Any]
    max_attempts: int = 3
    timeout_seconds: float = 60.0
    base_backoff_ms: int = 1000
    max_backoff_ms: int = 60000
    cpu_bound: bool = False


class TaskRegistry:
    """Registry maintaining registered task definitions."""

    def __init__(self) -> None:
        self._tasks: dict[str, TaskDef] = {}

    def register(self, task_def: TaskDef) -> None:
        self._tasks[task_def.name] = task_def

    def get(self, name: str) -> TaskDef | None:
        return self._tasks.get(name)

    def list_tasks(self) -> list[str]:
        return sorted(list(self._tasks.keys()))


# Global default registry
default_registry = TaskRegistry()


def task(
    name: str | None = None,
    max_attempts: int = 3,
    timeout_seconds: float = 60.0,
    base_backoff_ms: int = 1000,
    max_backoff_ms: int = 60000,
    cpu_bound: bool = False,
    registry: TaskRegistry | None = None,
) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
    """Decorator to register a task handler function."""
    reg = registry or default_registry

    def decorator(fn: Callable[..., Any]) -> Callable[..., Any]:
        task_name = name or fn.__name__
        task_def = TaskDef(
            name=task_name,
            func=fn,
            max_attempts=max_attempts,
            timeout_seconds=timeout_seconds,
            base_backoff_ms=base_backoff_ms,
            max_backoff_ms=max_backoff_ms,
            cpu_bound=cpu_bound,
        )
        reg.register(task_def)
        return fn

    return decorator
