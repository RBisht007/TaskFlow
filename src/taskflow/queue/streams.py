import json
from collections.abc import Mapping
from dataclasses import dataclass
from enum import StrEnum
from typing import Any, cast

from redis.asyncio import Redis
from redis.exceptions import ResponseError


class Priority(StrEnum):
    CRITICAL = "critical"
    HIGH = "high"
    NORMAL = "normal"
    LOW = "low"


DEFAULT_PRIORITY_WEIGHTS: Mapping[Priority, int] = {
    Priority.CRITICAL: 8,
    Priority.HIGH: 4,
    Priority.NORMAL: 2,
    Priority.LOW: 1,
}
PRIORITY_LEVELS: Mapping[Priority, int] = {
    Priority.LOW: 0,
    Priority.NORMAL: 1,
    Priority.HIGH: 2,
    Priority.CRITICAL: 3,
}

_ENQUEUE_SCRIPT = """
return redis.call('XADD', KEYS[1], '*', 'job_id', ARGV[1], 'payload', ARGV[2])
"""

_ACK_SCRIPT = """
return redis.call('XACK', KEYS[1], ARGV[1], ARGV[2])
"""

_DEAD_LETTER_STREAM = "taskflow:{queue}:dead-letter"


@dataclass(frozen=True, slots=True)
class QueueMessage:
    queue_name: str
    priority: Priority
    message_id: str
    job_id: str
    payload: dict[str, Any]


@dataclass(frozen=True, slots=True)
class PendingMessage:
    message_id: str
    consumer: str
    idle_ms: int
    delivery_count: int


class RedisStreamQueue:
    def __init__(
        self,
        redis: Redis,
        queue_name: str = "default",
        consumer_group: str = "taskflow-workers",
        priority_weights: Mapping[Priority, int] | None = None,
    ) -> None:
        if not queue_name:
            raise ValueError("queue_name must not be empty")
        if not consumer_group:
            raise ValueError("consumer_group must not be empty")

        weights = dict(
            DEFAULT_PRIORITY_WEIGHTS if priority_weights is None else priority_weights
        )
        if set(weights) != set(Priority) or any(
            not isinstance(weight, int) or isinstance(weight, bool) or weight <= 0
            for weight in weights.values()
        ):
            raise ValueError("priority_weights must define a positive integer weight per priority")

        self.redis = redis
        self.queue_name = queue_name
        self.consumer_group = consumer_group
        self._priority_schedule = [
            priority
            for priority in Priority
            for _ in range(weights[priority])
        ]
        self._schedule_index = 0
        self._enqueue_script = redis.register_script(_ENQUEUE_SCRIPT)
        self._ack_script = redis.register_script(_ACK_SCRIPT)

    def stream_name(self, priority: Priority) -> str:
        return f"taskflow:{self.queue_name}:jobs:{priority.value}"

    @property
    def dead_letter_stream_name(self) -> str:
        return _DEAD_LETTER_STREAM.format(queue=self.queue_name)

    async def ensure_group(self) -> None:
        for priority in Priority:
            try:
                await self.redis.xgroup_create(
                    self.stream_name(priority),
                    self.consumer_group,
                    id="0",
                    mkstream=True,
                )
            except ResponseError as error:
                if "BUSYGROUP" not in str(error):
                    raise

    async def enqueue(
        self,
        job_id: str,
        payload: dict[str, Any],
        priority: Priority = Priority.NORMAL,
    ) -> str:
        if not job_id:
            raise ValueError("job_id must not be empty")
        selected_priority = Priority(priority)
        serialized_payload = json.dumps(payload, separators=(",", ":"), sort_keys=True)
        message_id = await self._enqueue_script(
            keys=[self.stream_name(selected_priority)],
            args=[job_id, serialized_payload],
        )
        return str(message_id)

    async def enqueue_dead_letter(
        self,
        job_id: str,
        payload: dict[str, Any],
        error: str,
        attempt_count: int,
    ) -> str:
        if not job_id:
            raise ValueError("job_id must not be empty")
        if attempt_count < 1:
            raise ValueError("attempt_count must be positive")
        fields = cast(
            dict[
                bytes | bytearray | memoryview[int] | str | int | float,
                bytes | bytearray | memoryview[int] | str | int | float,
            ],
            {
                "job_id": job_id,
                "payload": json.dumps(payload, separators=(",", ":"), sort_keys=True),
                "error": error,
                "attempt_count": str(attempt_count),
            },
        )
        message_id = await self.redis.xadd(self.dead_letter_stream_name, fields)
        return str(message_id)

    async def read_next(self, consumer_name: str) -> QueueMessage | None:
        if not consumer_name:
            raise ValueError("consumer_name must not be empty")
        await self.ensure_group()

        schedule_length = len(self._priority_schedule)
        start_index = self._schedule_index
        for offset in range(schedule_length):
            position = (start_index + offset) % schedule_length
            priority = self._priority_schedule[position]
            response = await self.redis.xreadgroup(
                self.consumer_group,
                consumer_name,
                {self.stream_name(priority): ">"},
                count=1,
            )
            if response:
                _, entries = response[0]
                message_id, fields = entries[0]
                self._schedule_index = (position + 1) % schedule_length
                return self._to_message(priority, message_id, fields)

        self._schedule_index = (start_index + 1) % schedule_length
        return None

    async def acknowledge(self, message: QueueMessage) -> bool:
        if message.queue_name != self.queue_name:
            raise ValueError("message belongs to a different queue")
        acknowledged = await self._ack_script(
            keys=[self.stream_name(message.priority)],
            args=[self.consumer_group, message.message_id],
        )
        return int(acknowledged) == 1

    async def pending(
        self, priority: Priority, count: int = 100
    ) -> list[PendingMessage]:
        if count < 1:
            raise ValueError("count must be positive")
        await self.ensure_group()
        entries = await self.redis.xpending_range(
            self.stream_name(Priority(priority)),
            self.consumer_group,
            min="-",
            max="+",
            count=count,
        )
        return [
            PendingMessage(
                message_id=str(entry["message_id"]),
                consumer=str(entry["consumer"]),
                idle_ms=int(entry["time_since_delivered"]),
                delivery_count=int(entry["times_delivered"]),
            )
            for entry in entries
        ]

    async def recover_abandoned(
        self,
        consumer_name: str,
        min_idle_ms: int,
        count: int = 100,
    ) -> list[QueueMessage]:
        if not consumer_name:
            raise ValueError("consumer_name must not be empty")
        if min_idle_ms < 0:
            raise ValueError("min_idle_ms must not be negative")
        if count < 1:
            raise ValueError("count must be positive")
        await self.ensure_group()

        recovered: list[QueueMessage] = []
        for priority in Priority:
            remaining = count - len(recovered)
            if remaining == 0:
                break
            response = await self.redis.xautoclaim(
                self.stream_name(priority),
                self.consumer_group,
                consumer_name,
                min_idle_time=min_idle_ms,
                start_id="0-0",
                count=remaining,
            )
            _, entries, _ = response
            recovered.extend(
                self._to_message(priority, message_id, fields)
                for message_id, fields in entries
            )
        return recovered

    def _to_message(
        self, priority: Priority, message_id: str, fields: Mapping[str, str]
    ) -> QueueMessage:
        job_id = fields.get("job_id")
        payload_json = fields.get("payload")
        if job_id is None or payload_json is None:
            raise ValueError(f"queue message {message_id} is missing required fields")
        payload = json.loads(payload_json)
        if not isinstance(payload, dict):
            raise ValueError(f"queue message {message_id} payload must be a JSON object")
        return QueueMessage(
            queue_name=self.queue_name,
            priority=priority,
            message_id=str(message_id),
            job_id=job_id,
            payload=payload,
        )
