"""Redis-backed task execution leases with per-job fencing tokens."""

from dataclasses import dataclass

from redis.asyncio import Redis

_ACQUIRE_SCRIPT = """
if redis.call('EXISTS', KEYS[1]) == 1 then
    return nil
end
local token = redis.call('INCR', KEYS[2])
redis.call('SET', KEYS[1], ARGV[1] .. ':' .. token, 'PX', ARGV[2])
return token
"""

_RENEW_SCRIPT = """
if redis.call('GET', KEYS[1]) == ARGV[1] then
    return redis.call('PEXPIRE', KEYS[1], ARGV[2])
end
return 0
"""

_RELEASE_SCRIPT = """
if redis.call('GET', KEYS[1]) == ARGV[1] then
    return redis.call('DEL', KEYS[1])
end
return 0
"""


@dataclass(frozen=True, slots=True)
class ExecutionLease:
    job_id: str
    queue_name: str
    worker_id: str
    fencing_token: int


class ExecutionLeaseManager:
    def __init__(self, redis: Redis, queue_name: str = "default") -> None:
        if not queue_name:
            raise ValueError("queue_name must not be empty")
        self.redis = redis
        self.queue_name = queue_name
        self._acquire_script = redis.register_script(_ACQUIRE_SCRIPT)
        self._renew_script = redis.register_script(_RENEW_SCRIPT)
        self._release_script = redis.register_script(_RELEASE_SCRIPT)

    def _keys(self, job_id: str) -> tuple[str, str]:
        if not job_id:
            raise ValueError("job_id must not be empty")
        prefix = f"taskflow:{self.queue_name}:lease:{job_id}"
        return f"{prefix}:owner", f"{prefix}:fence"

    @staticmethod
    def _owner(lease: ExecutionLease) -> str:
        return f"{lease.worker_id}:{lease.fencing_token}"

    async def acquire(
        self, job_id: str, worker_id: str, ttl_ms: int
    ) -> ExecutionLease | None:
        if not worker_id:
            raise ValueError("worker_id must not be empty")
        if ttl_ms < 1:
            raise ValueError("ttl_ms must be positive")
        lease_key, fencing_key = self._keys(job_id)
        token = await self._acquire_script(
            keys=[lease_key, fencing_key],
            args=[worker_id, ttl_ms],
        )
        if token is None:
            return None
        return ExecutionLease(job_id, self.queue_name, worker_id, int(token))

    async def renew(self, lease: ExecutionLease, ttl_ms: int) -> bool:
        if ttl_ms < 1:
            raise ValueError("ttl_ms must be positive")
        if lease.queue_name != self.queue_name:
            raise ValueError("lease belongs to a different queue")
        lease_key, _ = self._keys(lease.job_id)
        renewed = await self._renew_script(
            keys=[lease_key],
            args=[self._owner(lease), ttl_ms],
        )
        return int(renewed) == 1

    async def release(self, lease: ExecutionLease) -> bool:
        if lease.queue_name != self.queue_name:
            raise ValueError("lease belongs to a different queue")
        lease_key, _ = self._keys(lease.job_id)
        released = await self._release_script(
            keys=[lease_key],
            args=[self._owner(lease)],
        )
        return int(released) == 1
