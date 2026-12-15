import hashlib

import pytest

from taskflow.api.auth import hash_api_key
from taskflow.webhooks.delivery import EnvironmentSecretResolver, SecretResolutionError


def test_api_key_hash_is_sha256_of_raw_key() -> None:
    raw_key = "tf_live_example_key"

    hashed = hash_api_key(raw_key)

    assert hashed == hashlib.sha256(raw_key.encode("utf-8")).hexdigest()
    assert raw_key not in hashed


@pytest.mark.asyncio
async def test_environment_secret_resolver_requires_a_long_configured_secret(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    resolver = EnvironmentSecretResolver()
    monkeypatch.delenv("TASKFLOW_TEST_HOOK_SECRET", raising=False)

    with pytest.raises(SecretResolutionError, match="is unset"):
        await resolver.resolve("TASKFLOW_TEST_HOOK_SECRET")

    monkeypatch.setenv("TASKFLOW_TEST_HOOK_SECRET", "short")
    with pytest.raises(SecretResolutionError, match="at least 32 bytes"):
        await resolver.resolve("TASKFLOW_TEST_HOOK_SECRET")

    secret = "s" * 32
    monkeypatch.setenv("TASKFLOW_TEST_HOOK_SECRET", secret)
    assert await resolver.resolve("TASKFLOW_TEST_HOOK_SECRET") == secret.encode()
