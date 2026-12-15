from sqlalchemy.dialects import postgresql
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.schema import CreateTable
from sqlalchemy.types import Uuid

from taskflow.db.base import Base
from taskflow.db.models import (
    ApiKey,
    IdempotencyRecord,
    Job,
    JobAttempt,
    OutboxEvent,
    Schedule,
    Tenant,
    WebhookDelivery,
    WebhookDeliveryAttempt,
    WebhookEndpoint,
)


def test_metadata_contains_all_phase_two_tables() -> None:
    assert set(Base.metadata.tables) == {
        "tenants",
        "api_keys",
        "jobs",
        "job_attempts",
        "idempotency_records",
        "outbox_events",
        "webhook_endpoints",
        "webhook_deliveries",
        "webhook_delivery_attempts",
        "schedules",
    }


def test_primary_keys_are_uuid_and_json_payloads_are_postgresql_jsonb() -> None:
    models = (
        Tenant,
        ApiKey,
        Job,
        JobAttempt,
        IdempotencyRecord,
        OutboxEvent,
        WebhookEndpoint,
        WebhookDelivery,
        WebhookDeliveryAttempt,
        Schedule,
    )

    for model in models:
        assert isinstance(model.__table__.c.id.type, Uuid)
        assert model.__table__.c.id.primary_key

    for table_name, column_name in (
        ("jobs", "payload"),
        ("job_attempts", "result"),
        ("outbox_events", "payload"),
        ("webhook_endpoints", "event_types"),
        ("schedules", "payload"),
    ):
        assert isinstance(Base.metadata.tables[table_name].c[column_name].type, JSONB)


def test_postgresql_table_ddl_compiles_for_all_models() -> None:
    for table in Base.metadata.sorted_tables:
        ddl = str(CreateTable(table).compile(dialect=postgresql.dialect()))  # type: ignore[no-untyped-call]
        assert f"CREATE TABLE {table.name}" in ddl
