"""Validated request and response models for API v1."""

import ipaddress
from datetime import datetime
from typing import Annotated, Any
from uuid import UUID

from pydantic import AnyHttpUrl, BaseModel, ConfigDict, Field, StringConstraints, field_validator

from taskflow.queue import Priority

QueueName = Annotated[
    str, StringConstraints(min_length=1, max_length=100, pattern=r"^[A-Za-z0-9][A-Za-z0-9_.-]*$")
]
KeyLabel = Annotated[str, StringConstraints(min_length=1, max_length=100)]


class StrictRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)


class JobCreate(StrictRequest):
    queue_name: QueueName = "default"
    payload: dict[str, Any]
    priority: Priority = Priority.NORMAL
    idempotency_key: Annotated[str, StringConstraints(min_length=1, max_length=200)] | None = None

    @field_validator("payload")
    @classmethod
    def payload_has_task_type(cls, value: dict[str, Any]) -> dict[str, Any]:
        if not isinstance(value.get("task_type"), str) or not value["task_type"].strip():
            raise ValueError("payload must contain a non-empty task_type")
        return value


class JobRead(BaseModel):
    id: UUID
    queue_name: str
    status: str
    priority: Priority
    payload: dict[str, Any]
    result: dict[str, Any] | None
    available_at: datetime
    created_at: datetime
    updated_at: datetime


class ScheduleCreate(StrictRequest):
    name: Annotated[str, StringConstraints(min_length=1, max_length=200)]
    queue_name: QueueName = "default"
    cron_expression: Annotated[str, StringConstraints(min_length=1, max_length=100)]
    timezone: Annotated[str, StringConstraints(min_length=1, max_length=100)] = "UTC"
    payload: dict[str, Any]

    @field_validator("payload")
    @classmethod
    def payload_has_task_type(cls, value: dict[str, Any]) -> dict[str, Any]:
        if not isinstance(value.get("task_type"), str) or not value["task_type"].strip():
            raise ValueError("payload must contain a non-empty task_type")
        return value


class ScheduleRead(BaseModel):
    id: UUID
    name: str
    queue_name: str
    cron_expression: str
    timezone: str
    payload: dict[str, Any]
    enabled: bool
    next_run_at: datetime
    last_run_at: datetime | None
    created_at: datetime


class WebhookEndpointCreate(StrictRequest):
    url: AnyHttpUrl
    secret_ref: Annotated[
        str, StringConstraints(min_length=1, max_length=500, pattern=r"^[A-Z_][A-Z0-9_]*$")
    ]
    event_types: list[Annotated[str, StringConstraints(min_length=1, max_length=200)]] = Field(
        default_factory=list, max_length=50
    )

    @field_validator("url")
    @classmethod
    def require_safe_https_url(cls, value: AnyHttpUrl) -> AnyHttpUrl:
        if value.scheme != "https" or value.username is not None or value.password is not None:
            raise ValueError("webhook URL must use HTTPS and must not contain credentials")
        if value.host is None:
            raise ValueError("webhook URL must include a host")
        host = value.host.lower()
        if host in {"localhost", "localhost.localdomain"} or host.endswith(".localhost"):
            raise ValueError("webhook URL must not target a local host")
        try:
            address = ipaddress.ip_address(host)
        except ValueError:
            return value
        if not address.is_global:
            raise ValueError("webhook URL must not target a non-public IP address")
        return value

    @field_validator("event_types")
    @classmethod
    def event_types_must_be_unique(cls, value: list[str]) -> list[str]:
        if len(set(value)) != len(value):
            raise ValueError("event_types must not contain duplicates")
        return value


class WebhookEndpointRead(BaseModel):
    id: UUID
    url: str
    event_types: list[str]
    enabled: bool
    created_at: datetime


class ApiKeyCreate(StrictRequest):
    label: KeyLabel
    role: str = "viewer"
    expires_at: datetime | None = None

    @field_validator("role")
    @classmethod
    def role_must_be_supported(cls, value: str) -> str:
        if value not in {"admin", "operator", "viewer"}:
            raise ValueError("role must be admin, operator, or viewer")
        return value


class ApiKeyRead(BaseModel):
    id: UUID
    label: str
    role: str
    expires_at: datetime | None
    created_at: datetime
