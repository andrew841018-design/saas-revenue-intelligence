"""Endpoint table (SPEC §5.1). Table and column names come only from here, never from input."""

from dataclasses import dataclass


@dataclass(frozen=True)
class Resource:
    service: str
    path: str
    schema: str
    table: str
    incremental_column: str
    id_column: str
    columns: tuple[str, ...]  # all columns of SPEC §4, in SPEC order
    required: tuple[str, ...]  # SPEC §7.4; for /subscriptions its NOT NULL columns


RESOURCES: tuple[Resource, ...] = (
    Resource(
        service="users",
        path="/users",
        schema="user_service",
        table="users",
        incremental_column="updated_at",
        id_column="user_id",
        columns=(
            "user_id",
            "email",
            "signup_date",
            "country",
            "acquisition_channel",
            "account_status",
            "created_at",
            "updated_at",
        ),
        required=("user_id", "email", "signup_date", "updated_at"),
    ),
    Resource(
        service="subscriptions",
        path="/subscriptions",
        schema="subscription_service",
        table="subscriptions",
        incremental_column="updated_at",
        id_column="subscription_id",
        columns=(
            "subscription_id",
            "user_id",
            "plan_id",
            "billing_cycle",
            "subscription_status",
            "start_date",
            "current_period_start",
            "current_period_end",
            "cancel_at_period_end",
            "canceled_at",
            "updated_at",
        ),
        required=(
            "subscription_id",
            "user_id",
            "plan_id",
            "billing_cycle",
            "subscription_status",
            "start_date",
            "current_period_start",
            "current_period_end",
            "cancel_at_period_end",
            "updated_at",
        ),
    ),
    Resource(
        service="subscriptions",
        path="/subscription-events",
        schema="subscription_service",
        table="subscription_events",
        incremental_column="received_at",
        id_column="event_id",
        columns=(
            "event_id",
            "subscription_id",
            "user_id",
            "event_type",
            "plan_id",
            "billing_cycle",
            "subscription_status",
            "effective_at",
            "received_at",
        ),
        required=(
            "event_id",
            "subscription_id",
            "user_id",
            "event_type",
            "plan_id",
            "billing_cycle",
            "subscription_status",
            "effective_at",
            "received_at",
        ),
    ),
    Resource(
        service="payments",
        path="/payments",
        schema="payment_service",
        table="payments",
        incremental_column="updated_at",
        id_column="payment_id",
        columns=(
            "payment_id",
            "user_id",
            "subscription_id",
            "original_payment_id",
            "transaction_type",
            "amount",
            "currency",
            "payment_status",
            "payment_method",
            "created_at",
            "processed_at",
            "updated_at",
        ),
        required=(
            "payment_id",
            "user_id",
            "subscription_id",
            "transaction_type",
            "amount",
            "payment_status",
            "payment_method",
            "created_at",
            "updated_at",
        ),
    ),
    Resource(
        service="product_events",
        path="/events",
        schema="product_event_service",
        table="product_events",
        incremental_column="received_at",
        id_column="event_id",
        columns=(
            "event_id",
            "user_id",
            "event_type",
            "event_timestamp",
            "session_id",
            "properties",
            "received_at",
        ),
        required=("event_id", "user_id", "event_timestamp", "received_at"),
    ),
)

SERVICES: frozenset[str] = frozenset(r.service for r in RESOURCES)
