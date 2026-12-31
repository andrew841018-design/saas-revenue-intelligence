-- mocks database: the simulated upstream systems (SPEC §4).
-- Re-runnable: every statement uses IF NOT EXISTS.

CREATE SCHEMA IF NOT EXISTS user_service;
CREATE SCHEMA IF NOT EXISTS subscription_service;
CREATE SCHEMA IF NOT EXISTS payment_service;
CREATE SCHEMA IF NOT EXISTS product_event_service;

-- §4.1
CREATE TABLE IF NOT EXISTS user_service.users (
    user_id             text        PRIMARY KEY,
    email               text        NOT NULL UNIQUE,
    signup_date         date        NOT NULL,
    country             text        NOT NULL,
    acquisition_channel text        NOT NULL
        CHECK (acquisition_channel IN ('organic', 'paid_search', 'social', 'referral', 'partner')),
    account_status      text        NOT NULL CHECK (account_status IN ('active', 'closed')),
    created_at          timestamptz NOT NULL,
    updated_at          timestamptz NOT NULL
);
CREATE INDEX IF NOT EXISTS users_updated_at_user_id_idx
    ON user_service.users (updated_at, user_id);

-- §4.2 current state (served by the mock, not extracted by the pipeline)
CREATE TABLE IF NOT EXISTS subscription_service.subscriptions (
    subscription_id      text        PRIMARY KEY,
    user_id              text        NOT NULL REFERENCES user_service.users (user_id),
    plan_id              text        NOT NULL
        CHECK (plan_id IN ('starter', 'pro', 'business', 'enterprise')),
    billing_cycle        text        NOT NULL CHECK (billing_cycle IN ('monthly', 'annual')),
    subscription_status  text        NOT NULL
        CHECK (subscription_status IN ('active', 'past_due', 'canceled')),
    start_date           date        NOT NULL,
    current_period_start timestamptz NOT NULL,
    current_period_end   timestamptz NOT NULL,
    cancel_at_period_end boolean     NOT NULL DEFAULT false,
    canceled_at          timestamptz NULL,
    updated_at           timestamptz NOT NULL
);

-- §4.3 append-only; each row carries the full state after the event
CREATE TABLE IF NOT EXISTS subscription_service.subscription_events (
    event_id            text        PRIMARY KEY,
    subscription_id     text        NOT NULL
        REFERENCES subscription_service.subscriptions (subscription_id),
    user_id             text        NOT NULL,
    event_type          text        NOT NULL
        CHECK (event_type IN ('created', 'plan_changed', 'cancel_scheduled', 'past_due',
                              'recovered', 'canceled')),
    plan_id             text        NOT NULL,
    billing_cycle       text        NOT NULL,
    subscription_status text        NOT NULL,
    effective_at        timestamptz NOT NULL,
    received_at         timestamptz NOT NULL
);
CREATE INDEX IF NOT EXISTS subscription_events_received_at_event_id_idx
    ON subscription_service.subscription_events (received_at, event_id);

-- §4.4
CREATE TABLE IF NOT EXISTS payment_service.payments (
    payment_id          text          PRIMARY KEY,
    user_id             text          NOT NULL,
    subscription_id     text          NOT NULL,
    original_payment_id text          NULL REFERENCES payment_service.payments (payment_id),
    transaction_type    text          NOT NULL CHECK (transaction_type IN ('charge', 'refund')),
    amount              numeric(12,2) NOT NULL CHECK (amount > 0),
    currency            text          NOT NULL CHECK (currency = 'USD'),
    payment_status      text          NOT NULL
        CHECK (payment_status IN ('pending', 'succeeded', 'failed')),
    payment_method      text          NOT NULL CHECK (payment_method IN ('card', 'bank_transfer')),
    created_at          timestamptz   NOT NULL,
    processed_at        timestamptz   NULL,
    updated_at          timestamptz   NOT NULL
);
CREATE INDEX IF NOT EXISTS payments_updated_at_payment_id_idx
    ON payment_service.payments (updated_at, payment_id);

-- §4.5
CREATE TABLE IF NOT EXISTS product_event_service.product_events (
    event_id        text        PRIMARY KEY,
    user_id         text        NOT NULL,
    event_type      text        NOT NULL
        CHECK (event_type IN ('login', 'feature_used', 'report_generated', 'project_created',
                              'export_data')),
    event_timestamp timestamptz NOT NULL,
    session_id      text        NOT NULL,
    properties      jsonb       NOT NULL DEFAULT '{}',
    received_at     timestamptz NOT NULL
);
CREATE INDEX IF NOT EXISTS product_events_received_at_event_id_idx
    ON product_event_service.product_events (received_at, event_id);
