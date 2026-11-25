create schema if not exists silver;
create schema if not exists gold;
create schema if not exists ops;

create table if not exists silver.orders (
    order_id        varchar primary key,
    customer_id     varchar not null,
    order_ts        timestamp not null,
    updated_at      timestamp not null,
    status          varchar not null,
    currency        varchar,
    shipping_amount decimal(10, 2),
    coupon_code     varchar,
    batch_date      date,
    _ingested_at    varchar
);

create table if not exists silver.order_items (
    order_id     varchar not null,
    line_no      integer not null,
    product_id   varchar not null,
    quantity     integer not null,
    unit_price   decimal(12, 2) not null,
    discount     decimal(4, 2) not null,
    batch_date   date,
    primary key (order_id, line_no)
);

-- SCD type 2: one row per version of a customer
create table if not exists silver.customers (
    customer_id  varchar not null,
    email        varchar,
    country      varchar,
    segment      varchar,
    signup_date  date,
    attr_hash    varchar not null,
    valid_from   date not null,
    valid_to     date not null,
    is_current   boolean not null
);

create table if not exists silver.products (
    product_id   varchar primary key,
    product_name varchar,
    category     varchar,
    list_price   decimal(12, 2),
    batch_date   date
);

create table if not exists silver.events (
    event_id    varchar primary key,
    user_id     varchar not null,
    event_type  varchar not null,
    event_ts    timestamp not null,
    event_date  date not null,
    page        varchar,
    product_id  varchar,
    device      varchar,
    batch_date  date,
    is_late     boolean
);

create table if not exists ops.pipeline_runs (
    run_id     varchar,
    task       varchar,
    status     varchar,
    attempts   integer,
    started_at timestamp,
    ended_at   timestamp,
    error      varchar
);

create table if not exists ops.dq_results (
    run_id     varchar,
    checked_at timestamp,
    table_name varchar,
    check_name varchar,
    severity   varchar,
    passed     boolean,
    failing_rows bigint,
    detail     varchar
);
