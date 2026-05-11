create table if not exists order_projection
(
    order_id uuid primary key,
    customer_id text not null,
    category text not null,
    region text not null,
    amount numeric(18,2) not null,
    current_status text not null,

    created_at timestamptz null,
    reserved_at timestamptz null,
    inventory_failed_at timestamptz null,
    paid_at timestamptz null,
    completed_at timestamptz null,
    shipped_at timestamptz null,
    delivered_at timestamptz null,
    cancelled_at timestamptz null,
    returned_at timestamptz null,

    last_event_at timestamptz null
    );

create index if not exists ix_order_projection_last_event_at
    on order_projection(last_event_at);

create index if not exists ix_order_projection_current_status
    on order_projection(current_status);


create table if not exists order_problem
(
    id bigserial primary key,
    order_id uuid not null,
    problem_type text not null,
    severity text not null,
    description text not null,
    detected_at timestamptz not null
);

create index if not exists ix_order_problem_order_id
    on order_problem(order_id);

create index if not exists ix_order_problem_detected_at
    on order_problem(detected_at);

create unique index if not exists ux_order_problem_order_type
    on order_problem(order_id, problem_type);


create table if not exists sla_violation
(
    id bigserial primary key,
    order_id uuid not null,
    stage text not null,
    expected_threshold_seconds int not null,
    actual_duration_seconds int not null,
    exceeded_by_seconds int not null,
    detected_at timestamptz not null,
    category text null,
    region text null,
    severity text not null
);

create index if not exists ix_sla_violation_detected_at
    on sla_violation(detected_at);

create index if not exists ix_sla_violation_stage
    on sla_violation(stage);

create index if not exists ix_sla_violation_detected_at_stage
    on sla_violation(detected_at, stage);

create unique index if not exists ux_sla_violation_order_stage
    on sla_violation(order_id, stage);


create table if not exists metrics_snapshot
(
    id bigserial primary key,
    snapshot_time timestamptz not null,

    total_processed_events bigint not null,
    active_orders int not null,
    finished_orders int not null,

    total_created bigint not null,
    total_reserved bigint not null,
    total_inventory_failed bigint not null,
    total_paid bigint not null,
    total_completed bigint not null,
    total_shipped bigint not null,
    total_delivered bigint not null,
    total_cancelled bigint not null,
    total_returned bigint not null,

    orders_with_problem int not null,
    sla_violations_total int not null,

    sum_create_to_reserve_seconds bigint not null,
    count_create_to_reserve bigint not null,
    avg_create_to_reserve_seconds double precision not null,

    sum_reserve_to_pay_seconds bigint not null,
    count_reserve_to_pay bigint not null,
    avg_reserve_to_pay_seconds double precision not null,

    sum_pay_to_complete_seconds bigint not null,
    count_pay_to_complete bigint not null,
    avg_pay_to_complete_seconds double precision not null,

    sum_complete_to_ship_seconds bigint not null,
    count_complete_to_ship bigint not null,
    avg_complete_to_ship_seconds double precision not null,

    sum_ship_to_deliver_seconds bigint not null,
    count_ship_to_deliver bigint not null,
    avg_ship_to_deliver_seconds double precision not null
);

create index if not exists ix_metrics_snapshot_snapshot_time
    on metrics_snapshot(snapshot_time);

create table if not exists analytics_checkpoint
(
    id bigserial primary key,
    created_at timestamptz not null,
    version text not null,
    payload jsonb not null
);

create index if not exists ix_analytics_checkpoint_created_at
    on analytics_checkpoint(created_at desc);