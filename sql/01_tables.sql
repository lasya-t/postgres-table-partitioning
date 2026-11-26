-- Same data twice: one plain table and one range-partitioned by month.
DROP TABLE IF EXISTS events_plain, events_part CASCADE;

CREATE TABLE events_plain (
    event_id    bigint      NOT NULL,
    account_id  int         NOT NULL,
    event_type  text        NOT NULL,
    amount      numeric(10,2),
    created_at  timestamptz NOT NULL,
    PRIMARY KEY (event_id)
);

-- On a partitioned table the primary key must include the partition key.
CREATE TABLE events_part (
    event_id    bigint      NOT NULL,
    account_id  int         NOT NULL,
    event_type  text        NOT NULL,
    amount      numeric(10,2),
    created_at  timestamptz NOT NULL,
    PRIMARY KEY (event_id, created_at)
) PARTITION BY RANGE (created_at);

-- Catches rows outside every monthly range instead of failing the insert.
CREATE TABLE events_part_default PARTITION OF events_part DEFAULT;
