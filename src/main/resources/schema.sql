DROP TABLE IF EXISTS outbox_events;
DROP TABLE IF EXISTS orders;

CREATE TABLE orders
(
    id     BIGINT PRIMARY KEY,
    status VARCHAR(20) NOT NULL
);


CREATE TABLE outbox_events
(
    id           BIGINT PRIMARY KEY,
    aggregate_id BIGINT      NOT NULL,
    event_type   VARCHAR(50) NOT NULL,
    published_at   TIMESTAMP NULL
);
