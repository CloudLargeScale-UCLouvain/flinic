-- Batch reference for the fault-tolerance experiment: vanilla Flink over exactly what Kafka holds
-- once the generator stopped (latest-offset bound), same query and CSV sink as the FT run.
SET 'execution.runtime-mode' = 'batch';
SET 'table.dml-sync' = 'true';
SET 'parallelism.default' = '@PARALLELISM@';

CREATE TABLE auction (
    id  BIGINT,
    itemName  VARCHAR(19),
    description  VARCHAR(99),
    initialBid  BIGINT,
    reserve  BIGINT,
    expires  TIMESTAMP(3),
    seller  BIGINT,
    category  BIGINT,
    `dateTime`  TIMESTAMP(3),
    extra  VARCHAR(600)
) WITH (
    'connector' = 'kafka',
    'topic' = 'auction',
    'properties.bootstrap.servers' = '10.100.0.1:9094',
    'properties.group.id' = 'ft-reference',
    'scan.startup.mode' = 'earliest-offset',
    'scan.bounded.mode' = 'latest-offset',
    'format' = 'json'
);
CREATE TABLE person (
    id  BIGINT,
    name  VARCHAR(14),
    emailAddress  VARCHAR(16),
    creditCard  VARCHAR(19),
    city  VARCHAR(13),
    state  VARCHAR(2),
    `dateTime`  TIMESTAMP(3),
    extra  VARCHAR(240)
) WITH (
    'connector' = 'kafka',
    'topic' = 'person',
    'properties.bootstrap.servers' = '10.100.0.1:9094',
    'properties.group.id' = 'ft-reference',
    'scan.startup.mode' = 'earliest-offset',
    'scan.bounded.mode' = 'latest-offset',
    'format' = 'json'
);
CREATE TABLE nexmark_q3 (
    name  VARCHAR(14),
    city  VARCHAR(13),
    state  VARCHAR(2),
    id  BIGINT
) WITH (
    'connector' = 'filesystem',
    'path' = 'file://@REF_DIR@',
    'format' = 'csv'
);

INSERT INTO nexmark_q3
SELECT
    P.name, P.city, P.state, A.id
FROM
    auction AS A INNER JOIN person AS P on A.seller = P.id
WHERE
    A.category = 10 and (P.state = 'OR' OR P.state = 'ID' OR P.state = 'CA');
