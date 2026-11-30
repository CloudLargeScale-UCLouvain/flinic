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
    extra  VARCHAR(600),
    WATERMARK FOR `dateTime` AS `dateTime` - INTERVAL '4' SECOND)
WITH (
    'connector' = 'kafka',
    'topic' = 'auction',
    'properties.bootstrap.servers' = '10.100.0.1:9094',
    'properties.group.id' = 'nexmark',
    'scan.startup.mode' = 'earliest-offset',
    'sink.partitioner' = 'round-robin',
    'properties.metadata.max.age.ms' = '1800000',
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
    extra  VARCHAR(240),
    WATERMARK FOR `dateTime` AS `dateTime` - INTERVAL '4' SECOND)
WITH (
    'connector' = 'kafka',
    'topic' = 'person',
    'properties.bootstrap.servers' = '10.100.0.1:9094',
    'properties.group.id' = 'nexmark',
    'scan.startup.mode' = 'earliest-offset',
    'sink.partitioner' = 'round-robin',
    'properties.metadata.max.age.ms' = '1800000',
    'format' = 'json'
);
CREATE TABLE bid (
    auction  BIGINT,
    bidder  BIGINT,
    price  BIGINT,
    `dateTime`  TIMESTAMP(3),
    extra  VARCHAR(120),
    WATERMARK FOR `dateTime` AS `dateTime` - INTERVAL '4' SECOND)
WITH (
    'connector' = 'kafka',
    'topic' = 'bid',
    'properties.bootstrap.servers' = '10.100.0.1:9094',
    'properties.group.id' = 'nexmark',
    'scan.startup.mode' = 'earliest-offset',
    'sink.partitioner' = 'round-robin',
    'properties.metadata.max.age.ms' = '1800000',
    'format' = 'json'
);


CREATE TABLE nexmark_q1 (
  auction  BIGINT,
  bidder  BIGINT,
  price  DECIMAL(23, 3),
  `dateTime`  TIMESTAMP(3),
  extra  VARCHAR(120)
  ) WITH (
          'connector' = 'blackhole'
      );

CREATE TABLE nexmark_q2 (
  auction  BIGINT,
  price  BIGINT
  ) WITH (
          'connector' = 'blackhole'
      );

CREATE TABLE nexmark_q3 (
  name  VARCHAR(14),
  city  VARCHAR(13),
  state  VARCHAR(2),
  id  BIGINT
  ) WITH (
          'connector' = 'blackhole'
      );

CREATE TABLE nexmark_q5 (
  auction  BIGINT,
  num  BIGINT
  ) WITH (
          'connector' = 'blackhole'
      );

CREATE TABLE nexmark_q8 (
  id  BIGINT,
  name  VARCHAR(14),
  stime  TIMESTAMP(3)
  ) WITH (
          'connector' = 'blackhole'
      );
CREATE TABLE nexmark_q11 (
    bidder BIGINT,
    bid_count BIGINT,
    starttime TIMESTAMP(3),
    endtime TIMESTAMP(3)
) WITH (
        'connector' = 'blackhole'
    );
