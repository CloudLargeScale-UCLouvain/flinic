# Nexmark generator

Flink job that generates the Nexmark streams (`bid`, `auction`, `person`) as JSON into Kafka. It is
based on the Nexmark sources of the DS2 project (ETH Zürich, `ch.ethz.systems.strymon.ds2`), with a
faster JSON serializer and parallel Kafka writers.

```
mvn package                              # target/flink-examples-1.0-SNAPSHOT.jar
flink run -d -p 4 target/flink-examples-1.0-SNAPSHOT.jar --kafkaProducerAddress <broker:port> \
    --p-bid-source 4 --p-auction-source 4 --p-person-source 4 \
    --bidRate 92000 --auctionRate 0 --personRate 0
```

| Option | Meaning |
|---|---|
| `--kafkaProducerAddress` | Kafka bootstrap servers |
| `--bidRate`, `--auctionRate`, `--personRate` | events per second **per source instance** (0: stream not generated) |
| `--p-bid-source`, `--p-auction-source`, `--p-person-source` | number of source instances per stream |
| `--hotSellerBatch`, `--hotSellerRatio`, `--hotBidderRatio`, `--hotAuctionRatio`, ... | skew of the generated keys |

Each source instance emits its events for the current second as fast as it can, then sleeps until
the next second. The NPF scripts derive the per-stream rates from their `RATE` variable (92% bids for
the single-stream queries; 60% auctions and 20% persons for q3 and q8).

The `queries/` and `wordcount/` packages are the original DS2 jobs and are not used by the experiments.
