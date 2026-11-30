# Kafka 4.0.0 broker

The broker runs on the storage machine in KRaft mode, with the stock Kafka 4.0.0 distribution
(Scala 2.13) and `server.properties` from this folder. The scripts expect it to be running before an
experiment starts; they create and delete the topics themselves.

The listeners matter:

| Listener | Address | Used by |
|---|---|---|
| `PLAINTEXT` | `localhost:9092` | scripts on the storage machine, the default generator cluster |
| `EXTERNAL` | `10.100.0.1:9094` | the host (vanilla Flink) and the SmartNIC ingestion |
| `EXTERNALGEN` | `10.101.0.1:9096` | the generator machine (`--tags remotegen`) |

```
curl -O https://archive.apache.org/dist/kafka/4.0.0/kafka_2.13-4.0.0.tgz
tar xzf kafka_2.13-4.0.0.tgz && cd kafka_2.13-4.0.0
KAFKA_CLUSTER_ID=$(bin/kafka-storage.sh random-uuid)
bin/kafka-storage.sh format --standalone -t $KAFKA_CLUSTER_ID -c /path/to/deps/kafka/server.properties
bin/kafka-server-start.sh -daemon /path/to/deps/kafka/server.properties
```

Adapt `advertised.listeners` and `log.dirs` to your machines.
