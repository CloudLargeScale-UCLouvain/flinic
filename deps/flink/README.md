# Flink 1.20.0 setup

All experiments run on Apache Flink 1.20.0 with two small changes and the configurations in this folder.

- `flink-1.20.0-keygroup.patch` (flink-runtime): keyed state accepts a key whose key group belongs to
  another subtask, mapping it into the local range instead of failing. It is needed for the load
  balancers: the SmartNIC partitions events itself and reassigns keys under skew, so a record can reach
  a subtask that Flink's own hash would not pick.
- `flink-1.20.0-bin.patch` (start scripts): `CPUMIN`/`CPUMAX` and `JOBMANAGER_CPU` pin the TaskManager
  and JobManager to cores (real-time priority, needs `sudo`), as set by the NPF scripts.
- `conf/`: the cluster that runs the queries (on the host). `conf-storage/` and `conf-generator/`: the
  clusters that run the Nexmark generators, on the storage machine and on the generator machine
  (`--tags remotegen`). They enable the Prometheus reporter that the scripts scrape for throughput.

## Build

```
git clone https://github.com/apache/flink.git && cd flink
git checkout release-1.20.0
git apply /path/to/deps/flink/flink-1.20.0-keygroup.patch
./mvnw clean install -DskipTests -Dfast -pl flink-dist -am
cp -r flink-dist/target/flink-1.20.0-bin/flink-1.20.0 $HOME/flink-dev
cd $HOME/flink-dev
patch -p1 < /path/to/deps/flink/flink-1.20.0-bin.patch
cp -r conf conf-storage && cp -r conf conf-generator
for c in conf conf-storage conf-generator; do cp /path/to/deps/flink/$c/* $c/; done
```

Build with Flink's own wrapper `./mvnw`, which fetches the Maven version Flink requires (3.8.6); `-Dfast`
skips the check that would refuse another version.

Set `FLINK_HOME` to this folder. Building `flink-components` with `FLINK_HOME` set copies the RDMA
connector jar and `librdmaconnection.so` into `$FLINK_HOME/lib` (see `flink-components/README.md`).
