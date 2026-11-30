# Patched librdkafka

FliNIC's ingestion links against a modified librdkafka 2.13.0:

- `0001-upstream-assignor-fix.patch`: an upstream fix (confluentinc/librdkafka#5278) that our tree includes.
- `0002-flinic-broker-thread-callbacks.patch`: our changes. Messages are handed to the application
  callback directly on the broker thread, and a new `fetch_boundary_cb` fires once per processed Fetch
  response. The ingestion uses that callback to parse and send each batch.

## Build

```
git clone https://github.com/confluentinc/librdkafka.git && cd librdkafka
git checkout v2.13.0
git apply /path/to/deps/librdkafka/0001-upstream-assignor-fix.patch
git apply /path/to/deps/librdkafka/0002-flinic-broker-thread-callbacks.patch
./configure --prefix=$HOME/librdkafka/install && make -j && make install
```

Build it twice: on the host (x86) and on the SmartNIC (ARM), each with its own prefix. There is no
cross-compilation. The ingestion `Makefile` finds the library through `pkg-config`:

```
export PKG_CONFIG_PATH=$HOME/librdkafka/install/lib/pkgconfig:$PKG_CONFIG_PATH
export LD_LIBRARY_PATH=$HOME/librdkafka/install/lib:$LD_LIBRARY_PATH
```
