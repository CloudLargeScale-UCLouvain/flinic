/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package ch.ethz.systems.strymon.ds2.flink.nexmark.sources;

import ch.ethz.systems.strymon.ds2.flink.nexmark.sources.generator.SkewedAuctionGenerator;
import org.apache.beam.sdk.nexmark.NexmarkConfiguration;
import org.apache.beam.sdk.nexmark.model.Auction;
import org.apache.beam.sdk.nexmark.sources.generator.GeneratorConfig;
import org.apache.flink.streaming.api.functions.source.RichParallelSourceFunction;

import java.util.concurrent.ThreadLocalRandom;

/**
 * A ParallelSourceFunction that generates Nexmark Person data
 */
public class AuctionSourceFunction extends RichParallelSourceFunction<Auction> {

    private volatile boolean running = true;
    private final GeneratorConfig config;
    private long eventsCountSoFar = 0;
    private final int rate;

    // Number of consecutive person ids sharing one hot seller key. Bigger => more persistent skew on
    // keyBy(seller) (Q3/Q8). See SkewedAuctionGenerator for details.
    private final long hotSellerBatch;

    /** Backwards-compatible constructor: reproduces stock Nexmark behavior (no extra skew). */
    public AuctionSourceFunction(int srcRate) {
        this(srcRate, NexmarkConfiguration.DEFAULT.hotSellersRatio,
                SkewedAuctionGenerator.DEFAULT_HOT_SELLER_BATCH);
    }

    /**
     * @param hotSellerRatio P(auction by the hot seller) = 1 - 1/hotSellerRatio (Nexmark default 4).
     * @param hotSellerBatch number of person ids sharing one hot seller key (Nexmark default 100).
     */
    public AuctionSourceFunction(int srcRate, int hotSellerRatio, long hotSellerBatch) {
        this.rate = srcRate;
        this.hotSellerBatch = hotSellerBatch;
        NexmarkConfiguration configuration = new NexmarkConfiguration();
        configuration.hotSellersRatio = hotSellerRatio;
        this.config =  new GeneratorConfig(configuration, 1, 1000L, 0, 1);
    }

    @Override
    public void run(SourceContext<Auction> ctx) throws Exception {
        // One RNG per source subtask, reused across events
        final ThreadLocalRandom rnd = ThreadLocalRandom.current();
        while (running && eventsCountSoFar < 70_000_000) {
            long emitStartTime = System.currentTimeMillis();

            for (int i = 0; i < rate; i++) {
                long nextId = nextId();

                // When, in event time, we should generate the event. Monotonic.
                long eventTimestamp =
                        config.timestampAndInterEventDelayUsForEvent(
                                config.nextEventNumber(eventsCountSoFar)).getKey();

                ctx.collect(SkewedAuctionGenerator.nextAuction(
                        eventsCountSoFar, nextId, rnd, eventTimestamp, config, hotSellerBatch));
                eventsCountSoFar++;
            }

            // Sleep for the rest of timeslice if needed
            long emitTime = System.currentTimeMillis() - emitStartTime;
            if (emitTime < 1000) {
                Thread.sleep(1000 - emitTime);
            }
        }
    }

    @Override
    public void cancel() {
        running = false;
    }

    private long nextId() {
        return config.firstEventId + config.nextAdjustedEventNumber(eventsCountSoFar);
    }

}
