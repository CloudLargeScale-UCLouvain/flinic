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

import ch.ethz.systems.strymon.ds2.flink.nexmark.sources.generator.SkewedBidGenerator;
import org.apache.beam.sdk.nexmark.NexmarkConfiguration;
import org.apache.beam.sdk.nexmark.model.Bid;
import org.apache.beam.sdk.nexmark.sources.generator.GeneratorConfig;
import org.apache.flink.streaming.api.functions.source.RichParallelSourceFunction;

import java.util.concurrent.ThreadLocalRandom;

/**
 * A ParallelSourceFunction that generates Nexmark Bid data
 */
public class BidSourceFunction extends RichParallelSourceFunction<Bid> {

    private volatile boolean running = true;
    private final GeneratorConfig config;
    private long eventsCountSoFar = 0;
    private final int rate;

    // Number of consecutive ids sharing one hot key. Bigger => more persistent skew on
    // keyBy(auction) (Q5) / keyBy(bidder) (Q11). See SkewedBidGenerator for details.
    private final long hotAuctionBatch;
    private final long hotBidderBatch;

    /** Backwards-compatible constructor: reproduces stock Nexmark behavior (no extra skew). */
    public BidSourceFunction(int srcRate) {
        this(srcRate, NexmarkConfiguration.DEFAULT.hotAuctionRatio,
                NexmarkConfiguration.DEFAULT.hotBiddersRatio,
                SkewedBidGenerator.DEFAULT_HOT_AUCTION_BATCH,
                SkewedBidGenerator.DEFAULT_HOT_BIDDER_BATCH);
    }

    /**
     * @param hotAuctionRatio P(bid hits the hot auction) = 1 - 1/hotAuctionRatio (Nexmark default 2).
     * @param hotBidderRatio  P(bid by the hot bidder)   = 1 - 1/hotBidderRatio  (Nexmark default 4).
     * @param hotAuctionBatch number of auction ids sharing one hot key (Nexmark default 100000).
     * @param hotBidderBatch  number of person ids sharing one hot bidder key (Nexmark default 100).
     */
    public BidSourceFunction(int srcRate, int hotAuctionRatio, int hotBidderRatio,
                             long hotAuctionBatch, long hotBidderBatch) {
        this.rate = srcRate;
        this.hotAuctionBatch = hotAuctionBatch;
        this.hotBidderBatch = hotBidderBatch;
        NexmarkConfiguration configuration = new NexmarkConfiguration();
        configuration.hotAuctionRatio = hotAuctionRatio;
        configuration.hotBiddersRatio = hotBidderRatio;
        this.config =  new GeneratorConfig(configuration, 1, 1000L, 0, 1);
    }

    @Override
    public void run(SourceContext<Bid> ctx) throws Exception {
        // One RNG per source subtask, reused across events
        final ThreadLocalRandom rnd = ThreadLocalRandom.current();
        while (running && eventsCountSoFar < 20_000_000) {
            long emitStartTime = System.currentTimeMillis();

            for (int i = 0; i < rate; i++) {

                long nextId = nextId();

                // When, in event time, we should generate the event. Monotonic.
                long eventTimestamp =
                        config.timestampAndInterEventDelayUsForEvent(
                                config.nextEventNumber(eventsCountSoFar)).getKey();

                ctx.collect(SkewedBidGenerator.nextBid(
                        nextId, rnd, eventTimestamp, config, hotAuctionBatch, hotBidderBatch));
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
