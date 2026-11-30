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

package ch.ethz.systems.strymon.ds2.flink.nexmark.sources.generator;

import static org.apache.beam.sdk.nexmark.sources.generator.model.AuctionGenerator.lastBase0AuctionId;
import static org.apache.beam.sdk.nexmark.sources.generator.model.AuctionGenerator.nextBase0AuctionId;
import static org.apache.beam.sdk.nexmark.sources.generator.model.PersonGenerator.lastBase0PersonId;
import static org.apache.beam.sdk.nexmark.sources.generator.model.PersonGenerator.nextBase0PersonId;
import static org.apache.beam.sdk.nexmark.sources.generator.model.PriceGenerator.nextPrice;
import static org.apache.beam.sdk.nexmark.sources.generator.model.StringsGenerator.nextExtra;

import java.util.Random;
import org.apache.beam.sdk.nexmark.model.Bid;
import org.apache.beam.sdk.nexmark.sources.generator.GeneratorConfig;

/**
 * A drop-in replacement for Beam's {@link org.apache.beam.sdk.nexmark.sources.generator.model.BidGenerator}
 * whose "hot" batch sizes are configurable instead of hard-coded.
 *
 * <p>In stock Nexmark the hot auction/bidder is {@code floor(lastId / C) * C}, where {@code C}
 * (the constants {@code HOT_AUCTION_RATIO = 100000} and {@code HOT_BIDDER_RATIO = 100}) is the number
 * of consecutive ids that share a single hot key. The hot key therefore advances through the id space
 * as the stream progresses: over a run it takes {@code totalIds / C} distinct values, which a keyBy
 * spreads roughly evenly across parallel tasks — so the per-task load looks balanced even though one
 * key is hot at any instant.
 *
 * <p>Increasing {@code C} reduces the number of distinct hot keys, so the hotspot dwells on one
 * partition far longer (and, when {@code C} exceeds the total ids in the run, never moves) while still
 * preserving Nexmark's "moving" semantics. {@code C} is measured in records, so it tracks the run
 * length (the source's event cap), not the ingestion rate.
 */
public class SkewedBidGenerator {

  /** Beam's hard-coded defaults, kept so callers that don't care about skew get unchanged behavior. */
  public static final long DEFAULT_HOT_AUCTION_BATCH = 100000L;
  public static final long DEFAULT_HOT_BIDDER_BATCH = 100L;

  /**
   * Generate and return a random bid with next available id.
   *
   * @param hotAuctionBatch number of consecutive auction ids sharing one hot auction key (the bigger,
   *                        the more persistent the auction skew). Equivalent to Beam's {@code HOT_AUCTION_RATIO}.
   * @param hotBidderBatch  number of consecutive person ids sharing one hot bidder key. Equivalent to
   *                        Beam's {@code HOT_BIDDER_RATIO}.
   */
  public static Bid nextBid(
      long eventId, Random random, long timestamp, GeneratorConfig config,
      long hotAuctionBatch, long hotBidderBatch) {

    long auction;
    // Here P(bid will be for a hot auction) = 1 - 1/hotAuctionRatio.
    if (random.nextInt(config.getHotAuctionRatio()) > 0) {
      // Choose the first auction in the batch of last hotAuctionBatch auctions.
      auction = (lastBase0AuctionId(eventId) / hotAuctionBatch) * hotAuctionBatch;
    } else {
      auction = nextBase0AuctionId(eventId, random, config);
    }
    auction += GeneratorConfig.FIRST_AUCTION_ID;

    long bidder;
    // Here P(bid will be by a hot bidder) = 1 - 1/hotBiddersRatio
    if (random.nextInt(config.getHotBiddersRatio()) > 0) {
      // Choose the second person (so hot bidders and hot sellers don't collide) in the batch of
      // last hotBidderBatch people.
      bidder = (lastBase0PersonId(eventId) / hotBidderBatch) * hotBidderBatch + 1;
    } else {
      bidder = nextBase0PersonId(eventId, random, config);
    }
    bidder += GeneratorConfig.FIRST_PERSON_ID;

    long price = nextPrice(random);
    int currentSize = 8 + 8 + 8 + 8;
    String extra = nextExtra(random, currentSize, config.getAvgBidByteSize());
    return new Bid(auction, bidder, price, timestamp, extra);
  }
}
