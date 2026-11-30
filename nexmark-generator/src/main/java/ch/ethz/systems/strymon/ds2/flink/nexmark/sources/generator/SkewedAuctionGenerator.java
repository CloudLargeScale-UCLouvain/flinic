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
import static org.apache.beam.sdk.nexmark.sources.generator.model.LongGenerator.nextLong;
import static org.apache.beam.sdk.nexmark.sources.generator.model.PersonGenerator.lastBase0PersonId;
import static org.apache.beam.sdk.nexmark.sources.generator.model.PersonGenerator.nextBase0PersonId;
import static org.apache.beam.sdk.nexmark.sources.generator.model.PriceGenerator.nextPrice;
import static org.apache.beam.sdk.nexmark.sources.generator.model.StringsGenerator.nextExtra;
import static org.apache.beam.sdk.nexmark.sources.generator.model.StringsGenerator.nextString;

import java.util.Random;
import org.apache.beam.sdk.nexmark.model.Auction;
import org.apache.beam.sdk.nexmark.sources.generator.GeneratorConfig;

/**
 * A drop-in replacement for Beam's {@link org.apache.beam.sdk.nexmark.sources.generator.model.AuctionGenerator}
 * whose hot-seller batch size is configurable instead of hard-coded ({@code HOT_SELLER_RATIO = 100}).
 *
 * <p>See {@link SkewedBidGenerator} for why a larger batch yields more persistent partition skew on
 * keyBy(seller) (e.g. Q3/Q8) while preserving Nexmark's moving-hotspot semantics.
 */
public class SkewedAuctionGenerator {

  /** Beam's hard-coded default, kept so callers that don't care about skew get unchanged behavior. */
  public static final long DEFAULT_HOT_SELLER_BATCH = 100L;

  /** Keep the number of categories small so the example queries will find results. */
  private static final int NUM_CATEGORIES = 5;

  /**
   * Generate and return a random auction with next available id.
   *
   * @param hotSellerBatch number of consecutive person ids sharing one hot seller key (the bigger,
   *                       the more persistent the seller skew). Equivalent to Beam's {@code HOT_SELLER_RATIO}.
   */
  public static Auction nextAuction(
      long eventsCountSoFar, long eventId, Random random, long timestamp,
      GeneratorConfig config, long hotSellerBatch) {

    long id = lastBase0AuctionId(eventId) + GeneratorConfig.FIRST_AUCTION_ID;

    long seller;
    // Here P(auction will be for a hot seller) = 1 - 1/hotSellersRatio.
    if (random.nextInt(config.getHotSellersRatio()) > 0) {
      // Choose the first person in the batch of last hotSellerBatch people.
      seller = (lastBase0PersonId(eventId) / hotSellerBatch) * hotSellerBatch;
    } else {
      seller = nextBase0PersonId(eventId, random, config);
    }
    seller += GeneratorConfig.FIRST_PERSON_ID;

    long category = GeneratorConfig.FIRST_CATEGORY_ID + random.nextInt(NUM_CATEGORIES);
    long initialBid = nextPrice(random);
    long expires = timestamp + nextAuctionLengthMs(eventsCountSoFar, random, timestamp, config);
    String name = nextString(random, 20);
    String desc = nextString(random, 100);
    long reserve = initialBid + nextPrice(random);
    int currentSize = 8 + name.length() + desc.length() + 8 + 8 + 8 + 8 + 8;
    String extra = nextExtra(random, currentSize, config.getAvgAuctionByteSize());
    return new Auction(id, name, desc, initialBid, reserve, timestamp, expires, seller, category,
        extra);
  }

  /**
   * Return a random time delay, in milliseconds, for length of auctions. Reimplemented here because
   * Beam's equivalent is private; logic is identical to
   * {@code AuctionGenerator.nextAuctionLengthMs}.
   */
  private static long nextAuctionLengthMs(
      long eventsCountSoFar, Random random, long timestamp, GeneratorConfig config) {

    long currentEventNumber = config.nextAdjustedEventNumber(eventsCountSoFar);
    long numEventsForAuctions =
        (config.getNumInFlightAuctions() * GeneratorConfig.PROPORTION_DENOMINATOR)
            / GeneratorConfig.AUCTION_PROPORTION;
    long futureAuction = config
        .timestampAndInterEventDelayUsForEvent(currentEventNumber + numEventsForAuctions)
        .getKey();
    long horizonMs = futureAuction - timestamp;
    return 1L + nextLong(random, Math.max(horizonMs * 2, 1L));
  }
}
