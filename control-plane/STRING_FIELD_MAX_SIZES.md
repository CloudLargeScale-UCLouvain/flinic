# Nexmark String Field Maximum Sizes

## Overview
This document summarizes the maximum sizes for all string fields in the Nexmark models.

## How Sizes Are Calculated

### `nextString(random, maxLength)`
Generates strings with length from **3 to maxLength-1** (inclusive).
- Formula: `len = MIN_STRING_LENGTH + random.nextInt(maxLength - MIN_STRING_LENGTH)`
- Where MIN_STRING_LENGTH = 3
- Maximum length = maxLength - 1

### `nextExtra(random, currentSize, desiredAverageSize)`
Generates strings with size ranging from **80% to 120%** of desiredAverageSize (±20%).
- Source: `StringsGenerator.java:79-81`
- Formula: `delta = desiredAverageSize * 0.2`, then size = (desiredAverageSize - delta) + random.nextInt(2 * delta)
- Maximum size ≈ 1.2 × desiredAverageSize

### Default Average Byte Sizes (from NexmarkConfiguration.java)
- Person: **200 bytes** (avgPersonByteSize)
- Auction: **500 bytes** (avgAuctionByteSize)
- Bid: **100 bytes** (avgBidByteSize)

---

## Person Model String Fields

| Field | Maximum Size | Source |
|-------|-------------|--------|
| name | 14 chars | FIRST_NAMES + LAST_NAMES arrays (e.g., "Deiter Walton") |
| emailAddress | 16 chars | nextString(7) max=6 + "@" + nextString(5) max=4 + ".com" = 6+1+4+5 |
| creditCard | 19 chars | 4 groups of 4 digits with 3 spaces: "xxxx xxxx xxxx xxxx" |
| city | 13 chars | US_CITIES array max: "San Francisco" |
| state | 2 chars | US_STATES array max: "WA", "ID", etc. |
| extra | 240 bytes | avgPersonByteSize=200, max=200×1.2=240 |

---

## Auction Model String Fields

| Field | Maximum Size | Source |
|-------|-------------|--------|
| itemName | 19 chars | nextString(20) → max=20-1=19 |
| description | 99 chars | nextString(100) → max=100-1=99 |
| extra | 600 bytes | avgAuctionByteSize=500, max=500×1.2=600 |

---

## Bid Model String Fields

| Field | Maximum Size | Source |
|-------|-------------|--------|
| channel | 13 chars | Non-hot: "channel-9999" (CHANNELS_NUMBER=10,000), Hot: max 8 chars ("Facebook") |
| url | ~88 chars | Base URL + path segments (4 chars each × 3) + query params |
| extra | 120 bytes | avgBidByteSize=100, max=100×1.2=120 |

### URL Breakdown
- Base: `"https://www.nexmark.com/"` (22 chars)
- Path segments: nextString(5, '_') × 3 → max 4 chars each = 12 chars
- Path: `/item.htm?query=1` (17 chars)
- Optional: `&channel_id=` + up to 10 digits ≈ 13 chars
- **Total max**: ~22 + 3 + 12 + 17 + 13 + 21 ≈ **88 chars**

---

## Configuration Reference

All average byte sizes are configurable via `NexmarkConfiguration`:
- `configuration.avgPersonByteSize` (default: 200)
- `configuration.avgAuctionByteSize` (default: 500)
- `configuration.avgBidByteSize` (default: 100)

These can be modified to cap the maximum sizes for the `extra` fields.
