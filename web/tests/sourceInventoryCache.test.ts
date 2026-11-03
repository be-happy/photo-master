import assert from "node:assert/strict";
import test from "node:test";
import {
  SourceInventoryCache,
  sourceInventoryCacheKey,
  sourceInventoryPollInterval,
} from "../src/sourceInventoryCache.ts";
import { defaultSourcePhotoFilters } from "../src/sourceFolders.ts";

test("source inventory cache keys separate folder, page, and photo filters", () => {
  const first = sourceInventoryCacheKey("", 0, defaultSourcePhotoFilters);
  assert.notEqual(sourceInventoryCacheKey("Family", 0, defaultSourcePhotoFilters), first);
  assert.notEqual(sourceInventoryCacheKey("", 100, defaultSourcePhotoFilters), first);
  assert.notEqual(
    sourceInventoryCacheKey("", 0, { ...defaultSourcePhotoFilters, preview_unavailable: "missing" }),
    first,
  );
});

test("source inventory cache refreshes recency and evicts the least recently used entry", () => {
  const cache = new SourceInventoryCache<string>(2);
  cache.set("first", "one");
  cache.set("second", "two");
  assert.equal(cache.get("first"), "one");
  cache.set("third", "three");

  assert.equal(cache.get("second"), undefined);
  assert.equal(cache.get("first"), "one");
  assert.equal(cache.get("third"), "three");
});

test("source inventory cache rejects invalid capacities", () => {
  assert.throws(() => new SourceInventoryCache<string>(0), RangeError);
});

test("source inventory polls quickly only while a summary refresh is pending", () => {
  assert.equal(sourceInventoryPollInterval(true), 1500);
  assert.equal(sourceInventoryPollInterval(false), 30000);
});
