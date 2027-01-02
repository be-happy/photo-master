import assert from "node:assert/strict";
import test from "node:test";
import {
  SourceInventoryCache,
  sourceInventoryCacheKey,
} from "../src/sourceInventoryCache.ts";
import { defaultSourceStatusFilters } from "../src/sourceFolders.ts";

test("source inventory cache keys separate folder, page, and photo filters", () => {
  const first = sourceInventoryCacheKey("", 0, defaultSourceStatusFilters);
  assert.notEqual(
    sourceInventoryCacheKey("ExampleFolder", 0, defaultSourceStatusFilters),
    first,
  );
  assert.notEqual(sourceInventoryCacheKey("", 100, defaultSourceStatusFilters), first);
  assert.notEqual(
    sourceInventoryCacheKey("", 0, { ...defaultSourceStatusFilters, preview_unavailable: "missing" }),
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
