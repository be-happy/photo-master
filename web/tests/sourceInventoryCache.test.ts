import assert from "node:assert/strict";
import test from "node:test";
import {
  retainKnownSourceSummary,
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

test("source refresh retains known folder summaries while a new summary is pending", () => {
  const cached = {
    counts_known: true,
    counts_stale: false,
    counts: { cataloged_photos: 12 },
    folders: [{ relative_path: "Family", counts_known: true }],
    files: [{ relative_path: "new.jpg" }],
    refresh_pending: false,
  };
  const result = {
    ...cached,
    counts_known: false,
    counts_stale: false,
    counts: { cataloged_photos: 0 },
    folders: [],
    files: [],
    refresh_pending: true,
  };

  assert.deepEqual(retainKnownSourceSummary(result, cached), {
    ...result,
    counts_known: true,
    counts_stale: true,
    counts: cached.counts,
    folders: cached.folders,
  });
});

test("source refresh accepts a newly computed known summary", () => {
  const result = {
    counts_known: true,
    counts_stale: false,
    counts: { cataloged_photos: 20 },
    folders: [{ relative_path: "Family", counts_known: true }],
  };
  const cached = {
    ...result,
    counts: { cataloged_photos: 12 },
  };

  assert.equal(retainKnownSourceSummary(result, cached), result);
});

test("source inventory polls quickly only while a summary refresh is pending", () => {
  assert.equal(sourceInventoryPollInterval(true), 1500);
  assert.equal(sourceInventoryPollInterval(false), 30000);
});
