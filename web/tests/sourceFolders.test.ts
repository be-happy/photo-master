import assert from "node:assert/strict";
import test from "node:test";
import {
  defaultSourceStatusFilters,
  filterSourceFolders,
  sourceFolderStatus,
  type SourceFolderStatusCounts,
} from "../src/sourceFolders.ts";

function folder(
  name: string,
  counts: Partial<SourceFolderStatusCounts> = {},
  countsKnown = true,
) {
  return {
    name,
    counts_known: countsKnown,
    counts: {
      cataloged_photos: 2,
      processing_incomplete: 0,
      preview_unavailable: 0,
      exact_fingerprint_missing: 0,
      visual_fingerprint_missing: 0,
      ...counts,
    },
  };
}

test("classifies empty, present, missing, and unknown folder states", () => {
  const empty = folder("empty", { cataloged_photos: 0 });
  const complete = folder("complete");
  const incomplete = folder("incomplete", { visual_fingerprint_missing: 1 });
  const unknown = folder("unknown", {}, false);

  assert.equal(sourceFolderStatus(empty, "visual_fingerprint_missing"), "none");
  assert.equal(sourceFolderStatus(complete, "preview_unavailable"), "present");
  assert.equal(sourceFolderStatus(incomplete, "visual_fingerprint_missing"), "missing");
  assert.equal(sourceFolderStatus(unknown, "processing_incomplete"), "unknown");
});

test("combines selected folder status filters and keeps unknown folders visible", () => {
  const folders = [
    folder("healthy"),
    folder("needs-preview", { preview_unavailable: 1 }),
    folder("needs-fingerprint", { visual_fingerprint_missing: 1 }),
    folder("empty", { cataloged_photos: 0 }),
    folder("unknown", {}, false),
  ];

  assert.deepEqual(
    filterSourceFolders(folders, {
      ...defaultSourceStatusFilters,
      preview_unavailable: "missing",
      visual_fingerprint_missing: "present",
    }).map(({ name }) => name),
    ["needs-preview", "unknown"],
  );
});

test("shared status filters keep empty folders only when all metrics are unfiltered", () => {
  const folders = [
    folder("healthy"),
    folder("needs-preview", { preview_unavailable: 1 }),
    folder("empty", { cataloged_photos: 0 }),
    folder("unknown", {}, false),
  ];

  assert.deepEqual(
    filterSourceFolders(folders, defaultSourceStatusFilters).map(({ name }) => name),
    ["healthy", "needs-preview", "empty", "unknown"],
  );
  assert.deepEqual(
    filterSourceFolders(folders, {
      ...defaultSourceStatusFilters,
      preview_unavailable: "present",
    }).map(({ name }) => name),
    ["healthy", "unknown"],
  );
  assert.deepEqual(
    filterSourceFolders(folders, {
      ...defaultSourceStatusFilters,
      preview_unavailable: "missing",
    }).map(({ name }) => name),
    ["needs-preview", "unknown"],
  );
});
