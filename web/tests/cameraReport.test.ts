import assert from "node:assert/strict";
import test from "node:test";
import {
  filterCameraReportBuckets,
  type CameraReportBucket,
} from "../src/cameraReport.ts";

const buckets: CameraReportBucket[] = [
  { name: "NIKON Z 6", photos: 5, bytes: 500 },
  { name: "Canon EOS", photos: 2, bytes: 200 },
  { name: "Nikon D750", photos: 3, bytes: 300 },
];

test("returns every camera bucket as a sorted flat list when the filter is empty", () => {
  const result = filterCameraReportBuckets([...buckets].reverse(), "");

  assert.deepEqual(
    result.map((bucket) => bucket.name),
    ["Canon EOS", "Nikon D750", "NIKON Z 6"],
  );
});

test("filters camera names case-insensitively and returns no unmatched buckets", () => {
  const result = filterCameraReportBuckets(buckets, " nikon ");

  assert.deepEqual(
    result.map((bucket) => bucket.name),
    ["Nikon D750", "NIKON Z 6"],
  );
  assert.deepEqual(filterCameraReportBuckets(buckets, "Leica"), []);
});
