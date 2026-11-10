import assert from "node:assert/strict";
import test from "node:test";
import { comparisonMetadataEntries } from "../src/comparisonMetadata.ts";

const baseMetadata = {
  capturedAt: null,
  cameraMake: null,
  cameraModel: null,
  lensModel: null,
  width: null,
  height: null,
  latitude: null,
  longitude: null,
  fileSize: "2 MB",
  path: "folder/image.jpg",
  isVideo: false,
  videoDuration: null,
  videoCodec: null,
};

test("comparison metadata shows every photo field and marks missing values", () => {
  const entries = comparisonMetadataEntries({
    ...baseMetadata,
    cameraMake: "Camera Co",
    width: 640,
    height: 480,
    latitude: 0,
    longitude: -79.3,
  });

  assert.deepEqual(
    entries.map(({ label }) => label),
    [
      "Captured",
      "Camera make",
      "Camera model",
      "Lens",
      "Dimensions",
      "GPS coordinates",
      "File size",
      "Path",
    ],
  );
  assert.equal(entries[0].value, "Not available");
  assert.equal(entries[1].value, "Camera Co");
  assert.equal(entries[2].value, "Not available");
  assert.equal(entries[3].value, "Not available");
  assert.equal(entries[4].value, "640 × 480");
  assert.equal(entries[5].value, "0, -79.3");
});

test("video comparison adds duration and codec fields including unavailable values", () => {
  const entries = comparisonMetadataEntries({
    ...baseMetadata,
    isVideo: true,
    videoDuration: "1:23",
    videoCodec: null,
  });

  assert.deepEqual(
    entries.slice(-2),
    [
      { label: "Duration", value: "1:23" },
      { label: "Video codec", value: "Not available" },
    ],
  );
});
