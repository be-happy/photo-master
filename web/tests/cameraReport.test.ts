import assert from "node:assert/strict";
import test from "node:test";
import {
  buildCameraReportTree,
  type CameraReportBucket,
} from "../src/cameraReport.ts";

function bucketsForModels(count: number): CameraReportBucket[] {
  return Array.from({ length: count }, (_, index) => ({
    name: `Maker Model ${index + 1}`,
    photos: index + 1,
    bytes: (index + 1) * 100,
  }));
}

test("leaves five matching camera buckets ungrouped", () => {
  const buckets = bucketsForModels(5).reverse();
  const tree = buildCameraReportTree(buckets);

  assert.equal(tree.length, 5);
  assert.ok(tree.every((entry) => entry.kind === "camera"));
  assert.deepEqual(
    tree.map((entry) => entry.kind === "camera" ? entry.bucket.name : ""),
    [...buckets]
      .sort((left, right) => left.name.localeCompare(right.name, undefined, {
        numeric: true,
        sensitivity: "base",
      }))
      .map((bucket) => bucket.name),
  );
});

test("recursively groups six matching camera buckets with aggregate totals", () => {
  const buckets = bucketsForModels(6);
  const tree = buildCameraReportTree(buckets);

  assert.equal(tree.length, 1);
  const makerGroup = tree[0];
  assert.equal(makerGroup.kind, "group");
  if (makerGroup.kind !== "group") return;
  assert.equal(makerGroup.prefix, "Maker");
  assert.equal(makerGroup.cameras, 6);
  assert.equal(makerGroup.photos, 21);
  assert.equal(makerGroup.bytes, 2100);
  assert.equal(makerGroup.children.length, 1);

  const modelGroup = makerGroup.children[0];
  assert.equal(modelGroup.kind, "group");
  if (modelGroup.kind !== "group") return;
  assert.equal(modelGroup.prefix, "Maker Model");
  assert.equal(modelGroup.cameras, 6);
  assert.equal(modelGroup.photos, 21);
  assert.equal(modelGroup.bytes, 2100);
  assert.deepEqual(
    modelGroup.children.map((entry) => (
      entry.kind === "camera" ? entry.bucket.name : ""
    )),
    buckets.map((bucket) => bucket.name),
  );
  assert.ok(modelGroup.children.every((entry) => (
    entry.kind === "camera" && buckets.includes(entry.bucket)
  )));
});
