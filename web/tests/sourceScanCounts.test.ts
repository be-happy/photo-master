import assert from "node:assert/strict";
import test from "node:test";
import { takeCompletedFolderScanCountScopes } from "../src/sourceScanCounts.ts";

test("count refresh scope is consumed only after a tracked folder scan completes", () => {
  const pending = new Set([
    "root",
    "top-level",
    "nested",
    "queued",
    "scanning",
    "partial",
    "failed",
  ]);
  const folders = takeCompletedFolderScanCountScopes(
    [
      { id: "root", status: "completed", scope_path: null },
      { id: "top-level", status: "completed", scope_path: "Family" },
      { id: "nested", status: "completed", scope_path: "Family/2011" },
      { id: "queued", status: "queued", scope_path: "queued" },
      { id: "scanning", status: "scanning", scope_path: "scanning" },
      { id: "partial", status: "partial", scope_path: "partial" },
      { id: "failed", status: "failed", scope_path: "failed" },
      { id: "not-requested", status: "completed", scope_path: "not-requested" },
    ],
    pending,
  );

  assert.deepEqual(folders, ["", "Family", "Family/2011"]);
  assert.deepEqual([...pending], ["queued", "scanning"]);
});

test("completed folder scan count refreshes are one-shot", () => {
  const pending = new Set(["scan"]);
  const completedScan = [{ id: "scan", status: "completed", scope_path: "Family" }];

  assert.deepEqual(takeCompletedFolderScanCountScopes(completedScan, pending), ["Family"]);
  assert.deepEqual(takeCompletedFolderScanCountScopes(completedScan, pending), []);
});
