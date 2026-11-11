import assert from "node:assert/strict";
import test from "node:test";
import {
  combineActivityScans,
  sortWorkersByQueueOrder,
} from "../src/activity.ts";

test("combineActivityScans orders Library and Inbox scans newest first", () => {
  const recent = { id: "inbox-2", created_at: "2026-03-03T00:00:00Z" };
  const combined = combineActivityScans(
    [
      { id: "library-1", created_at: "2026-03-01T00:00:00Z" },
      { id: "library-2", created_at: "2026-03-02T00:00:00Z" },
    ],
    [
      { id: "inbox-1", created_at: "2026-03-01T12:00:00Z" },
      recent,
    ],
  );

  assert.deepEqual(
    combined.map(({ kind, scan }) => `${kind}:${scan.id}`),
    ["inbox:inbox-2", "library:library-2", "inbox:inbox-1", "library:library-1"],
  );
});

test("combineActivityScans keeps only the twenty most recent scans", () => {
  const libraryScans = Array.from({ length: 15 }, (_, index) => ({
    id: `library-${index}`,
    created_at: new Date(Date.UTC(2026, 0, index + 1)).toISOString(),
  }));
  const inboxScans = Array.from({ length: 15 }, (_, index) => ({
    id: `inbox-${index}`,
    created_at: new Date(Date.UTC(2026, 0, index + 16)).toISOString(),
  }));

  const combined = combineActivityScans(libraryScans, inboxScans);

  assert.equal(combined.length, 20);
  assert.equal(combined[0].scan.id, "inbox-14");
  assert.equal(combined.at(-1)?.scan.id, "library-10");
});

test("sortWorkersByQueueOrder matches the Queue status order", () => {
  const sorted = sortWorkersByQueueOrder([
    { name: "video-worker", queue: "video" },
    { name: "matching-worker", queue: "matching" },
    { name: "processing-worker-b", queue: "processing" },
    { name: "traversal-worker", queue: "traversal" },
    { name: "processing-worker-a", queue: "processing" },
  ]);

  assert.deepEqual(
    sorted.map((worker) => `${worker.queue}:${worker.name}`),
    [
      "traversal:traversal-worker",
      "processing:processing-worker-a",
      "processing:processing-worker-b",
      "matching:matching-worker",
      "video:video-worker",
    ],
  );
});
