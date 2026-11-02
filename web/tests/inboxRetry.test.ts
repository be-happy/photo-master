import assert from "node:assert/strict";
import test from "node:test";
import { updateInboxItem } from "../src/inboxRetry.ts";

test("updating a queued Inbox retry changes only the matching item", () => {
  const items = [
    { id: "retry", status: "unmatched", error: "old error" },
    { id: "other", status: "unmatched", error: null },
  ];

  assert.deepEqual(
    updateInboxItem(items, "retry", (item) => ({
      ...item,
      status: "matching",
      error: null,
    })),
    [
      { id: "retry", status: "matching", error: null },
      { id: "other", status: "unmatched", error: null },
    ],
  );
  assert.deepEqual(items[0], { id: "retry", status: "unmatched", error: "old error" });
});

test("updating an Inbox retry that is not on the current page is a no-op", () => {
  const items = [{ id: "other", status: "unmatched", error: null }];

  assert.deepEqual(
    updateInboxItem(items, "not-on-page", (item) => ({
      ...item,
      status: "matching",
    })),
    items,
  );
});
