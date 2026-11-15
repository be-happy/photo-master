import assert from "node:assert/strict";
import test from "node:test";
import { updateInboxItem } from "../src/inboxRetry.ts";

test("updating a queued possible-match retry preserves its suggestions", () => {
  const items = [
    {
      id: "retry",
      status: "possible_match",
      error: "old error",
      thumbnail: "/thumbnail/retry",
      visual_matches: [{ photo_id: "suggestion" }],
    },
    { id: "other", status: "unmatched", error: null },
  ];

  const updatedItems = updateInboxItem(items, "retry", (item) => ({
    ...item,
    status: "matching",
    error: null,
  }));

  assert.equal(updatedItems.length, items.length);
  assert.deepEqual(updatedItems, [
    {
      id: "retry",
      status: "matching",
      error: null,
      thumbnail: "/thumbnail/retry",
      visual_matches: [{ photo_id: "suggestion" }],
    },
    { id: "other", status: "unmatched", error: null },
  ]);
  assert.deepEqual(items[0], {
    id: "retry",
    status: "possible_match",
    error: "old error",
    thumbnail: "/thumbnail/retry",
    visual_matches: [{ photo_id: "suggestion" }],
  });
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
