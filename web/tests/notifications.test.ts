import assert from "node:assert/strict";
import test from "node:test";
import {
  addNotification,
  markNotificationsRead,
  notificationKindForMessage,
  unreadNotificationCount,
} from "../src/notifications.ts";

test("notifications are newest-first, unread, and retain action details", () => {
  const notifications = addNotification(
    [],
    "Moved 2 damaged files.",
    "success",
    1000,
    false,
    ["a.jpg → Trash/Damaged/a.jpg"],
  );

  assert.equal(notifications[0].message, "Moved 2 damaged files.");
  assert.equal(notifications[0].read, false);
  assert.deepEqual(notifications[0].details, ["a.jpg → Trash/Damaged/a.jpg"]);
  assert.equal(unreadNotificationCount(notifications), 1);
});

test("identical polling notifications are deduplicated for the recent window", () => {
  const first = addNotification([], "Source refresh failed.", "error", 1000, false);
  const duplicate = addNotification(
    first,
    "Source refresh failed.",
    "error",
    2000,
    false,
  );

  assert.equal(duplicate, first);
  assert.equal(duplicate.length, 1);
  assert.equal(unreadNotificationCount(duplicate), 1);
});

test("notification deduplication expires so a later repeat is visible", () => {
  const first = addNotification([], "Source refresh failed.", "error", 1000, true);
  const repeated = addNotification(
    first,
    "Source refresh failed.",
    "error",
    62_000,
    false,
  );

  assert.equal(repeated.length, 2);
  assert.equal(repeated[0].read, false);
});

test("opening the notification center marks every entry read", () => {
  const notifications = addNotification(
    addNotification([], "Scan queued.", "info", 1000, false),
    "A request failed.",
    "error",
    2000,
    false,
  );

  const read = markNotificationsRead(notifications);
  assert.equal(unreadNotificationCount(read), 0);
  assert.ok(read.every((notification) => notification.read));
  assert.equal(markNotificationsRead(read), read);
});

test("notification list is capped at 100 entries", () => {
  let notifications = [];
  for (let index = 0; index < 105; index += 1) {
    notifications = addNotification(
      notifications,
      `Notification ${index}`,
      "info",
      index * 1000,
      false,
    );
  }

  assert.equal(notifications.length, 100);
  assert.equal(notifications[0].message, "Notification 104");
  assert.equal(notifications.at(-1)?.message, "Notification 5");
});

test("notice text is classified for presentation", () => {
  assert.equal(notificationKindForMessage("Could not load Inbox."), "error");
  assert.equal(notificationKindForMessage("2 files were not moved."), "warning");
  assert.equal(notificationKindForMessage("Scan queued."), "info");
});
