export type NotificationKind = "info" | "success" | "warning" | "error";

export type AppNotification = {
  id: string;
  message: string;
  kind: NotificationKind;
  created_at: number;
  read: boolean;
  details: string[];
};

const MAX_NOTIFICATIONS = 100;
const DUPLICATE_WINDOW_MS = 60_000;
let notificationSequence = 0;

export function addNotification(
  notifications: AppNotification[],
  message: string,
  kind: NotificationKind,
  now: number,
  read: boolean,
  details: string[] = [],
): AppNotification[] {
  const normalizedMessage = message.trim();
  if (!normalizedMessage) return notifications;

  const existing = notifications.find(
    (notification) =>
      notification.message === normalizedMessage
      && now - notification.created_at < DUPLICATE_WINDOW_MS,
  );
  if (existing) return notifications;

  const notification: AppNotification = {
    id: `${now}-${++notificationSequence}`,
    message: normalizedMessage,
    kind,
    created_at: now,
    read,
    details,
  };
  return [notification, ...notifications].slice(0, MAX_NOTIFICATIONS);
}

export function markNotificationsRead(
  notifications: AppNotification[],
): AppNotification[] {
  if (notifications.every((notification) => notification.read)) return notifications;
  return notifications.map((notification) => ({ ...notification, read: true }));
}

export function unreadNotificationCount(
  notifications: AppNotification[],
): number {
  return notifications.reduce(
    (count, notification) => count + Number(!notification.read),
    0,
  );
}

export function notificationKindForMessage(message: string): NotificationKind {
  if (/\b(could not|failed|failure|error|unavailable|cannot|timed out)\b/i.test(message)) {
    return "error";
  }
  if (/\b(skipped|not moved|remain in the inbox)\b/i.test(message)) {
    return "warning";
  }
  return "info";
}
