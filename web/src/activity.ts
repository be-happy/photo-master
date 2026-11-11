type Timestamped = { created_at: string };

export type ActivityScan<LibraryScan, InboxScan> =
  | { kind: "library"; scan: LibraryScan }
  | { kind: "inbox"; scan: InboxScan };

const RECENT_SCAN_LIMIT = 20;

export type WorkerQueue = "traversal" | "processing" | "matching" | "video";

const WORKER_QUEUE_ORDER: WorkerQueue[] = [
  "traversal",
  "processing",
  "matching",
  "video",
];

export function sortWorkersByQueueOrder<T extends {
  name: string;
  queue: WorkerQueue;
}>(workers: readonly T[]): T[] {
  return [...workers].sort(
    (left, right) =>
      WORKER_QUEUE_ORDER.indexOf(left.queue) - WORKER_QUEUE_ORDER.indexOf(right.queue) ||
      left.name.localeCompare(right.name),
  );
}

export function combineActivityScans<
  LibraryScan extends Timestamped,
  InboxScan extends Timestamped,
>(
  libraryScans: readonly LibraryScan[],
  inboxScans: readonly InboxScan[],
): ActivityScan<LibraryScan, InboxScan>[] {
  return [
    ...libraryScans.map((scan) => ({ kind: "library" as const, scan })),
    ...inboxScans.map((scan) => ({ kind: "inbox" as const, scan })),
  ].sort(
    (left, right) =>
      Date.parse(right.scan.created_at) - Date.parse(left.scan.created_at),
  ).slice(0, RECENT_SCAN_LIMIT);
}
