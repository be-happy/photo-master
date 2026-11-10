type Timestamped = { created_at: string };

export type ActivityScan<LibraryScan, InboxScan> =
  | { kind: "library"; scan: LibraryScan }
  | { kind: "inbox"; scan: InboxScan };

const RECENT_SCAN_LIMIT = 20;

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
