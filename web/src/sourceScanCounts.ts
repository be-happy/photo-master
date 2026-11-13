export type SourceFolderScan = {
  id: string;
  status: string;
  scope_path: string | null;
};

export function takeCompletedFolderScanCountScopes(
  scans: SourceFolderScan[],
  pendingScanIds: Set<string>,
): string[] {
  const folders = new Set<string>();
  for (const scan of scans) {
    if (!pendingScanIds.has(scan.id)) continue;
    if (scan.status === "failed" || scan.status === "partial") {
      pendingScanIds.delete(scan.id);
    } else if (scan.status === "completed") {
      pendingScanIds.delete(scan.id);
      folders.add(scan.scope_path?.split("/", 1)[0] ?? "");
    }
  }
  return [...folders];
}
