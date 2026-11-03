export const sourceFolderMetricDefinitions = [
  {
    key: "processing_incomplete",
    label: "Processing",
    icon: "processing",
  },
  {
    key: "preview_unavailable",
    label: "Preview",
    icon: "preview",
  },
  {
    key: "exact_fingerprint_missing",
    label: "Exact fingerprint",
    icon: "exact",
  },
  {
    key: "visual_fingerprint_missing",
    label: "Visual fingerprint",
    icon: "visual",
  },
] as const;

export type SourceFolderMetric =
  (typeof sourceFolderMetricDefinitions)[number]["key"];
export type SourceFilterState = "all" | "present" | "missing";
export type SourceFolderStatus =
  | Exclude<SourceFilterState, "all">
  | "none"
  | "unknown";

export type SourceFolderStatusCounts = Record<SourceFolderMetric, number> & {
  cataloged_photos: number;
};

export type SourceFolderStatusRecord = {
  counts: SourceFolderStatusCounts;
  counts_known: boolean;
};

export type SourceStatusFilters = Record<SourceFolderMetric, SourceFilterState>;

export const defaultSourceStatusFilters: SourceStatusFilters = {
  processing_incomplete: "all",
  preview_unavailable: "all",
  exact_fingerprint_missing: "all",
  visual_fingerprint_missing: "all",
};

export function sourceFolderStatus(
  folder: SourceFolderStatusRecord,
  metric: SourceFolderMetric,
): SourceFolderStatus {
  if (!folder.counts_known) return "unknown";
  if (folder.counts.cataloged_photos === 0) return "none";
  return folder.counts[metric] > 0 ? "missing" : "present";
}

export function filterSourceFolders<T extends SourceFolderStatusRecord>(
  folders: T[],
  filters: SourceStatusFilters,
): T[] {
  return folders.filter((folder) => {
    if (!folder.counts_known) return true;
    return sourceFolderMetricDefinitions.every(({ key }) => {
      const selected = filters[key];
      return selected === "all" || sourceFolderStatus(folder, key) === selected;
    });
  });
}
