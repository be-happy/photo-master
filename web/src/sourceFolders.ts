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
export type SourceFolderFilterState = "all" | "none" | "present" | "missing";
export type SourceFolderStatus = Exclude<SourceFolderFilterState, "all"> | "unknown";
export type SourcePhotoFilterState = Exclude<SourceFolderFilterState, "none">;

export type SourceFolderStatusCounts = Record<SourceFolderMetric, number> & {
  cataloged_photos: number;
};

export type SourceFolderStatusRecord = {
  counts: SourceFolderStatusCounts;
  counts_known: boolean;
};

export type SourceFolderFilters = Record<
  SourceFolderMetric,
  SourceFolderFilterState
>;
export type SourcePhotoFilters = Record<SourceFolderMetric, SourcePhotoFilterState>;

export const defaultSourceFolderFilters: SourceFolderFilters = {
  processing_incomplete: "all",
  preview_unavailable: "all",
  exact_fingerprint_missing: "all",
  visual_fingerprint_missing: "all",
};

export const defaultSourcePhotoFilters: SourcePhotoFilters = {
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
  filters: SourceFolderFilters,
): T[] {
  return folders.filter((folder) => {
    if (!folder.counts_known) return true;
    return sourceFolderMetricDefinitions.every(({ key }) => {
      const selected = filters[key];
      return selected === "all" || sourceFolderStatus(folder, key) === selected;
    });
  });
}
