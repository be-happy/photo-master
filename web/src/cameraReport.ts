export type CameraReportBucket = {
  name: string;
  photos: number;
  bytes: number;
};

const alphabetical = (left: string, right: string) =>
  left.localeCompare(right, undefined, { numeric: true, sensitivity: "base" });

export function filterCameraReportBuckets(
  buckets: CameraReportBucket[],
  filter: string,
): CameraReportBucket[] {
  const normalizedFilter = filter.trim().toLowerCase();
  return buckets
    .filter((bucket) => bucket.name.toLowerCase().includes(normalizedFilter))
    .sort((left, right) => alphabetical(left.name, right.name));
}
