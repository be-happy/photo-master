export type ComparisonMetadataInput = {
  capturedAt: string | null;
  cameraMake: string | null;
  cameraModel: string | null;
  lensModel: string | null;
  width: number | null;
  height: number | null;
  latitude: number | null;
  longitude: number | null;
  fileSize: string;
  path: string;
  isVideo: boolean;
  videoDuration: string | null;
  videoCodec: string | null;
};

export type ComparisonMetadataEntry = {
  label: string;
  value: string;
};

const unavailable = "Not available";

function display(value: string | number | null): string {
  return value === null || value === "" ? unavailable : String(value);
}

export function comparisonMetadataEntries(
  input: ComparisonMetadataInput,
): ComparisonMetadataEntry[] {
  const entries = [
    {
      label: "Captured",
      value: input.capturedAt
        ? new Date(input.capturedAt).toLocaleString()
        : unavailable,
    },
    { label: "Camera make", value: display(input.cameraMake) },
    { label: "Camera model", value: display(input.cameraModel) },
    { label: "Lens", value: display(input.lensModel) },
    {
      label: "Dimensions",
      value:
        input.width === null && input.height === null
          ? unavailable
          : `${display(input.width)} × ${display(input.height)}`,
    },
    {
      label: "GPS coordinates",
      value:
        input.latitude === null && input.longitude === null
          ? unavailable
          : `${display(input.latitude)}, ${display(input.longitude)}`,
    },
    { label: "File size", value: input.fileSize },
    { label: "Path", value: input.path },
  ];

  if (input.isVideo) {
    entries.push(
      { label: "Duration", value: display(input.videoDuration) },
      { label: "Video codec", value: display(input.videoCodec) },
    );
  }

  return entries;
}
