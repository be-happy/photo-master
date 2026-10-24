export type CameraReportBucket = {
  name: string;
  photos: number;
  bytes: number;
};

export type CameraReportNode =
  | {
      kind: "camera";
      key: string;
      bucket: CameraReportBucket;
    }
  | {
      kind: "group";
      key: string;
      prefix: string;
      cameras: number;
      photos: number;
      bytes: number;
      children: CameraReportNode[];
    };

type CameraPrefixNode = {
  prefix: string;
  children: Map<string, CameraPrefixNode>;
  buckets: CameraReportBucket[];
  cameras: number;
  photos: number;
  bytes: number;
};

const GROUP_THRESHOLD = 5;
const alphabetical = (left: string, right: string) =>
  left.localeCompare(right, undefined, { numeric: true, sensitivity: "base" });

function collectBuckets(node: CameraPrefixNode): CameraReportBucket[] {
  return [
    ...node.buckets,
    ...[...node.children.values()].flatMap(collectBuckets),
  ];
}

function summarize(node: CameraPrefixNode): void {
  node.cameras = node.buckets.length;
  node.photos = node.buckets.reduce((total, bucket) => total + bucket.photos, 0);
  node.bytes = node.buckets.reduce((total, bucket) => total + bucket.bytes, 0);
  for (const child of node.children.values()) {
    summarize(child);
    node.cameras += child.cameras;
    node.photos += child.photos;
    node.bytes += child.bytes;
  }
}

function cameraNode(bucket: CameraReportBucket): CameraReportNode {
  return { kind: "camera", key: bucket.name, bucket };
}

function cameraLeaves(node: CameraPrefixNode): CameraReportNode[] {
  return collectBuckets(node)
    .sort((left, right) => alphabetical(left.name, right.name))
    .map(cameraNode);
}

function sortEntries(entries: CameraReportNode[]): CameraReportNode[] {
  return entries.sort((left, right) =>
    alphabetical(
      left.kind === "group" ? left.prefix : left.bucket.name,
      right.kind === "group" ? right.prefix : right.bucket.name,
    ),
  );
}

function groupChildren(node: CameraPrefixNode): CameraReportNode[] {
  const entries = node.buckets.map(cameraNode);
  for (const child of node.children.values()) {
    if (child.cameras > GROUP_THRESHOLD) {
      entries.push(createGroup(child));
    } else {
      entries.push(...cameraLeaves(child));
    }
  }
  return sortEntries(entries);
}

function createGroup(node: CameraPrefixNode): CameraReportNode {
  return {
    kind: "group",
    key: node.prefix,
    prefix: node.prefix,
    cameras: node.cameras,
    photos: node.photos,
    bytes: node.bytes,
    children: groupChildren(node),
  };
}

export function buildCameraReportTree(
  buckets: CameraReportBucket[],
): CameraReportNode[] {
  const root: CameraPrefixNode = {
    prefix: "",
    children: new Map(),
    buckets: [],
    cameras: 0,
    photos: 0,
    bytes: 0,
  };

  for (const bucket of [...buckets].sort((left, right) => alphabetical(left.name, right.name))) {
    const words = bucket.name.trim().split(/\s+/).filter(Boolean);
    let node = root;
    for (const word of words) {
      const key = word.toLowerCase();
      let child = node.children.get(key);
      if (!child) {
        child = {
          prefix: node.prefix ? `${node.prefix} ${word}` : word,
          children: new Map(),
          buckets: [],
          cameras: 0,
          photos: 0,
          bytes: 0,
        };
        node.children.set(key, child);
      }
      node = child;
    }
    node.buckets.push(bucket);
  }
  summarize(root);

  const entries: CameraReportNode[] = root.buckets.map(cameraNode);
  for (const child of root.children.values()) {
    if (child.cameras > GROUP_THRESHOLD) {
      entries.push(createGroup(child));
    } else {
      entries.push(...cameraLeaves(child));
    }
  }
  return sortEntries(entries);
}
