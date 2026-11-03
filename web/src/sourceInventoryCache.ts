import type { SourcePhotoFilters } from "./sourceFolders";

export class SourceInventoryCache<T> {
  private readonly entries = new Map<string, T>();
  private readonly capacity: number;

  constructor(capacity: number) {
    if (!Number.isInteger(capacity) || capacity < 1) {
      throw new RangeError("Source inventory cache capacity must be a positive integer.");
    }
    this.capacity = capacity;
  }

  get(key: string): T | undefined {
    const value = this.entries.get(key);
    if (value === undefined) return undefined;
    this.entries.delete(key);
    this.entries.set(key, value);
    return value;
  }

  set(key: string, value: T): void {
    this.entries.delete(key);
    this.entries.set(key, value);
    if (this.entries.size > this.capacity) {
      const oldestKey = this.entries.keys().next().value;
      if (oldestKey !== undefined) this.entries.delete(oldestKey);
    }
  }
}

export function sourceInventoryCacheKey(
  folder: string,
  offset: number,
  filters: SourcePhotoFilters,
): string {
  return JSON.stringify([folder, offset, Object.entries(filters).sort(([left], [right]) =>
    left.localeCompare(right),
  )]);
}

export function retainKnownSourceSummary<
  T extends {
    counts_known: boolean;
    counts_stale: boolean;
    counts: unknown;
    folders: unknown[];
  },
>(result: T, cached: T | undefined): T {
  if (!cached?.counts_known || result.counts_known) return result;
  return Object.assign({}, result, {
    counts: cached.counts,
    counts_known: true,
    counts_stale: true,
    folders: cached.folders,
  });
}

export function sourceInventoryPollInterval(refreshPending: boolean): number {
  return refreshPending ? 1500 : 30000;
}
