const syncPeerOriginKey = "photo-master.sync-peer-origin";

type SyncPreferenceStorage = Pick<Storage, "getItem" | "setItem" | "removeItem">;

export function readSyncPeerOrigin(storage: SyncPreferenceStorage): string {
  return storage.getItem(syncPeerOriginKey) ?? "";
}

export function writeSyncPeerOrigin(
  origin: string,
  storage: SyncPreferenceStorage,
): void {
  const value = origin.trim();
  if (value) {
    storage.setItem(syncPeerOriginKey, value);
  } else {
    storage.removeItem(syncPeerOriginKey);
  }
}
