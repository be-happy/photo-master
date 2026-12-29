const syncPeerOriginKey = "photo-master.sync-peer-origin";
const syncTokenKey = "photo-master.sync-token";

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

export function readSyncToken(storage: SyncPreferenceStorage): string {
  return storage.getItem(syncTokenKey) ?? "";
}

export function writeSyncToken(
  token: string,
  storage: SyncPreferenceStorage,
): void {
  if (token) {
    storage.setItem(syncTokenKey, token);
  } else {
    storage.removeItem(syncTokenKey);
  }
}
