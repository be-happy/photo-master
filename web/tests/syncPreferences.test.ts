import assert from "node:assert/strict";
import test from "node:test";
import {
  readSyncPeerOrigin,
  readSyncToken,
  writeSyncPeerOrigin,
  writeSyncToken,
} from "../src/syncPreferences.ts";

function memoryStorage(): {
  storage: Pick<Storage, "getItem" | "setItem" | "removeItem">;
  values: Map<string, string>;
} {
  const values = new Map<string, string>();
  return {
    values,
    storage: {
      getItem: (key) => values.get(key) ?? null,
      setItem: (key, value) => values.set(key, value),
      removeItem: (key) => values.delete(key),
    },
  };
}

test("remembers a trimmed peer origin", () => {
  const { storage, values } = memoryStorage();

  writeSyncPeerOrigin("  https://photos.example.net  ", storage);

  assert.equal(readSyncPeerOrigin(storage), "https://photos.example.net");
  assert.equal(values.size, 1);
  assert.equal([...values.values()][0], "https://photos.example.net");
});

test("clears the remembered peer origin when it is emptied", () => {
  const { storage, values } = memoryStorage();
  writeSyncPeerOrigin("https://photos.example.net", storage);

  writeSyncPeerOrigin("   ", storage);

  assert.equal(readSyncPeerOrigin(storage), "");
  assert.equal(values.size, 0);
});

test("remembers and clears the sync token", () => {
  const { storage, values } = memoryStorage();

  writeSyncToken("generated-token", storage);

  assert.equal(readSyncToken(storage), "generated-token");
  assert.equal(values.size, 1);

  writeSyncToken("", storage);

  assert.equal(readSyncToken(storage), "");
  assert.equal(values.size, 0);
});
