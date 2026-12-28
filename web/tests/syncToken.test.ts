import assert from "node:assert/strict";
import test from "node:test";
import { generateSyncToken } from "../src/syncToken.ts";

test("generates a 256-bit lowercase hex token from secure random bytes", () => {
  const token = generateSyncToken((bytes) => {
    assert.equal(bytes.length, 32);
    for (let index = 0; index < bytes.length; index += 1) {
      bytes[index] = index;
    }
    return bytes;
  });

  assert.equal(
    token,
    "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f",
  );
});

test("uses Web Crypto to generate a 64-character token", () => {
  const token = generateSyncToken();

  assert.match(token, /^[0-9a-f]{64}$/);
});

test("rejects a random source that returns the wrong number of bytes", () => {
  assert.throws(
    () => generateSyncToken(() => new Uint8Array(31)),
    /32 random bytes/,
  );
});
