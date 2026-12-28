type RandomByteSource = (bytes: Uint8Array) => Uint8Array;

function webCryptoRandomBytes(bytes: Uint8Array): Uint8Array {
  const cryptoProvider = globalThis.crypto;
  if (!cryptoProvider || typeof cryptoProvider.getRandomValues !== "function") {
    throw new Error("Secure token generation requires Web Crypto.");
  }
  return cryptoProvider.getRandomValues(bytes);
}

export function generateSyncToken(
  getRandomValues: RandomByteSource = webCryptoRandomBytes,
): string {
  const bytes = getRandomValues(new Uint8Array(32));
  if (bytes.length !== 32) {
    throw new Error("Secure token generation must return 32 random bytes.");
  }
  return Array.from(bytes, (byte) => byte.toString(16).padStart(2, "0")).join("");
}
