interface CryptoLike {
  randomUUID?: () => string;
  getRandomValues?: (array: Uint8Array) => Uint8Array;
}

/**
 * Returns a UUID v4 generator. Uses crypto.randomUUID or crypto.getRandomValues
 * when the runtime has them. Hermes may have neither, in which case it falls
 * back to `random`. For payments, pass `generateId: Crypto.randomUUID` from
 * expo-crypto so keys come from a secure source.
 */
export function defaultIdGenerator(random: () => number): () => string {
  const c = (globalThis as { crypto?: CryptoLike }).crypto;
  if (c?.randomUUID) {
    const randomUUID = c.randomUUID.bind(c);
    return () => randomUUID();
  }
  const fill =
    c?.getRandomValues !== undefined
      ? (bytes: Uint8Array) => {
          c.getRandomValues?.(bytes);
        }
      : (bytes: Uint8Array) => {
          for (let i = 0; i < bytes.length; i++) bytes[i] = Math.floor(random() * 256) & 0xff;
        };
  return () => {
    const b = new Uint8Array(16);
    fill(b);
    b[6] = ((b[6] ?? 0) & 0x0f) | 0x40;
    b[8] = ((b[8] ?? 0) & 0x3f) | 0x80;
    const hex = Array.from(b, (x) => x.toString(16).padStart(2, '0')).join('');
    return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`;
  };
}
