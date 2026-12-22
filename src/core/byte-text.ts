/**
 * Reply text built from raw bytes: a string when UTF-8 carries it unchanged,
 * otherwise the bytes themselves. Keeps the common case the plain string value
 * callers compare against, and never loses a byte to U+FFFD.
 */
export function textOrBytes(bytes: Buffer): string | Buffer {
  const text = bytes.toString()
  return Buffer.from(text).equals(bytes) ? text : bytes
}
