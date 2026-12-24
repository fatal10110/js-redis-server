/** The jemalloc size class of an allocation: four per power of two. */
export function allocated(bytes: number): number {
  const step = bytes <= 64 ? 8 : 2 ** (Math.ceil(Math.log2(bytes)) - 3)
  return Math.ceil(bytes / step) * step
}
