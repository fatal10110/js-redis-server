/**
 * Binary search: the index of the first item `reached` holds for, or the
 * length when there is none. `items` must be sorted so that `reached` holds
 * for every item after the first one it holds for.
 */
export function firstIndexWhere<T>(
  items: readonly T[],
  reached: (item: T) => boolean,
): number {
  let low = 0
  let high = items.length
  while (low < high) {
    const middle = (low + high) >>> 1
    if (reached(items[middle])) high = middle
    else low = middle + 1
  }
  return low
}
