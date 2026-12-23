/*!
 * Port of pqsort.c from Redis 7.2.4, whose notice follows.
 *
 * The following is the NetBSD libc qsort implementation modified in order to
 * support partial sorting of ranges for Redis.
 *
 * Copyright(C) 2009-2012 Salvatore Sanfilippo. All rights reserved.
 *
 * The original copyright notice follows.
 *
 * $NetBSD: qsort.c,v 1.19 2009/01/30 23:38:44 lukem Exp $
 *
 * Copyright (c) 1992, 1993
 *	The Regents of the University of California.  All rights reserved.
 *
 * Redistribution and use in source and binary forms, with or without
 * modification, are permitted provided that the following conditions
 * are met:
 * 1. Redistributions of source code must retain the above copyright
 *    notice, this list of conditions and the following disclaimer.
 * 2. Redistributions in binary form must reproduce the above copyright
 *    notice, this list of conditions and the following disclaimer in the
 *    documentation and/or other materials provided with the distribution.
 * 3. Neither the name of the University nor the names of its contributors
 *    may be used to endorse or promote products derived from this software
 *    without specific prior written permission.
 *
 * THIS SOFTWARE IS PROVIDED BY THE REGENTS AND CONTRIBUTORS ``AS IS'' AND
 * ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE
 * IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE
 * ARE DISCLAIMED.  IN NO EVENT SHALL THE REGENTS OR CONTRIBUTORS BE LIABLE
 * FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL
 * DAMAGES (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS
 * OR SERVICES; LOSS OF USE, DATA, OR PROFITS; OR BUSINESS INTERRUPTION)
 * HOWEVER CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT
 * LIABILITY, OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY
 * OUT OF THE USE OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF
 * SUCH DAMAGE.
 */

type Compare<T> = (a: T, b: T) => number

/**
 * Sort `items` in place so that the places `first`..`last` (inclusive) hold
 * what a full sort would put there; the others are left partly sorted.
 *
 * It is not stable, and that is the point: where elements tie, their order is
 * the one real servers reply with. Every comparison and swap therefore follows
 * the C code, step by step.
 */
export function pqsort<T>(
  items: T[],
  compare: Compare<T>,
  first: number,
  last: number,
): void {
  sortPart(items, 0, items.length, compare, first, last)
}

/** `_pqsort()` on the `length` items from `start`. */
function sortPart<T>(
  items: T[],
  start: number,
  length: number,
  compare: Compare<T>,
  first: number,
  last: number,
): void {
  while (true) {
    const end = start + length
    if (length < 7) {
      insertionSort(items, start, end, compare)
      return
    }

    swap(items, start, choosePivot(items, start, length, compare))

    // Items equal to the pivot gather at both ends, [start, a) and (d, end);
    // smaller ones in [a, b), larger ones in (c, d].
    let a = start + 1
    let b = a
    let c = end - 1
    let d = c
    while (true) {
      while (b <= c) {
        const order = compare(items[b], items[start])
        if (order > 0) break
        if (order === 0) swap(items, a++, b)
        b++
      }
      while (b <= c) {
        const order = compare(items[c], items[start])
        if (order < 0) break
        if (order === 0) swap(items, c, d--)
        c--
      }
      if (b > c) break
      swap(items, b++, c--)
    }

    const smaller = b - a
    const larger = d - c
    // Move the equal items from both ends to the middle.
    const left = Math.min(a - start, smaller)
    swapRuns(items, start, b - left, left)
    const right = Math.min(larger, end - d - 1)
    swapRuns(items, b, end - right, right)

    if (smaller > 1 && overlaps(start, smaller, first, last)) {
      sortPart(items, start, smaller, compare, first, last)
    }
    if (larger <= 1 || !overlaps(end - larger, larger, first, last)) return
    start = end - larger
    length = larger
  }
}

function insertionSort<T>(
  items: T[],
  start: number,
  end: number,
  compare: Compare<T>,
): void {
  for (let i = start + 1; i < end; i++) {
    for (let j = i; j > start && compare(items[j - 1], items[j]) > 0; j--) {
      swap(items, j, j - 1)
    }
  }
}

/** The middle item, a median of three, or (above 40 items) of nine. */
function choosePivot<T>(
  items: T[],
  start: number,
  length: number,
  compare: Compare<T>,
): number {
  const middle = start + Math.floor(length / 2)
  if (length === 7) return middle

  const end = start + length - 1
  if (length <= 40) return medianOf(items, start, middle, end, compare)

  const step = Math.floor(length / 8)
  return medianOf(
    items,
    medianOf(items, start, start + step, start + 2 * step, compare),
    medianOf(items, middle - step, middle, middle + step, compare),
    medianOf(items, end - 2 * step, end - step, end, compare),
    compare,
  )
}

/** `med3()` */
function medianOf<T>(
  items: T[],
  a: number,
  b: number,
  c: number,
  compare: Compare<T>,
): number {
  if (compare(items[a], items[b]) < 0) {
    if (compare(items[b], items[c]) < 0) return b
    return compare(items[a], items[c]) < 0 ? c : a
  }
  if (compare(items[b], items[c]) > 0) return b
  return compare(items[a], items[c]) < 0 ? a : c
}

function overlaps(
  start: number,
  length: number,
  first: number,
  last: number,
): boolean {
  const end = start + length - 1
  return !((first < start && last < start) || (first > end && last > end))
}

/** `vecswap()`: exchange two runs of `length` items. */
function swapRuns<T>(items: T[], a: number, b: number, length: number): void {
  for (let i = 0; i < length; i++) swap(items, a + i, b + i)
}

function swap<T>(items: T[], a: number, b: number): void {
  const item = items[a]
  items[a] = items[b]
  items[b] = item
}
