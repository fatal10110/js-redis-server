import { asciiLowerCase } from '../core/ascii-case'
import { shebangEnd, splitArgs } from '../core/script-shebang'
import type { Unsubscribe } from './mutation-events'

export type RedisFunctionDefinition = {
  name: string
  libraryName: string
  flags: string[]
  description: Buffer | null
}

export type RedisFunctionLibrary = {
  name: string
  /** The code as the client sent it. */
  code: Buffer
  /** The code as the Lua runtime runs it for FCALL. */
  source: Buffer
  functions: RedisFunctionDefinition[]
}

export class RedisFunctionRegistry {
  private libraries = new Map<string, RedisFunctionLibrary>()
  private readonly listeners = new Set<() => void>()

  /** Calls `listener` after every change of the libraries. */
  subscribe(listener: () => void): Unsubscribe {
    this.listeners.add(listener)
    return () => {
      this.listeners.delete(listener)
    }
  }

  /** Takes over the libraries of another registry: a replica its master's. */
  replaceAll(libraries: readonly RedisFunctionLibrary[]): void {
    this.libraries = new Map(
      libraries.map(library => [library.name, cloneLibrary(library)]),
    )
    this.changed()
  }

  load(library: RedisFunctionLibrary, replace = false): void {
    if (!replace && this.libraries.has(library.name)) {
      throw new Error(`Library '${library.name}' already exists`)
    }
    this.refuseTakenNames(library)

    this.libraries.set(library.name, cloneLibrary(library))
    this.changed()
  }

  has(name: string): boolean {
    return this.libraries.has(name)
  }

  delete(name: string): boolean {
    const deleted = this.libraries.delete(name)
    if (deleted) {
      this.changed()
    }
    return deleted
  }

  clear(): void {
    this.libraries.clear()
    this.changed()
  }

  list(): RedisFunctionLibrary[] {
    return [...this.libraries.values()].map(cloneLibrary)
  }

  /**
   * The function called `name`, in any case, and its library's source. Two
   * functions of one library may differ in case only; Redis then keeps
   * whichever its hash table yields first, here the first registered.
   */
  findFunction(
    name: string,
  ): { fn: RedisFunctionDefinition; source: Buffer } | null {
    const wanted = asciiLowerCase(name)
    for (const library of this.libraries.values()) {
      const fn = library.functions.find(
        entry => asciiLowerCase(entry.name) === wanted,
      )
      if (fn) {
        return { fn: cloneFunction(fn), source: Buffer.from(library.source) }
      }
    }

    return null
  }

  dump(): Buffer {
    return Buffer.from(
      JSON.stringify(
        this.list().map(library => ({
          code: library.code.toString('base64'),
        })),
      ),
    )
  }

  /**
   * FUNCTION RESTORE: adds every library or, when one collides, none
   * (`libraryJoin`, redis@7.0.15 functions.c:333). `replace` replaces a
   * library of the same name, not a function another library has.
   */
  restore(
    libraries: readonly RedisFunctionLibrary[],
    mode: 'append' | 'flush' | 'replace',
  ): void {
    // The payload is loaded on its own first, with FUNCTION LOAD's checks.
    const incoming = new RedisFunctionRegistry()
    for (const library of libraries) {
      incoming.load(library)
    }

    const joined = new RedisFunctionRegistry()
    if (mode !== 'flush') {
      joined.libraries = new Map(this.libraries)
    }
    for (const name of incoming.libraries.keys()) {
      if (joined.libraries.delete(name) && mode !== 'replace') {
        throw new Error(`Library ${name} already exists`)
      }
    }
    for (const library of incoming.libraries.values()) {
      joined.load(library)
    }
    this.libraries = joined.libraries
    this.changed()
  }

  private changed(): void {
    for (const listener of this.listeners) {
      listener()
    }
  }

  /** A function name is taken server-wide, in any case. */
  private refuseTakenNames(library: RedisFunctionLibrary): void {
    const taken = new Set<string>()
    for (const other of this.libraries.values()) {
      if (other.name !== library.name) {
        other.functions.forEach(fn => taken.add(asciiLowerCase(fn.name)))
      }
    }
    const duplicate = library.functions.find(fn =>
      taken.has(asciiLowerCase(fn.name)),
    )
    if (duplicate) {
      throw new Error(`Function ${duplicate.name} already exists`)
    }
  }
}

/**
 * A library's metadata line, checked as Redis's `functionExtractLibMetaData`
 * and `functionsCreateWithLibraryCtx` check it, in their order: the code must
 * open with `#!`, the line must end in a line feed that strchr() finds (a NUL
 * hides it), split like sdssplitargs, with one `name=` option (any case) and
 * no other, a valid library name and a known engine (`lua`, any case).
 * `body` is what Redis compiles: from the line feed on, so Lua's line
 * numbers count the metadata line. Checked against redis-server 7.2.1.
 */
export function parseFunctionLibraryMetadata(code: Buffer): {
  name: string
  body: Buffer
} {
  if (code[0] !== 0x23 /* # */ || code[1] !== 0x21 /* ! */) {
    throw new Error('Missing library metadata')
  }
  const end = shebangEnd(code)
  if (end === -1) {
    throw new Error('Invalid library metadata')
  }
  const parts = splitArgs(code.subarray(0, end))
  if (!parts || parts.length === 0) {
    throw new Error('Invalid library metadata')
  }

  let name: string | null = null
  for (const part of parts.slice(1)) {
    const text = part.toString()
    if (asciiLowerCase(text.slice(0, NAME_OPTION.length)) === NAME_OPTION) {
      if (name !== null) {
        throw new Error(
          'Invalid metadata value, name argument was given multiple times',
        )
      }
      name = text.slice(NAME_OPTION.length)
      continue
    }
    throw new Error(`Invalid metadata value given: ${text}`)
  }
  if (name === null) {
    throw new Error('Library name was not given')
  }
  if (!/^[A-Za-z0-9_]+$/.test(name)) {
    throw new Error(
      'Library names can only contain letters, numbers, or underscores(_) and must be at least one character long',
    )
  }
  const engine = parts[0].subarray(2).toString()
  if (asciiLowerCase(engine) !== 'lua') {
    throw new Error(`Engine '${engine}' not found`)
  }

  return { name, body: code.subarray(end) }
}

const NAME_OPTION = 'name='

/** The code of every library in a FUNCTION DUMP payload. */
export function parseFunctionDump(payload: Buffer): Buffer[] {
  let entries: unknown
  try {
    entries = JSON.parse(payload.toString())
  } catch {
    throw new Error('Invalid function payload')
  }

  if (!Array.isArray(entries) || !entries.every(entry => isDumpEntry(entry))) {
    throw new Error('Invalid function payload')
  }

  return entries.map(entry => Buffer.from(entry.code, 'base64'))
}

function isDumpEntry(entry: unknown): entry is { code: string } {
  return (
    typeof entry === 'object' &&
    entry !== null &&
    typeof (entry as { code?: unknown }).code === 'string'
  )
}

function cloneLibrary(library: RedisFunctionLibrary): RedisFunctionLibrary {
  return {
    name: library.name,
    code: Buffer.from(library.code),
    source: Buffer.from(library.source),
    functions: library.functions.map(cloneFunction),
  }
}

function cloneFunction(fn: RedisFunctionDefinition): RedisFunctionDefinition {
  return {
    ...fn,
    flags: [...fn.flags],
    description: fn.description && Buffer.from(fn.description),
  }
}
