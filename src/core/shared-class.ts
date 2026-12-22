/** In the global symbol registry, so every copy of the package reads one key. */
const SHARED_CLASS_NAME = Symbol.for('js-redis-server.shared-class-name')

const isPrototypeOf = Function.prototype[Symbol.hasInstance]

/**
 * Makes `instanceof sharedClass` accept instances of the same class from
 * another copy of this package. The root and `/core` bundles each carry their
 * own copy of every class, once as ESM and once as CJS, and one process can mix
 * them: root state run by a `/core` executor throws the root's errors (#711).
 *
 * The class is recognised by `name`, kept on its prototype. A subclass answers
 * with a name of its own; one without (a consumer's) is matched by the
 * prototype chain alone, as any class is.
 */
export function shareClass(
  sharedClass: { readonly prototype: object },
  name: string,
): void {
  Object.defineProperty(sharedClass.prototype, SHARED_CLASS_NAME, {
    value: name,
  })
  Object.defineProperty(sharedClass, Symbol.hasInstance, {
    value: hasSharedInstance,
  })
}

function hasSharedInstance(
  this: { readonly prototype: object },
  value: unknown,
): boolean {
  if (isPrototypeOf.call(this, value)) return true
  if (typeof value !== 'object' || value === null) return false

  const name = ownSharedName(this.prototype)
  if (name === undefined) return false

  let prototype: object | null = Object.getPrototypeOf(value)
  while (prototype !== null) {
    if (ownSharedName(prototype) === name) return true
    prototype = Object.getPrototypeOf(prototype)
  }
  return false
}

function ownSharedName(prototype: object): unknown {
  return Object.getOwnPropertyDescriptor(prototype, SHARED_CLASS_NAME)?.value
}
