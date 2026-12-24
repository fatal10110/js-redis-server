import type { CommandDefinition } from './command-definition'
import { asciiLowerCase } from './ascii-case'

export class CommandRegistry {
  private readonly commands = new Map<string, CommandDefinition<unknown>>()

  /**
   * Registers a definition under its name, which must be lowercase already:
   * {@link defineCommand} sees to that, a class instance declares it so. All
   * other code compares `definition.name` as it is, so a mixed-case name is
   * refused here rather than half working. A name already taken is refused too.
   *
   * The definition is stored **by reference**, never copied: it may be a class
   * instance whose `keys`/`execute` live on the prototype, and callers may key
   * side-metadata off the object itself (`weakMap.get(plan.definition)`).
   */
  register<TArgs>(definition: CommandDefinition<TArgs>): void {
    const { name } = definition
    if (name !== asciiLowerCase(name)) {
      throw new TypeError(`Command name '${name}' must be lowercase`)
    }
    if (this.commands.has(name)) {
      throw new Error(`Command '${name}' is already registered`)
    }

    this.commands.set(name, definition as CommandDefinition<unknown>)
  }

  registerAll(definitions: readonly CommandDefinition<unknown>[]): void {
    for (const definition of definitions) {
      this.register(definition)
    }
  }

  /**
   * Looks up a name as the client typed it. Folding is ASCII-only
   * ({@link asciiLowerCase}), matching real Redis: `get` finds `GET`/`Get`, but
   * a non-ASCII character never folds onto an ASCII letter (#382).
   */
  get(name: string): CommandDefinition<unknown> | undefined {
    return this.commands.get(asciiLowerCase(name))
  }

  getAll(): CommandDefinition<unknown>[] {
    return Array.from(this.commands.values())
  }
}
