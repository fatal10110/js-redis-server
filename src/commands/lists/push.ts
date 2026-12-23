import { defineCommand } from '../../core/command-definition'
import { t } from '../../core/command-schema'
import { integer } from '../helpers'
import { listEncodingRules } from './helpers'

export const lpushCommand = defineCommand({
  name: 'lpush',
  schema: t.object({
    key: t.key(),
    values: t.variadic(t.bulk(), { min: 1 }),
  }),
  flags: ['write', 'denyoom', 'fast'],
  keys: args => [args.key],
  execute: (args, ctx) => {
    const rules = listEncodingRules(ctx.server)
    const len = ctx.db.updateList(args.key, list =>
      list.pushLeft(args.values, rules),
    )
    return integer(len)
  },
})

export const rpushCommand = defineCommand({
  name: 'rpush',
  schema: t.object({
    key: t.key(),
    values: t.variadic(t.bulk(), { min: 1 }),
  }),
  flags: ['write', 'denyoom', 'fast'],
  keys: args => [args.key],
  execute: (args, ctx) => {
    const rules = listEncodingRules(ctx.server)
    const len = ctx.db.updateList(args.key, list =>
      list.pushRight(args.values, rules),
    )
    return integer(len)
  },
})

export const lpushxCommand = defineCommand({
  name: 'lpushx',
  notifyEvent: 'lpush',
  schema: t.object({
    key: t.key(),
    values: t.variadic(t.bulk(), { min: 1 }),
  }),
  flags: ['write', 'denyoom', 'fast'],
  keys: args => [args.key],
  execute: (args, ctx) => {
    const list = ctx.db.readList(args.key)
    if (!list) return integer(0)

    const rules = listEncodingRules(ctx.server)
    const len = ctx.db.updateList(args.key, list =>
      list.pushLeft(args.values, rules),
    )
    return integer(len)
  },
})

export const rpushxCommand = defineCommand({
  name: 'rpushx',
  notifyEvent: 'rpush',
  schema: t.object({
    key: t.key(),
    values: t.variadic(t.bulk(), { min: 1 }),
  }),
  flags: ['write', 'denyoom', 'fast'],
  keys: args => [args.key],
  execute: (args, ctx) => {
    const list = ctx.db.readList(args.key)
    if (!list) return integer(0)

    const rules = listEncodingRules(ctx.server)
    const len = ctx.db.updateList(args.key, list =>
      list.pushRight(args.values, rules),
    )
    return integer(len)
  },
})
