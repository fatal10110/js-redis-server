export const HLL_BITS = 14
/** Registers of a dense HyperLogLog, stored one byte each. */
export const HLL_REGISTERS = 1 << HLL_BITS

/** Whether a string value is a HyperLogLog, as PFADD stores one. */
export function isHyperLogLogValue(value: Buffer): boolean {
  return value.length === HLL_REGISTERS
}
