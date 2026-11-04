type PricedGrades = {
  creamQty: number; creamValue: number;
  aQty: number; aValue: number;
  bQty: number; bValue: number;
  cQty: number; cValue: number;
};

type LegacyGrades = Omit<PricedGrades, "creamQty" | "creamValue">;

export function validateFiveGrades(data: PricedGrades & { dQty: unknown }, carriedLegacy?: LegacyGrades) {
  if (typeof data.dQty !== "number") {
    throw new Error("D quantity is required. Enter 0 if there is no damage.");
  }
  for (const [grade, qty, value, priorQty, priorValue] of [
    ["Cream", data.creamQty, data.creamValue, undefined, undefined],
    ["A", data.aQty, data.aValue, carriedLegacy?.aQty, carriedLegacy?.aValue],
    ["B", data.bQty, data.bValue, carriedLegacy?.bQty, carriedLegacy?.bValue],
    ["C", data.cQty, data.cValue, carriedLegacy?.cQty, carriedLegacy?.cValue],
  ] as const) {
    // Only unchanged, database-sourced legacy fields can bypass the new rules.
    const carriedQty = priorQty !== undefined && qty === priorQty;
    const carriedValue = priorValue !== undefined && value === priorValue;
    if (!carriedQty && (!Number.isSafeInteger(qty) || qty < 0)) {
      throw new Error(`${grade} quantity must be a whole, non-negative piece count.`);
    }
    if (!carriedValue && (!Number.isSafeInteger(value) || value < 0)) {
      throw new Error(`${grade} total value must be whole, non-negative kina.`);
    }
    if (!(carriedQty && carriedValue) && (qty === 0) !== (value === 0)) {
      throw new Error(`${grade} quantity and total value must both be zero or both be positive.`);
    }
  }
  if (!Number.isSafeInteger(data.dQty) || data.dQty < 0) {
    throw new Error("D quantity must be a whole, non-negative piece count. Enter 0 if none.");
  }
}
