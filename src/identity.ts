
export class IdentityConflictError extends Error {
  constructor() { super('Item identity conflicts with its GCS object key'); }
}

type Key = { kt: string; pk: string | number; loc?: Array<{ kt: string; lk: string | number }> };

// Object names stringify identifiers. Accept only the exact string representation,
// and retain the type persisted in the object rather than coercing it on read.
function sameIdentifier(a: unknown, b: unknown): boolean {
  return a === b || (typeof a === 'number' && Number.isFinite(a) && typeof b === 'string' && String(a) === b) ||
    (typeof b === 'number' && Number.isFinite(b) && typeof a === 'string' && String(b) === a);
}
function sameLocations(a: Key['loc'], b: Key['loc']): boolean {
  if (a === undefined || b === undefined) return a === b;
  return Array.isArray(a) && Array.isArray(b) && a.length === b.length &&
    a.every((loc, i) => !!loc && !!b[i] && loc.kt === b[i].kt && sameIdentifier(loc.lk, b[i].lk));
}
function sameKey(a: Key, b: Key): boolean {
  return !!a && a.kt === b.kt && sameIdentifier(a.pk, b.pk) && sameLocations(a.loc, b.loc);
}

export function canonicalIdentity<T>(item: T, pathKey: Key): T {
  const value = item as any;
  if (!value || typeof value !== 'object') throw new IdentityConflictError();
  const stored: Key = value.key ?? {
    kt: value.kt ?? pathKey.kt,
    pk: value.pk ?? pathKey.pk,
    ...(value.loc !== undefined ? { loc: value.loc } : pathKey.loc !== undefined ? { loc: pathKey.loc } : {})
  };
  if (!sameKey(stored, pathKey) ||
      (value.kt !== undefined && value.kt !== stored.kt) ||
      (value.pk !== undefined && !sameIdentifier(value.pk, stored.pk)) ||
      (value.loc !== undefined && !sameLocations(value.loc, stored.loc))) throw new IdentityConflictError();
  return { ...value, key: stored, kt: stored.kt, pk: stored.pk,
    ...(stored.loc !== undefined ? { loc: stored.loc } : {}) };
}

export function assertUpdateIdentity(item: unknown, key: Key): void {
  const value = item as any;
  if (value?.key !== undefined && !sameKey(value.key, key)) throw new IdentityConflictError();
  if (value?.loc !== undefined && !sameLocations(value.loc, key.loc)) throw new IdentityConflictError();
}
