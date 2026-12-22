import { describe, expect, it, vi } from 'vitest';
import { createCoordinate } from '@fjell/core';
import { canonicalIdentity, IdentityConflictError } from '../../src/identity';
import { validateKey } from '../../src/validation/itemValidator';
import { get } from '../../src/ops/get';
import { update } from '../../src/ops/update';
import { FileProcessor } from '../../src/FileProcessor';
import { PathBuilder } from '../../src/PathBuilder';

describe('GCS draft identity safety', () => {
  const coordinate = createCoordinate(['comment', 'post']);
  const key = { kt: 'comment', pk: 0, loc: [{ kt: 'post', lk: 0 }] };
  const options: any = { mode: 'full', bucketName: 'synthetic' };
  const paths = new PathBuilder({ bucketName: 'synthetic', directoryPaths: [], useJsonExtension: true });
  const processor = new FileProcessor();
  it('normalizes legacy identity without mutating it and preserves numeric zero', () => {
    const legacy = { kt: 'comment', pk: 0, loc: [{ kt: 'post', lk: 0 }], name: 'saved' };
    expect(canonicalIdentity(legacy, { ...key, pk: '0', loc: [{ kt: 'post', lk: '0' }] })).toEqual({ ...legacy, key });
    expect(legacy).not.toHaveProperty('key');
  });
  it.each([
    { kt: 'other', pk: 0, loc: [{ kt: 'post', lk: 0 }] },
    { kt: 'comment', pk: 1, loc: [{ kt: 'post', lk: 0 }] },
    { kt: 'comment', pk: 0, loc: [{ kt: 'post', lk: 1 }] },
    { kt: 'comment', pk: 0, loc: [{ kt: 'post', lk: 0 }], key: { ...key, pk: 1 } },
  ])('rejects conflicting persisted identities', (item) => {
    expect(() => canonicalIdentity(item, key)).toThrow(IdentityConflictError);
  });
  it.each([NaN, Infinity, {}, '', 'a/b'])('rejects invalid location %s in composite key', (lk) => {
    expect(() => validateKey({ ...key, loc: [{ kt: 'post', lk }] } as any, coordinate)).toThrow();
  });
  it('rejects a mismatched location type', () => {
    expect(() => validateKey({ ...key, loc: [{ kt: 'wrong', lk: 0 }] } as any, coordinate)).toThrow();
  });
  it('reads the old object path without writing and refuses conflicting update', async () => {
    const body = { kt: 'comment', pk: 0, loc: [{ kt: 'post', lk: 0 }], name: 'old' };
    const file = { exists: vi.fn().mockResolvedValue([true]), download: vi.fn().mockResolvedValue([Buffer.from(JSON.stringify(body))]), save: vi.fn() };
    const bucket = { file: vi.fn().mockReturnValue(file) };
    const storage: any = { bucket: vi.fn().mockReturnValue(bucket) };
    const result = await get(storage, 'synthetic', key as any, paths, processor, coordinate, options);
    expect(result).toMatchObject({ ...body, key });
    expect(bucket.file).toHaveBeenCalledWith('post/0/comment/0.json');
    expect(file.save).not.toHaveBeenCalled();
    file.download.mockResolvedValue([Buffer.from(JSON.stringify({ ...body, pk: 2 }))]);
    await expect(update(storage, 'synthetic', key as any, { name: 'new' } as any, undefined, paths, processor, coordinate, options)).rejects.toThrow(IdentityConflictError);
    expect(file.save).not.toHaveBeenCalled();
  });
});
