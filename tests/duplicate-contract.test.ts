import { describe, expect, it } from 'vitest';
import { DuplicateError } from '@fjell/core';
import { createPrimaryGCSLibrary } from '../src/primary/GCSLibrary';
import { createContainedGCSLibrary } from '../src/contained/GCSLibrary';

const failingStorage = (failure: unknown) => ({
  bucket: () => ({ file: () => ({ save: async () => { throw failure; } }) })
});

describe('conditional create duplicate contract', () => {
  it.each([
    ['primary', { kt: 'person', pk: 0 }, false],
    ['contained', { kt: 'member', pk: 0, loc: [{ kt: 'team', lk: 0 }] }, true],
  ] as const)('surfaces a shared Core DuplicateError for %s SDK 412', async (_name, key, contained) => {
    const storage = failingStorage(Object.assign(new Error('precondition failed'), { code: 412 }));
    const lib = contained
      ? createContainedGCSLibrary('member', 'team', ['member', 'team'], 'test', storage as any)
      : createPrimaryGCSLibrary('person', 'person', 'test', storage as any);
    let failure: any;
    try {
      await lib.operations.create({} as any, { key } as any);
    } catch (error) {
      failure = error;
    }
    expect(failure).toBeInstanceOf(DuplicateError);
    expect(failure.errorInfo.context.key.primary).toBe(0);
  });

  it('does not translate unrelated 412 from a hook', async () => {
    const failure = Object.assign(new Error('hook 412'), { code: 412 });
    const lib = createPrimaryGCSLibrary('person', 'person', 'test', failingStorage(new Error('unused')) as any,
      { hooks: { preCreate: async () => { throw failure; } } } as any);
    await expect(lib.operations.create({} as any, { key: { kt: 'person', pk: 0 } })).rejects.not.toBeInstanceOf(DuplicateError);
  });

  it('does not translate other SDK failures', async () => {
    const failure = Object.assign(new Error('unavailable'), { code: 503 });
    const lib = createPrimaryGCSLibrary('person', 'person', 'test', failingStorage(failure) as any);
    let caught: any;
    try { await lib.operations.create({} as any, { key: { kt: 'person', pk: 0 } }); } catch (error) { caught = error; }
    expect(caught).not.toBeInstanceOf(DuplicateError);
    expect(caught.cause).toBe(failure);
  });

  it('does not translate a 412 outside conditional save', async () => {
    const failure = Object.assign(new Error('bucket failure'), { code: 412 });
    const lib = createPrimaryGCSLibrary('person', 'person', 'test', { bucket: () => { throw failure; } } as any);
    let caught: any;
    try { await lib.operations.create({} as any, { key: { kt: 'person', pk: 0 } }); } catch (error) { caught = error; }
    expect(caught).not.toBeInstanceOf(DuplicateError);
    expect(caught.cause).toBe(failure);
  });

  it('keeps validation errors separate from adapter duplicates', async () => {
    const lib = createPrimaryGCSLibrary('person', 'person', 'test', failingStorage({ code: 412 }) as any,
      { validators: { onCreate: async () => { throw Object.assign(new Error('validator'), { code: 412 }); } } } as any);
    await expect(lib.operations.create({} as any, { key: { kt: 'person', pk: 0 } })).rejects.not.toBeInstanceOf(DuplicateError);
  });

  it('isolates simultaneous create invocations', async () => {
    const conflict = createPrimaryGCSLibrary('person', 'person', 'test', failingStorage({ code: 412 }) as any);
    const other = createPrimaryGCSLibrary('person', 'person', 'test', failingStorage({ code: 503 }) as any);
    const results = await Promise.allSettled([
      conflict.operations.create({} as any, { key: { kt: 'person', pk: 0 } }),
      other.operations.create({} as any, { key: { kt: 'person', pk: 1 } }),
    ]);
    expect(results[0].status).toBe('rejected');
    expect((results[0] as PromiseRejectedResult).reason).toBeInstanceOf(DuplicateError);
    expect(results[1].status).toBe('rejected');
    expect((results[1] as PromiseRejectedResult).reason).not.toBeInstanceOf(DuplicateError);
  });

  it('does not unwrap a previous duplicate rethrown in a later hook', async () => {
    let previous: any;
    const first = createPrimaryGCSLibrary('person', 'person', 'test', failingStorage({ code: 412 }) as any);
    try { await first.operations.create({} as any, { key: { kt: 'person', pk: 0 } }); } catch (error) { previous = error; }
    expect(previous).toBeInstanceOf(DuplicateError);
    const second = createPrimaryGCSLibrary('person', 'person', 'test', failingStorage(new Error('unused')) as any,
      { hooks: { preCreate: async () => { throw new Error('hook', { cause: previous }); } } } as any);
    await expect(second.operations.create({} as any, { key: { kt: 'person', pk: 0 } })).rejects.not.toBeInstanceOf(DuplicateError);
  });
});
