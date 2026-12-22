import { AsyncLocalStorage } from 'node:async_hooks';
import { DuplicateError } from '@fjell/core';
import { CreateValidationError, HookError } from '@fjell/lib';

// Associate the SDK conflict with this invocation, never with a later hook.
const invocations = new AsyncLocalStorage<Set<DuplicateError>>();

export function conditionalCreateConflict(error: unknown, key: any): never {
  let code: unknown;
  try { code = (error as { code?: unknown })?.code; } catch { throw error; }
  if (code !== 412) throw error;
  const duplicate = new DuplicateError(`${key.kt} already exists`, key, 'object');
  if (key.pk === 0) duplicate.errorInfo.context.key = { ...key, primary: 0 };
  invocations.getStore()?.add(duplicate);
  throw duplicate;
}

export function decorateOwnedCreate<T extends { create: (...args: any[]) => Promise<any> }>(operations: T): T {
  const descriptor = Object.getOwnPropertyDescriptor(operations, 'create');
  if (!descriptor || !('value' in descriptor) || typeof descriptor.value !== 'function') return operations;
  const create = descriptor.value;
  const wrapper = function(this: unknown, ...args: any[]) {
    return invocations.run(new Set<DuplicateError>(), async () => {
      try { return await create.apply(this, args); } catch (error) {
        let current: unknown = error;
        const visited = new Set<object>();
        while (current !== null && typeof current === 'object' && !visited.has(current)) {
          visited.add(current);
          try {
            if (current instanceof HookError || current instanceof CreateValidationError) break;
            if (current instanceof DuplicateError && invocations.getStore()?.has(current)) throw current;
            current = (current as { cause?: unknown }).cause;
          } catch (candidate) {
            if (invocations.getStore()?.has(candidate as DuplicateError)) throw candidate;
            break;
          }
        }
        throw error;
      }
    });
  };
  Object.defineProperty(operations, 'create', { ...descriptor, value: wrapper });
  return operations;
}
