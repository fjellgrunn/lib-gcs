export * from './GCSLibrary.js';
export * from './GCSLibraryFactory.js';
export * from './Options.js';
export * from './Operations.js';
export * from './PathBuilder.js';
export * from './FileProcessor.js';
export * from './FileOperations.js';
export type { Definition } from './Definition.js';
export { createDefinition } from './Definition.js';
export * as Contained from './contained/index.js';
export * as Primary from './primary/index.js';

// Export file types
export * from './types/Files.js';

// Re-export commonly used types from @fjell/types for convenience
export type { PriKey, ComKey, Item, Coordinate, ItemTypeArray } from '@fjell/types';
