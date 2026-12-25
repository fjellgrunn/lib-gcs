[![Fjell Cloud Storage · TypeScript. Object names and typed keys.](https://raw.githubusercontent.com/fjellgrunn/.github/852d51c72c2be6148576036a765d66b113c54f45/art/lib-gcs.jpg)](https://getfjell.com/lib-gcs.html?language=typescript)

[Field guide](https://getfjell.com/lib-gcs.html?language=typescript) · [Diagram](https://getfjell.com/diagrams.html?language=typescript#flow-lib-gcs) · [Connections](https://getfjell.com/architecture.html?language=typescript#part-lib-gcs) · [For agents](https://getfjell.com/agents.html)

# @fjell/lib-gcs

> Map a full key to an object name. Check that a second create preserves the first object and that each parent has its own path.

**Working with a coding agent?** This branch carries 4.4.39. For [@fjell/lib-gcs 5.0.2](https://github.com/fjellgrunn/lib-gcs/blob/abe2a6e45702563bae306a15001a239bb91e9d29/AGENTS.md), open the [contract](https://github.com/fjellgrunn/lib-gcs/blob/abe2a6e45702563bae306a15001a239bb91e9d29/FJELL_AGENT.json) and the [tested example](https://github.com/fjellgrunn/example-node/blob/e2e65a79e7de063ed90d258fa3e14faca21c11ce/examples/lib-gcs.mts). [Choose the matching guide](AGENTS.md) before asking for a change. The example below uses 5.0.1.

## Where does a contained key land in object storage?

**[@fjell/lib-gcs@5.0.1](https://github.com/fjellgrunn/lib-gcs/tree/944dec82cc850611e876c815b45b6436fc70b356) · Node.js 22 + 24**

cup/season/2026/team/harbor/registration/0.json

[Run the example](guide/usage.md) · [View source](https://github.com/fjellgrunn/example-node/blob/a67a9797ed28874a4d0cb6c7c2512ea2673ae076/examples/lib-gcs.mts) · [Agent playbook](guide/playbooks.md) · [When to use it](guide/index.md)

This example checks path construction only. Its generated prefix cannot enforce bucket permissions or prove generation preconditions.

> At verification, this branch carried 4.4.39. Use the linked tag to reproduce @fjell/lib-gcs@5.0.1.

Google Cloud Storage persistence library for the Fjell framework.

## Overview

`@fjell/lib-gcs` is a Fjell persistence library that stores Items as JSON files in Google Cloud Storage buckets. It implements the full Fjell Operations interface with support for primary items, contained items, custom finders, actions, facets, and file attachments.

## ✨ Features

- ✅ **Full Operations Interface** - All CRUD operations, queries, finders, actions, and facets
- ✅ **Primary & Contained Items** - Support for hierarchical data structures (1-5 levels deep)
- ✅ **File Attachments** 🆕 - Store binary files (audio, video, images) alongside item metadata
- ✅ **Type-Safe** - Full TypeScript support with comprehensive type inference
- ✅ **Custom Business Logic** - Define finders, actions, and facets for domain-specific operations
- ✅ **Hybrid Mode** - Use with lib-firestore for metadata + GCS for files
- ✅ **Query Safety** - Built-in limits to prevent expensive operations on large datasets
- ✅ **Key Sharding** - Support for massive datasets (billions of objects)
- ✅ **Integration Ready** - Works seamlessly with the Fjell ecosystem

## 📦 Installation

```bash
npm install @fjell/lib-gcs @google-cloud/storage
```

## 🚀 Quick Start

```typescript
import { createPrimaryGCSLibrary } from '@fjell/lib-gcs';
import { Storage } from '@google-cloud/storage';
import { Item } from '@fjell/core';

interface User extends Item<'user'> {
  name: string;
  email: string;
}

// Initialize GCS
const storage = new Storage({
  projectId: 'my-project',
  keyFilename: '/path/to/credentials.json'
});

// Create library
const userLib = createPrimaryGCSLibrary<User, 'user'>(
  'user',           // Key type
  'users',          // Directory name in bucket
  'my-app-bucket',  // Bucket name
  storage
);

// Create a user
const user = await userLib.operations.create({
  name: 'Alice',
  email: 'alice@example.com'
});

// Get user by key
const retrieved = await userLib.operations.get({
  kt: 'user',
  pk: user.pk
});

// Update user
const updated = await userLib.operations.update(
  { kt: 'user', pk: user.pk },
  { name: 'Alice Smith' }
);

// List all users
const allUsers = await userLib.operations.all();

// Remove user
await userLib.operations.remove({ kt: 'user', pk: user.pk });
```

## 📚 Documentation

- **[Getting Started Guide](./docs/GETTING_STARTED.md)** - Step-by-step tutorial
- [Public exports on this branch](src/index.ts) and [operation definitions](src/Operations.ts)
- **[Storage Structure](./docs/STORAGE_STRUCTURE.md)** - How data is organized in GCS
- [Finders, actions and facets with mock storage](tests/integration/finders-actions-facets.test.ts)

## 📖 Examples

For a local check, start with the [nested and sharded key tests](tests/PathBuilder.test.ts). Review the [storage examples](examples/README.md) before running them. Use a disposable bucket and synthetic records for any writes.

- **[01-basic-primary-items.ts](./examples/01-basic-primary-items.ts)** - Basic CRUD operations
- **[02-contained-items.ts](./examples/02-contained-items.ts)** - Hierarchical data structures
- **[05-file-attachments.ts](./examples/05-file-attachments.ts)** - Working with binary files

## ⚠️ Important Limitations

**GCS is Object Storage, NOT a Database:**
- No server-side querying or filtering
- Query operations (`all()`, `one()`, finders) download and filter in-memory
- **NOT suitable for large datasets or complex queries**

**Best Use Cases:**
- ✅ Small to medium datasets (<1000 items per type)
- ✅ File storage with key-based retrieval
- ✅ Items with large file attachments (audio, video, documents)
- ✅ Prototyping and development
- ✅ Hybrid architectures (Firestore for metadata + GCS for files)

**For Large Datasets:**
- Use `@fjell/lib-firestore` for native query support
- Enable key sharding for better performance
- Disable query operations (`querySafety.disableQueryOperations = true`)
- Consider hybrid architecture with external indexing

## 🎯 Key Concepts

### Storage Structure

Items are stored as JSON files with paths based on their keys:

```
Primary Item:
  gs://my-bucket/user/alice-123.json

Contained Item (1 level):
  gs://my-bucket/post/post-456/comment/comment-789.json

Contained Item (2 levels):
  gs://my-bucket/user/u-1/post/p-1/comment/c-1/reply/r-1.json
```

### File Attachments

Items can have associated binary files:

```
Item JSON:
  gs://my-bucket/recording/rec-123.json

File Attachments:
  gs://my-bucket/recording/rec-123/_files/master/0.wav
  gs://my-bucket/recording/rec-123/_files/final/output.mp3
  gs://my-bucket/recording/rec-123/_files/thumbnail/cover.jpg
```

## 🔧 Configuration Options

```typescript
interface Options {
  bucketName: string;
  basePath?: string;                    // Optional prefix for all paths
  mode?: 'full' | 'files-only';        // Full storage or files-only hybrid
  useJsonExtension?: boolean;           // Add .json to files (default: true)
  
  keySharding?: {                       // For massive datasets
    enabled?: boolean;
    levels?: number;                    // Default: 2
    charsPerLevel?: number;             // Default: 1
  };
  
  querySafety?: {                       // Prevent expensive operations
    maxScanFiles?: number;              // Default: 1000
    warnThreshold?: number;             // Default: 100
    disableQueryOperations?: boolean;   // Default: false
    downloadConcurrency?: number;       // Default: 10
  };
  
  files?: {                             // File attachment config
    directory?: string;                 // Default: '_files'
    maxFileSize?: number;               // No limit by default
    allowedContentTypes?: string[];     // All allowed by default
    includeMetadataInItem?: boolean;    // Default: true
    computeChecksums?: boolean;         // Default: true
  };
}
```

## 🤝 Contributing

This library is part of the Fjell project. See the main repository for contribution guidelines.

## 📄 License

Apache-2.0

## 🔗 Related Libraries

- **[@fjell/core](https://github.com/fjellgrunn/core)** - Core types and interfaces
- **[@fjell/lib](https://github.com/fjellgrunn/lib)** - Base library functionality
- **[@fjell/lib-firestore](https://github.com/fjellgrunn/lib-firestore)** - Firestore persistence
- **[@fjell/lib-sequelize](https://github.com/fjellgrunn/lib-sequelize)** - SQL persistence
- **[@fjell/providers](https://github.com/fjellgrunn/providers)** - Data providers with caching
- **[@fjell/registry](https://github.com/fjellgrunn/registry)** - Service registry

## 📊 Status

**Version:** 4.4.9-dev.0  
**Status:** Development/Alpha  
**Test Coverage:** 95.88%  
**Tests:** 301 passing

## Limitations

### No Query Support
GCS is an object storage system, not a database. The @fjell/lib-gcs adapter does not support query operations (find, findOne). All operations are key-based.

### Eventual Consistency
GCS provides strong consistency for new objects but may have eventual consistency for metadata in some scenarios.

### No Transactions
Multi-object operations are not atomic. If you need transactional guarantees, consider using @fjell/lib-sequelize with a relational database.

### Signed URL Expiration
Signed URLs have a maximum expiration of 7 days (604800 seconds) when using service account authentication. The adapter enforces a configurable maxExpirationSeconds (default: 3600 seconds = 1 hour) for safety.

### Resumable Uploads
Resumable uploads for large files are not yet supported. This is tracked as a future enhancement. For large files, consider uploading directly to GCS and using the file reference management features of this library.

