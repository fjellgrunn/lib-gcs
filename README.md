# @fjell/lib-gcs

**Release 5.1.0** · [Store Decisions in Google Cloud Storage](DECISIONS.md) with `@fjell/lib-gcs/decisions`.

`@fjell/lib-gcs` stores Fjell items as JSON objects in a Google Cloud Storage bucket. The item key and its parent keys determine the object name. Reads by key retrieve one object. Queries that scan a prefix download and filter objects in the application.

Use the item API for primary and contained records, file attachments and custom finders. The optional Decisions entry manages a separate scope object with a generation precondition. A conditional scope write does not include unrelated objects in the bucket.

## Install the released item API

For Decisions, install the packages described in [DECISIONS.md](DECISIONS.md).

```bash
npm install @fjell/lib-gcs @google-cloud/storage
```

## Quick Start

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

## Guides and examples

* [Item integration](guide/integration.md) and [usage](guide/usage.md)
* [API map and source references](agent/api.md)
* [Decision scope writes and named archives](DECISIONS.md)

In the source checkout, `docs/GETTING_STARTED.md` covers the item API, `docs/STORAGE_STRUCTURE.md` describes object paths and `examples/README.md` lists examples for primary items, contained items and file attachments.

## Query limits

Use known keys when available. Set explicit scan limits. For larger collections with indexed predicates, select a query engine or maintain an independent index. Sharding affects object paths and needs a migration plan for existing keys. It does not turn a bucket scan into an indexed lookup.

## Key concepts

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
