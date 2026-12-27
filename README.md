# @fjell/lib-gcs

Maps an Item key to a Google Cloud Storage object name. Set a bucket, path rules and access policy. Check the preconditions for create, replace and delete separately.

[npm 5.0.2](https://www.npmjs.com/package/@fjell/lib-gcs/v/5.0.2) · [Release source](https://github.com/fjellgrunn/lib-gcs/tree/abe2a6e45702563bae306a15001a239bb91e9d29) · [Manifest](https://github.com/fjellgrunn/lib-gcs/blob/abe2a6e45702563bae306a15001a239bb91e9d29/package.json)

This branch contains `4.4.39`. The example installs **5.0.2** in a new directory. Use the release source above when inspecting its implementation.

## Compute an object path from a key

The object path includes the parent ID. This operation only computes a name. It requires no bucket connection. Check permissions, escaping and generation preconditions before a live write.

Save [lib-gcs.mjs](https://github.com/fjellgrunn/lib-gcs/blob/working/docs/lib-gcs.mjs) in an empty directory. Run the following with Node.js 22.14+ or 24 and npm.

```sh
npm install --save-exact @fjell/lib-gcs@5.0.2 @google-cloud/storage@9.1.0
node lib-gcs.mjs
```

```js
import { PathBuilder } from "@fjell/lib-gcs";

const paths = new PathBuilder({
  bucketName: "example",
  basePath: "data",
  directoryPaths: ["entries", "accounts"],
  useJsonExtension: true
});
const key = { kt: "entry", pk: 0, loc: [{ kt: "account", lk: "A" }] };
console.log(paths.buildPath(key));
```

Expected output

```text
data/account/A/entry/0.json
```

## Store Items in Cloud Storage

Map each full key to a distinct object under an application-controlled prefix. Read a specific version when consistency matters. Use generation conditions for guarded writes when supported by the adapter.

| API | Use |
| --- | --- |
| `createGCSLibrary` | Bind Item operations to the configured bucket. |
| `createContainedGCSLibrary2` | Describe the hierarchy for records under a parent path. |
| `PathBuilder` | Check the object name produced by a complete key without contacting a bucket. |

Reading a set of objects does not provide a transaction across them. Check access rules, object generations and retry behavior against a disposable bucket.

### Archive objects

The [cold storage QuickStart](https://getfjell.com/example-adaptive.html) uses an isolated object store to show an archive copy, verification and a retry. Check lifecycle policy, generation preconditions and access separately on Google Cloud.

## Application checks

Check that two owners with the same local ID use different objects. Simulate a concurrent replacement and an interrupted upload. Read back the current generation before retrying.

## Documentation

[API reference](https://getfjell.com/lib-gcs.html?language=typescript) · [Diagram](https://getfjell.com/diagrams.html?language=typescript#flow-lib-gcs) · [Dependencies](https://getfjell.com/architecture.html?language=typescript#part-lib-gcs) · [Tests](https://getfjell.com/lib-gcs.html?language=typescript#reference-check)

[Integration and tests](https://github.com/fjellgrunn/lib-gcs/blob/working/docs/README.md) · [More examples](https://getfjell.com/example-node.html#sample-lib-gcs) · [Agent guide](https://getfjell.com/agents.html#guide-lib-gcs)

## Source branch

The notes below refer to the earlier source line in this branch (`4.4.39`). For the npm API and installation command, use the version listed above.

<details>
<summary>Earlier API notes and migration details</summary>

## Installation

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

## Documentation

- **[Getting Started Guide](./docs/GETTING_STARTED.md)** - Step-by-step tutorial
- [Public exports on this branch](src/index.ts) and [operation definitions](src/Operations.ts)
- **[Storage Structure](./docs/STORAGE_STRUCTURE.md)** - How data is organized in GCS
- [Finders, actions and facets with mock storage](tests/integration/finders-actions-facets.test.ts)

## Examples

For a local check, start with the [nested and sharded key tests](tests/PathBuilder.test.ts). Review the [storage examples](examples/README.md) before running them. Use a disposable bucket and synthetic records for any writes.

- **[01-basic-primary-items.ts](./examples/01-basic-primary-items.ts)** - Basic CRUD operations
- **[02-contained-items.ts](./examples/02-contained-items.ts)** - Hierarchical data structures
- **[05-file-attachments.ts](./examples/05-file-attachments.ts)** - Working with binary files

## Important Limitations

**Object storage constraints**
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

## Key Concepts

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

## Configuration Options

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

## Contributing

This library is part of the Fjell project. See the main repository for contribution guidelines.

## License

Apache-2.0

## Related Libraries

- **[@fjell/core](https://github.com/fjellgrunn/core)** - Core types and interfaces
- **[@fjell/lib](https://github.com/fjellgrunn/lib)** - Base library functionality
- **[@fjell/lib-firestore](https://github.com/fjellgrunn/lib-firestore)** - Firestore persistence
- **[@fjell/lib-sequelize](https://github.com/fjellgrunn/lib-sequelize)** - SQL persistence
- **[@fjell/providers](https://github.com/fjellgrunn/providers)** - Data providers with caching
- **[@fjell/registry](https://github.com/fjellgrunn/registry)** - Service registry

## Status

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

</details>
