# @fjell/lib-gcs · Integration

Maps an Item key to a Google Cloud Storage object name. Set a bucket, path rules and access policy. Check the preconditions for create, replace and delete separately.

[npm 5.0.2](https://www.npmjs.com/package/@fjell/lib-gcs/v/5.0.2) · [Release source](https://github.com/fjellgrunn/lib-gcs/tree/abe2a6e45702563bae306a15001a239bb91e9d29) · [Manifest](https://github.com/fjellgrunn/lib-gcs/blob/abe2a6e45702563bae306a15001a239bb91e9d29/package.json)

This branch contains `4.4.39`. The example installs **5.0.2** in a new directory. Use the release source above when inspecting its implementation.

[Install](../guide/usage.md) · [API](../guide/integration.md) · [Verification](../guide/playbooks.md)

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

## Direct dependencies

Declared Fjell dependencies in the [release manifest](https://github.com/fjellgrunn/lib-gcs/blob/abe2a6e45702563bae306a15001a239bb91e9d29/package.json).

- [`@fjell/core`](https://getfjell.com/core.html?language=typescript) · `5.0.3`
- [`@fjell/lib`](https://getfjell.com/lib.html?language=typescript) · `5.0.4`
- [`@fjell/logging`](https://getfjell.com/logging.html?language=typescript) · `5.0.2`
- [`@fjell/registry`](https://getfjell.com/registry.html?language=typescript) · `5.0.3`
- [`@fjell/types`](https://getfjell.com/types.html?language=typescript) · `5.0.1`

## Verify the release

1. Use an empty directory and the [example program](https://github.com/fjellgrunn/lib-gcs/blob/working/docs/lib-gcs.mjs). Check the output against the expected output.
2. Inspect the dependency tree with `npm ls @fjell/lib-gcs` and confirm `5.0.2`. Match the installed version to the [release source](https://github.com/fjellgrunn/lib-gcs/tree/abe2a6e45702563bae306a15001a239bb91e9d29) before comparing behavior.
3. Check that two owners with the same local ID use different objects. Simulate a concurrent replacement and an interrupted upload. Read back the current generation before retrying.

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

## Related APIs

- [Validate a change before writing](https://getfjell.com/lib.html?language=typescript)
- [File layout and writer coordination](https://getfjell.com/lib-fs.html?language=typescript)
- [Document paths and write conditions](https://getfjell.com/lib-firestore.html?language=typescript)

[API reference](https://getfjell.com/lib-gcs.html?language=typescript) · [Diagram](https://getfjell.com/diagrams.html?language=typescript#flow-lib-gcs) · [Dependencies](https://getfjell.com/architecture.html?language=typescript#part-lib-gcs) · [Tests](https://getfjell.com/lib-gcs.html?language=typescript#reference-check)
