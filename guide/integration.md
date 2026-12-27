# @fjell/lib-gcs · Integration

[npm 5.0.2](https://www.npmjs.com/package/@fjell/lib-gcs/v/5.0.2) · [Release source](https://github.com/fjellgrunn/lib-gcs/tree/abe2a6e45702563bae306a15001a239bb91e9d29) · [Manifest](https://github.com/fjellgrunn/lib-gcs/blob/abe2a6e45702563bae306a15001a239bb91e9d29/package.json)

This branch contains `4.4.39`. The example installs **5.0.2** in a new directory. Use the release source above when inspecting its implementation.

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

## Related APIs

- [Validate a change before writing](https://getfjell.com/lib.html?language=typescript)
- [File layout and writer coordination](https://getfjell.com/lib-fs.html?language=typescript)
- [Document paths and write conditions](https://getfjell.com/lib-firestore.html?language=typescript)

[Run the example](usage.md) · [Verify the result](playbooks.md)
