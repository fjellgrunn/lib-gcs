# @fjell/lib-gcs · Node.js example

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

[API and application responsibilities](integration.md) · [Verification](playbooks.md)
