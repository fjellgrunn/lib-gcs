# Where does a contained key land in object storage?

[@fjell/lib-gcs@5.0.1](https://www.npmjs.com/package/@fjell/lib-gcs/v/5.0.1) · [source v5.0.1](https://github.com/fjellgrunn/lib-gcs/tree/944dec82cc850611e876c815b45b6436fc70b356) · [field guide](https://getfjell.com/lib-gcs.html?language=typescript)

The adapter computes the actual unsharded object name for a contained registration. Changing only the owning team produces a different object name.

## Run with a checked lockfile

Use Node.js 22.14+ or 24. In a fresh parent directory run the following. The lab's checkout contains all sixteen exercises. The standalone variant below installs just this example’s inputs.

~~~sh
git clone --depth 1 --branch v0.1.0 https://github.com/fjellgrunn/example-node.git fjell-node-lab
cd fjell-node-lab
node scripts/run.mjs --describe lib-gcs
npm ci
npm test
node scripts/run.mjs --json lib-gcs
~~~

Look for this observation in the JSON result.

> cup/season/2026/team/harbor/registration/0.json

This example checks path construction only. Its generated prefix cannot enforce bucket permissions or prove generation preconditions.

## Run only this program

Start in a new empty directory outside the lab. Save the following as `package.json`. Keep the resulting lockfile for a repeatable run. It pins transitive versions that can change on a new resolution.

~~~json
{
  "name": "club-lib-gcs",
  "private": true,
  "type": "module",
  "version": "0.0.0",
  "dependencies": {
    "@fjell/lib-gcs": "5.0.1",
    "@fjell/types": "5.0.0",
    "@google-cloud/storage": "9.1.0"
  },
  "devDependencies": {
    "typescript": "5.9.3",
    "@types/node": "22.20.8"
  }
}
~~~

Save [lib-gcs.mts](https://github.com/fjellgrunn/example-node/blob/a67a9797ed28874a4d0cb6c7c2512ea2673ae076/examples/lib-gcs.mts) alongside the manifest. This listing matches its source at `a67a9797ed28`.

~~~ts
import assert from "node:assert/strict";
import { PathBuilder } from "@fjell/lib-gcs";
import type { ComKey } from "@fjell/types";

const objects = new PathBuilder({
  bucketName: "fixture",
  basePath: "cup",
  directoryPaths: ["registrations", "seasons", "teams"],
  useJsonExtension: true,
});
function registration(team: string): ComKey<"registration", "season", "team"> {
  return {
    kt: "registration",
    pk: 0,
    loc: [
      { kt: "season", lk: 2026 },
      { kt: "team", lk: team },
    ],
  };
}
const path = objects.buildPath(registration("harbor"));
assert.equal(path, "cup/season/2026/team/harbor/registration/0.json");
assert.notEqual(objects.buildPath(registration("summit")), path);
console.log(path);
~~~

The two compiler invocations check Bundler resolution and produce a NodeNext build. Check the audit output, including any advisories below the failure threshold.

~~~sh
npm install --package-lock-only
npm ci
npm ls --all
npm audit --audit-level=high
node node_modules/typescript/bin/tsc lib-gcs.mts --strict --noUncheckedIndexedAccess --verbatimModuleSyntax --noEmitOnError --target ES2022 --types node --outDir build --noEmit --module ESNext --moduleResolution Bundler
node node_modules/typescript/bin/tsc lib-gcs.mts --strict --noUncheckedIndexedAccess --verbatimModuleSyntax --noEmitOnError --target ES2022 --types node --outDir build --module NodeNext
node build/lib-gcs.mjs
~~~

Both variants used synthetic data. The stand-alone program prints the observation above. [Try a related failure case](playbooks.md) or [review the integration](integration.md).
