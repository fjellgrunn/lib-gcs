# @fjell/lib-gcs playbook

[@fjell/lib-gcs@5.0.1](https://www.npmjs.com/package/@fjell/lib-gcs/v/5.0.1) · [source v5.0.1](https://github.com/fjellgrunn/lib-gcs/tree/944dec82cc850611e876c815b45b6436fc70b356) · [field guide](https://getfjell.com/lib-gcs.html?language=typescript)

**Branch differs.** At the time of this check `working` carried `4.4.39`. Run the example against the release below. Recheck exports and tests before changing this branch.

## 1. Decide before adding a dependency

Keep one object per full route and protect an existing object against a duplicate create. Store an opaque asset directly with the native SDK if it has no Item identity or shared operation contract.

Read the [decision record](https://getfjell.com/agents/lib-gcs.json) or run `node src/cli.mjs explain lib-gcs typescript` in [Navigator v0.2.0](https://github.com/fjellgrunn/navigator/tree/v0.2.0). The decision includes a proposed test. An adviser cannot certify the environment where your application will run.

## 2. Reproduce one behavior

Follow [the consumer run](usage.md). Match the package version, source SHA-256 and observation from `node scripts/run.mjs --json lib-gcs` with the [pinned recipe](https://github.com/fjellgrunn/example-node/blob/a67a9797ed28874a4d0cb6c7c2512ea2673ae076/recipes.json). If the dependency tree differs, record it before changing any code.

This example checks path construction only. Its generated prefix cannot enforce bucket permissions or prove generation preconditions.

## 3. Check the source

Use Node.js 22.14+ or 24 in a fresh folder. The checked source revision is `944dec82cc850611e876c815b45b6436fc70b356`.

~~~sh
git clone --depth 1 --branch v5.0.1 https://github.com/fjellgrunn/lib-gcs.git inspect-lib-gcs
cd inspect-lib-gcs
test "$(git rev-parse HEAD)" = "944dec82cc850611e876c815b45b6436fc70b356" || exit 1
npm ci
node node_modules/vitest/vitest.mjs run tests/duplicate-contract.test.ts tests/operations/identity-draft.test.ts
~~~

This focused run passed **20 tests** on each of Node.js 22.24 and 24.24. The consumer above runs against npm. The tests here exercise a source checkout.

- [tests/duplicate-contract.test.ts](https://github.com/fjellgrunn/lib-gcs/blob/944dec82cc850611e876c815b45b6436fc70b356/tests/duplicate-contract.test.ts)
- [tests/operations/identity-draft.test.ts](https://github.com/fjellgrunn/lib-gcs/blob/944dec82cc850611e876c815b45b6436fc70b356/tests/operations/identity-draft.test.ts)

## 4. Extend the exercise

Use an isolated bucket to verify existing names. Include numeric and string identifiers, sharding and a second team. Race two creates with different values and check that a denied write never changes the object.

This is a proposed application check. Record the setup, inputs, observations and any remaining differences. State whether the backing service was real, emulated or absent.
