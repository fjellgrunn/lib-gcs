# Working on @fjell/lib-gcs

[@fjell/lib-gcs@5.0.1](https://www.npmjs.com/package/@fjell/lib-gcs/v/5.0.1) · [source v5.0.1](https://github.com/fjellgrunn/lib-gcs/tree/944dec82cc850611e876c815b45b6436fc70b356) · [field guide](https://getfjell.com/lib-gcs.html?language=typescript)

Keep one object per full route and protect an existing object against a duplicate create.

**When to skip it.** Store an opaque asset directly with the native SDK if it has no Item identity or shared operation contract.

## Before editing

**Branch differs.** At the time of this check `working` carried `4.4.39`. Run the example against the release below. Recheck exports and tests before changing this branch.

1. Read the [local decision](guide/index.md) and [integration boundaries](guide/integration.md). Confirm the application's actual version and dependencies.
2. Start with the [consumer example](guide/usage.md). Where does a contained key land in object storage? Compare the program's last line with the expected observation.
3. Reproduce against the [focused source tests](guide/playbooks.md) and report the exact revision and Node version. Exercise any new behavior in the application as well as in the library.

A bucket policy owns access. Older naming layouts may require a deliberate import. A hierarchy in a name does not create relational constraints.

Use a disposable bucket or emulator for writes. Keep bucket, object prefix and authorization decisions separate. Never issue signed URLs for a key supplied without an owner check.

## Evidence for the change

In an isolated test bucket or emulator, repeat a create and check that the original generation still owns the key.

Include the failing assertion, the smallest change, the passing check and what remains unverified. Keep synthetic fixtures separate from customer data. If you only read the [machine-readable decision](https://getfjell.com/agents/lib-gcs.json), label the result as a proposal.
