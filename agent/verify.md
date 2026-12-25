# Verify @fjell/lib-gcs 5.0.2

## Reproduce from source

[Baseline 5.0.1 at 944dec82cc85](https://github.com/fjellgrunn/lib-gcs/tree/944dec82cc850611e876c815b45b6436fc70b356) · [Evidence file](https://github.com/fjellgrunn/lib-gcs/blob/944dec82cc850611e876c815b45b6436fc70b356/tests/duplicate-contract.test.ts)

Run source checks only from a clean, trusted checkout. An installed package may omit the test suite. The linked baseline predates this documentation package. Repeat the check on the installed version before claiming it passed there. Read the test file, fixtures, hooks and service requirements before running any commands. Installation may download dependencies and execute project build steps.

Use Node.js 24 and the source lockfile. Run npm test separately for broader coverage. Some full test scripts also run formatting or generate output. Use the fake transport first. Any object write requires an emulator or a separately approved isolated bucket.

```sh
npm ci
npx --no-install vitest run tests/duplicate-contract.test.ts
```

## Test the consumer separately

The following is a proposed application exercise. The linked source check covers one part of the problem. It cannot certify the consuming application.

1. Use a fake client or isolated bucket. Map the same local number under two owners, record the computed object names and read both complete bodies.
2. **Observe success.** Each owner resolves to its own object, and a round trip recovers the exact key, including zero.
3. **Break one assumption.** Attempt to create the existing name again with a different body. Require an explicit conflict and read the original bytes back before deciding it was a retry.
4. **Check the boundary.** A name prefix is no permission grant. Any change to separators, escaping or sharding needs a legacy-read plan and a separate access review.

Start with an assertion that fails for the intended reason. A missing tool, permission failure or skipped case cannot serve as that failure. Restore the correct implementation, repeat both checks and keep the failing fixture in the suite.

## Handoff

Show two synthetic names, the write precondition and final content checks. Omit signed URLs.

Record the revision, runtime, command, exit status and skipped services. Separate the observed baseline, the observed application result and what remains unverified. Stop when the version or surface differs from the one reviewed. Request an updated source reference before proceeding.

[Integration](use.md) · [Machine contract](../FJELL_AGENT.json)
