# Source map · @fjell/lib-gcs 5.0.2

Resolve `@fjell/lib-gcs` in the consuming workspace. Check the exact export map, declarations and ESM entry point before generating an import.

## Start here

- [`PathBuilder`](https://github.com/fjellgrunn/lib-gcs/blob/944dec82cc850611e876c815b45b6436fc70b356/src/PathBuilder.ts#L25) · declaration

Build a path from the typed coordinate and compare it to a known legacy name. Check containment and generation conditions independently. A successful string comparison alone does not prove that a second write is blocked.

Use these anchors to inspect the declarations and the relevant examples in a single revision. A file path is a reference for reading source. It does not grant a supported deep import. Confirm argument and return types before editing the caller.

## Read a check before implementing

- [`conditional create duplicate contract`](https://github.com/fjellgrunn/lib-gcs/blob/944dec82cc850611e876c815b45b6436fc70b356/tests/duplicate-contract.test.ts#L10)
- [`does not translate unrelated 412 from a hook`](https://github.com/fjellgrunn/lib-gcs/blob/944dec82cc850611e876c815b45b6436fc70b356/tests/duplicate-contract.test.ts#L29)
- [`does not translate other SDK failures`](https://github.com/fjellgrunn/lib-gcs/blob/944dec82cc850611e876c815b45b6436fc70b356/tests/duplicate-contract.test.ts#L36)
- [`does not translate a 412 outside conditional save`](https://github.com/fjellgrunn/lib-gcs/blob/944dec82cc850611e876c815b45b6436fc70b356/tests/duplicate-contract.test.ts#L45)
- [`keeps validation errors separate from adapter duplicates`](https://github.com/fjellgrunn/lib-gcs/blob/944dec82cc850611e876c815b45b6436fc70b356/tests/duplicate-contract.test.ts#L54)
- [`isolates simultaneous create invocations`](https://github.com/fjellgrunn/lib-gcs/blob/944dec82cc850611e876c815b45b6436fc70b356/tests/duplicate-contract.test.ts#L60)

The [reference file](https://github.com/fjellgrunn/lib-gcs/blob/944dec82cc850611e876c815b45b6436fc70b356/tests/duplicate-contract.test.ts) comes from `944dec82cc850611e876c815b45b6436fc70b356`. Its SHA-256 is `2cec418825074c7cf3762a8ff55210c30a00cf4c15974bbb49a58e789456d5fe`. Compare the complete file at that commit with the recorded bytes if there is a version discrepancy.

## Catch the wrong result

Attempt to create the existing name again with a different body. Require an explicit conflict and read the original bytes back before deciding it was a retry.

[Run the source checks](verify.md) · [Plan an integration](use.md)
