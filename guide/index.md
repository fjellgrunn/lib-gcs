# @fjell/lib-gcs in a team roster

[@fjell/lib-gcs@5.0.1](https://www.npmjs.com/package/@fjell/lib-gcs/v/5.0.1) · [source v5.0.1](https://github.com/fjellgrunn/lib-gcs/tree/944dec82cc850611e876c815b45b6436fc70b356) · [field guide](https://getfjell.com/lib-gcs.html?language=typescript)

**Branch differs.** At the time of this check `working` carried `4.4.39`. Run the example against the release below. Recheck exports and tests before changing this branch.

## Where does a contained key land in object storage?

The adapter computes the actual unsharded object name for a contained registration. Changing only the owning team produces a different object name.

| Decision | Criterion |
| --- | --- |
| Choose this library | Keep one object per full route and protect an existing object against a duplicate create. |
| Keep it simpler | Store an opaque asset directly with the native SDK if it has no Item identity or shared operation contract. |
| Responsibility of the caller | A bucket policy owns access. Older naming layouts may require a deliberate import. A hierarchy in a name does not create relational constraints. |

## Choose a starting point

- [Run one program](usage.md) from a clean consumer. Expected result — cup/season/2026/team/harbor/registration/0.json
- [Trace the interfaces](integration.md) to see what belongs in the surrounding application.
- [Check the source and plan a failure case](playbooks.md) against the verified release.
- [Read the field books](https://getfjell.com/books.html#route-create) · Is it safe to repeat a create?

[Decision data](https://getfjell.com/agents/lib-gcs.json) · [All sixteen exercises](https://github.com/fjellgrunn/example-node/blob/a67a9797ed28874a4d0cb6c7c2512ea2673ae076/recipes.json)
