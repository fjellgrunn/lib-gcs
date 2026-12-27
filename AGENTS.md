# Using @fjell/lib-gcs 5.1.0 with an agent

Object stores address bytes by name. Track both the mapping from Item keys to object names and the generation observed by a writer.

**Read first.** Open [FJELL_AGENT.json](FJELL_AGENT.json) beside this file. Check `distribution` against the application before selecting `PathBuilder`. Check the installed version and integrity in the application's lockfile. A repository branch can predate the installed package.

Build a path from the typed coordinate and compare it to a known legacy name. Check containment and generation conditions independently. A successful string comparison alone does not prove that a second write is blocked.

**Skip it when appropriate.** A filesystem-only application gains no object-generation guarantees by adding a cloud client.

**First test.** Attempt to create the existing name again with a different body. Require an explicit conflict and read the original bytes back before deciding it was a retry.

Choose the [API references](agent/api.md), [integration guide](agent/use.md), [verification steps](agent/verify.md) or [task instructions](agent/SKILL.md). Use the source instructions only in a matching checkout. This guidance grants no access or permission to change a service.

## Decision storage

Use the [decision store guide](DECISIONS.md) for this release. Exercise the component contract and the cross-store checks with disposable data. The application owns the scope and the complete record history.
