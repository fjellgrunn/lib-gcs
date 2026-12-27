# Store decisions in Google Cloud Storage

`@fjell/lib-gcs/decisions` implements the storage contract from `@fjell/decisions/store`. Commit a decision scope at its observed object generation and preserve named archive editions. The ordinary Item API is unchanged.

Install Decisions 0.2.0 and this component together with Node.js 22.14+ or 24.

~~~sh
npm install --save-exact https://github.com/fjellgrunn/studio/releases/download/v0.2.0/fjell-decisions-0.2.0.tgz @fjell/lib-gcs@5.1.0
~~~

Supply `bucket`, an application-owned Bucket from @google-cloud/storage. The host must supply an authenticated `access` object with a scope, actor and authorization function. The calling application supplies the initial offers, goals and coverage in `seed`.

```js
import { StoredDecisions } from "@fjell/decisions/store";
import { GcsDecisionStore } from "@fjell/lib-gcs/decisions";

const store = new GcsDecisionStore(bucket);
const host = new StoredDecisions(store, access);
await host.initialize(seed); // Only for a new scope
const decision = await host.current(0);
console.log(decision.ref.key, decision.answer);
```

To resume, construct the host again with the same scope and omit initialization. Pass `host.reader()` to observers. Keep the raw store and the host in trusted code.

## Persistence

One object stores a complete scope. The default prefix is `fjell/decisions/v1`. Reads pin the generation before downloading the bytes. Writes require that generation to match. Initial creation requires generation zero. The active object and historical editions each have an 8 MiB limit.

Save a named, create-only edition and inspect it later. Creating an occupied name returns false. The copy reflects one observed version. A concurrent update to the head can advance it independently.

```js
import { inspectArchive } from "@fjell/decisions/store";
const created = await store.archive(access.scope, "review-1");
const saved = await inspectArchive(access, scope => store.edition(scope, "review-1"));
console.log(created, saved.state.version);
```

Keep the bucket private. Use dedicated IAM permissions and a retention policy for regulatory immutability. An application-level create-only operation cannot prevent an administrator from deleting an object. Each update transfers a complete scope, so avoid high-rate writes to a single head.

All changes to the protected facts, holds, permissions and bookings must go through the same authority. If records in another system change independently, its writes are outside this guarantee. Retry an uncertain approval with its original decision reference and request ID. External provisioning needs a separate protocol.

## Verify from source

Run `npm run build`, then `npm run test:decisions`. Use the isolated integration launcher in the source kit. It supplies FJELL_GCS_PORT for this test. The test races three writers, checks the stored result after reopening and rejects stale or oversized replacements.
