import { PassThroughClient } from "google-auth-library";
import { strict as assert } from "node:assert";
import { randomUUID } from "node:crypto";
import { Storage } from "@google-cloud/storage";
import { GcsDecisionStore } from "@fjell/lib-gcs/decisions";
export async function fixture(_t, _dialect, run) {
  const port = Number(process.env.FJELL_GCS_PORT);
  assert(
    Number.isInteger(port) && port > 1024 && port <= 65535,
    "Use a disposable local fake-gcs-server",
  );
  const apiEndpoint = "http://127.0.0.1:" + port;
  assert(!("STORAGE_EMULATOR_HOST" in process.env));
  const name = "lab-" + (run?.namespace ?? randomUUID());
  const client = () =>
    new Storage({
      projectId: "demo-fjell",
      apiEndpoint,
      authClient: new PassThroughClient(),
      useAuthWithCustomEndpoint: false,
      retryOptions: { autoRetry: false },
    });
  if (!run?.resume) await client().createBucket(name);
  const open = () => new GcsDecisionStore(client().bucket(name));
  return { store: open(), reopen: open };
}
