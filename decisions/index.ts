import type { Bucket } from "@google-cloud/storage";

function status(error: unknown) {
  return error && typeof error === "object" && "code" in error ? Number(error.code) : null;
}

/** Immutable object generations. Publish the entire scope with one precondition. */
export class GcsDecisionStore {
  readonly backend = "gcs";
  readonly maxBytes = 8 * 1024 * 1024;
  readonly #bucket: Bucket;
  readonly #prefix: string;

  constructor(bucket: Bucket, prefix = "fjell/decisions/v1") {
    this.#bucket = bucket;
    this.#prefix = prefix;
  }

  #name(scope: string) {
    return this.#prefix + "/" + Buffer.from(scope).toString("base64url") + ".json";
  }

  load(scope: string) {
    return this.#read(this.#name(scope));
  }

  #archiveName(scope: string, id: string) {
    if (!/^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,95}$/.test(id)) throw new Error("Invalid archive ID");
    return this.#name(scope) + "/editions/" + id + ".json";
  }

  /** Copy a single observed version. Creating an edition can never replace an earlier edition. */
  async archive(scope: string, id: string) {
    const name = this.#archiveName(scope, id);
    const head = await this.load(scope);
    if (!head) throw new Error("Unknown decision scope");
    return this.#write(name, null, head.body);
  }

  async edition(scope: string, id: string) {
    const record = await this.#read(this.#archiveName(scope, id));
    return record && { body: record.body };
  }

  async #read(name: string) {
    for (let attempt = 0; attempt < 8; attempt++) {
      const meta = await this.#bucket
        .file(name)
        .getMetadata()
        .catch((error: unknown) => {
          if (status(error) === 404) return null;
          throw error;
        });
      if (!meta) return null;
      const generation = String(meta[0].generation);
      if (!/^[1-9]\d*$/.test(generation) || Number(meta[0].size) > this.maxBytes)
        throw new Error("Invalid decision object");
      try {
        // Pin bytes and token to exactly the same version, even if a writer
        // replaces the object between the metadata call and download.
        const [bytes] = await this.#bucket.file(name, { generation }).download();
        return { token: generation, body: bytes.toString("utf8") };
      } catch (error) {
        if (status(error) !== 404) throw error;
        // Old generation disappeared on a non-versioned bucket. Re-read the head.
      }
    }
    throw new Error("Decision object kept changing during download");
  }

  commit(scope: string, token: string | null, body: string) {
    return this.#write(this.#name(scope), token, body);
  }

  async #write(name: string, token: string | null, body: string) {
    if (!body || Buffer.byteLength(body) > this.maxBytes)
      throw new RangeError("Invalid image size");
    if (token !== null && !/^[1-9]\d*$/.test(token)) throw new TypeError("Invalid generation");
    try {
      await this.#bucket.file(name).save(body, {
        resumable: false,
        contentType: "application/json",
        metadata: { cacheControl: "private, no-store" },
        preconditionOpts: { ifGenerationMatch: token ?? 0 },
      });
      return true;
    } catch (error) {
      if (status(error) === 412) return false;
      throw error;
    }
  }
}
