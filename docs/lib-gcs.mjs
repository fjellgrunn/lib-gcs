import { PathBuilder } from "@fjell/lib-gcs";

const paths = new PathBuilder({
  bucketName: "example",
  basePath: "data",
  directoryPaths: ["entries", "accounts"],
  useJsonExtension: true
});
const key = { kt: "entry", pk: 0, loc: [{ kt: "account", lk: "A" }] };
console.log(paths.buildPath(key));
