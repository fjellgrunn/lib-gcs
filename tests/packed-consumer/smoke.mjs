import assert from 'node:assert/strict';
import { createGCSLibrary, PathBuilder, Primary } from '@fjell/lib-gcs';

assert.equal(typeof createGCSLibrary, 'function');
assert.equal(typeof Primary.createPrimaryGCSLibrary, 'function');
const paths = new PathBuilder({
  bucketName: 'fixture-bucket',
  directoryPaths: ['people'],
  basePath: 'fixtures',
});
assert.equal(paths.buildPath({ kt: 'people', pk: 'alex' }), 'fixtures/people/alex.json');
console.log('PACKED_SMOKE_COMPLETE');