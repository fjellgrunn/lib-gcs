# Connecting @fjell/lib-gcs

**Branch differs.** At the time of this check `working` carried `4.4.39`. Run the example against the release below. Recheck exports and tests before changing this branch.

## Where it fits

Keep one object per full route and protect an existing object against a duplicate create. A bucket policy owns access. Older naming layouts may require a deliberate import. A hierarchy in a name does not create relational constraints.

The [example](usage.md) makes one point observable. The adapter computes the actual unsharded object name for a contained registration. Changing only the owning team produces a different object name. This example checks path construction only. Its generated prefix cannot enforce bucket permissions or prove generation preconditions.

## Two connections to consider

| Neighbor | How the application uses it |
| --- | --- |
| [@fjell/lib-fs](https://getfjell.com/lib-fs.html?language=typescript) | Compare the object name with the file layout before copying anything. Verify string IDs and path separators independently. |
| [@fjell/validation](https://getfjell.com/validation.html?language=typescript) | Validate the nearest parent and all owners before constructing the object name. |

These are design choices. The actual direct Fjell relationships in the [release manifest](https://github.com/fjellgrunn/lib-gcs/blob/944dec82cc850611e876c815b45b6436fc70b356/package.json) are listed below.

[@fjell/core](https://getfjell.com/core.html?language=typescript), [@fjell/lib](https://getfjell.com/lib.html?language=typescript), [@fjell/logging](https://getfjell.com/logging.html?language=typescript), [@fjell/registry](https://getfjell.com/registry.html?language=typescript), [@fjell/types](https://getfjell.com/types.html?language=typescript).

## Try the boundary in your application

In an isolated test bucket or emulator, repeat a create and check that the original generation still owns the key.

Check an outcome and its side effects separately. Keep the authorization decision with the application. [Read the related chapters](https://getfjell.com/books.html#route-create) or [run the focused checks](playbooks.md).
