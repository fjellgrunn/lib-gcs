# Google Cloud Storage examples

These source examples exercise the item API. They require a separate test bucket and the standard Google Cloud Storage client configuration. Review the project, bucket and object names before running any example. The sample operations create and delete test records. Keep all example objects outside production prefixes.

| Source | Operations |
| --- | --- |
| [Primary items](01-basic-primary-items.ts) | Create, retrieve, update, list and remove an item |
| [Contained items](02-contained-items.ts) | Read child items with the correct parent location |
| [File attachments](05-file-attachments.ts) | Upload, download and inspect file metadata |

For a decision scope, use the [decision storage guide](../DECISIONS.md). The coordinated integration suite runs against a local object storage emulator and requires no hosted bucket. See the [item introduction](../docs/GETTING_STARTED.md), [path layout](../docs/STORAGE_STRUCTURE.md) and [API map](../agent/api.md).
