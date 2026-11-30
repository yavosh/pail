# Storage layout

Paths are relative to the data directory. `internal/store` accesses them through `vfs.FS`.

## S3 files

| Path | Contents |
| --- | --- |
| `buckets/<bucket>/bucket.json` | Bucket metadata. |
| `buckets/<bucket>/objects/<sha256(key)>.json` | Current metadata. Renaming this file into place commits a write. |
| `buckets/<bucket>/blobs/<id>` | Object bytes, immutable after commit. |
| `buckets/<bucket>/versions/<sha256(key)>/<versionID>.json` | A noncurrent version or delete marker. `null.json` holds the null version. |
| `buckets/<bucket>/uploads/<id>/upload.json` | Multipart upload metadata, removed after completion or abort. |
| `buckets/<bucket>/uploads/<id>/part-<n>.json` | Part metadata that names its data file. |
| `buckets/<bucket>/uploads/<id>/part-<n>-<id>` | Part bytes. |
| `buckets/<bucket>/ended-uploads/<id>` | An empty tombstone for a completed or aborted upload. |

## Version transitions

The current version or delete marker always lives in `objects/`.
A bucket that was never versioned uses no `versions/` path.
A key with any version has an `objects/` file.
Each key has at most one null version.

A versioned write saves the previous current record under `versions/` before replacing the record in `objects/`.
A permanent delete writes the promoted record to `objects/` before removing the old files.
`store.Open` repairs duplicates and orphans left by interrupted transitions.
Every change to a key's files holds its key lock, including lifecycle expiry. Version lookups and `ListVersions` read a key's files under the same lock. Without it, a promotion followed by a write can move a version from `versions/` to `objects/` and back between two reads.
The [S3Versions model](../specs/S3Versions.md) checks these transitions, crashes, and readers.

See [S3 versioning compatibility](s3-compatibility.md#versioning) for API behavior.

## SQS and SNS definitions

| Path | Contents |
| --- | --- |
| `sqs/queues/<sha256(name)>.json` | Queue attributes and tags. |
| `sns/topics/<sha256(name)>.json` | Topic attributes and tags. |
| `sns/subscriptions/<uuid>.json` | Subscription metadata. The UUID comes from the subscription ARN. |

Queue messages and pending HTTP deliveries live in memory. SNS FIFO topic attributes and subscriptions persist in the same files as standard topics. FIFO deduplication records and sequence numbers live in memory and reset on restart.
See [SQS and SNS compatibility](sqs-sns-compatibility.md) for persistence behavior.

## EventBridge configuration

`eventbridge/state.json` holds custom buses and the rules and targets for every bus.
The engine commits the whole configuration before it publishes changes in memory.
Event payloads and deliveries are transient.
See [EventBridge compatibility](eventbridge-compatibility.md).

## KMS keys

`kms/state.json` holds the region, key material, key metadata, aliases, tags, policies, and schedules.
The local backend commits this file with mode `0600` through a private temporary file.
Key material is stored without encryption at rest or HSM protection.

Each mutation copies the state maps and commits the complete state before replacing the in-memory state.
The engine mutex serializes mutations and cryptographic operations.
Failed commits leave the in-memory state unchanged.
Expired keys and their aliases are removed atomically on the next engine operation.
One state file avoids partial key and alias transitions after a process stops.

Before a rotation or schedule change, a key stores its original material in `material`.
The first such change moves it into generation zero in `generations` and removes the legacy field.
The last generation is current. Earlier generations are retained until key deletion.
Older pail binaries reject migrated KMS state at startup.

Ciphertext starts with a format version and key ID. Format v1 uses generation zero.
Format v2 also stores the generation number in its header. A random nonce and authenticated ciphertext follow the header.
AES-GCM authenticates the header, region, account, and canonical encryption context.
Restarting with the same data directory preserves decryption. Opening that directory with a different KMS region fails.
See [KMS compatibility](kms-compatibility.md).

## Secrets Manager

`secretsmanager/secrets/<sha256(name)>.json` holds a secret’s metadata and encrypted versions.
Each version holds ciphertext and a KMS-wrapped data key.
The local backend commits each record through a private temporary file with mode `0600`.
The same commit publishes the version and its staging labels.
`kms/secretsmanager-key.json` holds the default wrapping key.
Customer-managed keys stay in `kms/state.json`.
Keep both directories to read secrets after restoring a backup.
See [Secrets Manager compatibility](secrets-manager-compatibility.md).

## Cognito signing keys

`cognito/<sha256(issuer)>.json` holds the pool's private signing keys. pail creates the file atomically with owner-only permissions.
The same data directory and issuer preserve the public keys and key IDs across restarts. Browser transactions and authorization codes expire in memory and are lost on restart. [Cognito compatibility](cognito-compatibility.md)
