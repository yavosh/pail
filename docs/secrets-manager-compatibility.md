# Secrets Manager compatibility

Use Secrets Manager to test applications that load versioned secrets.
Send SDK and CLI requests to pail's HTTP or HTTPS endpoint with the configured access key pair.

## API

| Operation | Behavior |
| --- | --- |
| `CreateSecret` | Creates a secret with optional description, tags, and an initial string or binary value. |
| `DescribeSecret` | Returns metadata and the staging labels attached to each labeled version. |
| `GetSecretValue` | Returns the value for a version. Select it by ID or staging label. |
| `PutSecretValue` | Writes an immutable version with automatic or explicit staging labels. |

pail accepts a secret name or its complete ARN for lookup.
Secret strings and binary payloads support up to 65,536 bytes.
Tag keys and values can contain colons. The `aws:` key prefix is reserved.
The API uses `POST /` with `X-Amz-Target: secretsmanager.<Operation>` and `Content-Type: application/x-amz-json-1.1`.
The request body limit is 1 MiB.
Successful `GetSecretValue` responses include `Cache-Control: no-store`.

## Versions

- An initial value gets the `AWSCURRENT` label. Creating a secret without a value adds no version.
- A read without an ID or label selects `AWSCURRENT`. When both are present, they must select the same version.
- A put without explicit labels moves `AWSCURRENT` to the new version. The former current version gets `AWSPREVIOUS`.
- `ClientRequestToken` becomes the version ID. A repeated put with the same token and value preserves the stored version and labels.
- A secret can have up to 20 staging labels and 100 versions. When it reaches the version limit, pail removes the oldest unlabeled version at least 24 hours old. If no version qualifies, the put fails.

## Encryption and storage

pail encrypts each value with AES-GCM and wraps its data key with KMS.
The encrypted value and wrapped data key are bound to the secret ARN and version ID.
The default wrapping key is local and persists across restarts.
You can specify a pail KMS key ID, key ARN, alias, or alias ARN when you create a secret.
`DescribeSecret` reports a customer-managed key by its ARN. Retargeting an alias leaves existing secrets on the original key.

The secret records contain ciphertext, wrapped keys, and metadata. The underlying KMS key material is stored locally without hardware protection.
Keep the data directory and region to read secrets after restarting pail.
See [Storage layout](storage.md#secrets-manager) and [KMS compatibility](kms-compatibility.md).

## Limits

pail supports one account and one region. Deletion and recovery, scheduled rotation, replication, listing, resource policies, and IAM policy enforcement are unavailable.
`DescribeSecret` omits last-access timestamps.

For AWS API details, see the [AWS Secrets Manager API reference](https://docs.aws.amazon.com/secretsmanager/latest/apireference/Welcome.html).
