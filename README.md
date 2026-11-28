# pail

pail is a lightweight AWS simulator written in pure Go for **local development and testing only**.
It supports S3, SQS, SNS, KMS, STS `GetCallerIdentity`, and optional Cognito user pools.
Use the AWS CLI or an AWS SDK to send requests over HTTP or HTTPS.
See the [limitations](docs/limitations.md).

## Supported services

This README describes the `main` branch. For a tagged version, check the [release notes](https://github.com/yavosh/pail/releases).

| Service | What you can test | Compatibility |
| --- | --- | --- |
| Amazon S3 | Object storage on disk, versioning, multipart uploads, presigned URLs, and event notifications. | [S3 compatibility](docs/s3-compatibility.md) |
| Amazon SQS | Standard and FIFO queues, dead-letter queues, and FIFO receive retries. | [SQS compatibility](docs/sqs-sns-compatibility.md#sqs) |
| Amazon SNS | Standard and FIFO topics, delivery to SQS, and signed HTTP and HTTPS notifications from standard topics. | [SNS compatibility](docs/sqs-sns-compatibility.md#sns) |
| AWS KMS | Symmetric encryption, data keys, automatic and on-demand key rotation, and data key rewrapping. | [KMS compatibility](docs/kms-compatibility.md) |
| AWS STS | `GetCallerIdentity` only. | [STS compatibility](docs/sts-compatibility.md) |
| Amazon Cognito user pools (optional) | Password sign-in and browser sign-in through OIDC or a mock test account picker. | [Cognito user pool compatibility](docs/cognito-compatibility.md) |

## Quickstart

Run pail with Docker and test it with the [AWS CLI version 2](https://aws.amazon.com/cli/).

1. Start pail with the local example credentials.

   ```bash
   docker run --rm -p 127.0.0.1:9000:9000 \
     -e PAIL_ACCESS_KEY_ID=AKIAEXAMPLEKEY000000 \
     -e PAIL_SECRET_ACCESS_KEY=example-secret-key \
     -v pail-data:/data \
     ghcr.io/yavosh/pail:latest
   ```

   The `pail-data` volume keeps objects across container runs.
   To run pail without Docker, see [Install](#install).

2. In a second terminal, configure the AWS CLI with the same local credentials.

   ```bash
   unset AWS_SESSION_TOKEN AWS_SECURITY_TOKEN
   export AWS_ACCESS_KEY_ID=AKIAEXAMPLEKEY000000
   export AWS_SECRET_ACCESS_KEY=example-secret-key
   export AWS_REGION=us-east-1
   ```

3. Create a bucket, upload an object, and list the bucket contents.

   ```bash
   aws --endpoint-url http://127.0.0.1:9000 s3 mb s3://demo
   echo "hello" | aws --endpoint-url http://127.0.0.1:9000 s3 cp - s3://demo/hello.txt
   aws --endpoint-url http://127.0.0.1:9000 s3 ls s3://demo
   ```

   Each command sends its request to pail. The last command lists `hello.txt`.

To stop pail, press Control+C in the first terminal.

## Install

- **Docker.** See [Quickstart](#quickstart) to run the container.
  The release images support Linux amd64 and arm64. See the [pail container package](https://github.com/yavosh/pail/pkgs/container/pail).
  The `latest` tag tracks the latest stable release. To pin a release, use a tag such as `0.9.0` without the `v` prefix.
- **Go.** With Go 1.27.3 or later, install pail with the following command.

  ```bash
  go install github.com/yavosh/pail/cmd/pail@latest
  ```

- **Release binaries.** Download a `.tar.gz` file for Linux or macOS on amd64 or arm64. Each release includes `sha256sums.txt`. See the [pail releases](https://github.com/yavosh/pail/releases).
- **Source.** Run `make build` to build the `pail` binary. Run `make docker` to build the `pail:dev` image.
- **Docker Compose.** Build and run the image from a source checkout.
  Before starting, replace the port mapping in `compose.yaml` with `"127.0.0.1:9000:9000"` to publish on loopback.
  Run the following commands. You can also set the keys in a `.env` file next to `compose.yaml`.

  ```bash
  export PAIL_ACCESS_KEY_ID=AKIAEXAMPLEKEY000000
  export PAIL_SECRET_ACCESS_KEY=example-secret-key
  docker compose up -d
  ```

To start an installed binary, run the following commands. If you built from source, use `./pail`.

```bash
export PAIL_ACCESS_KEY_ID=AKIAEXAMPLEKEY000000
export PAIL_SECRET_ACCESS_KEY=example-secret-key
pail --addr 127.0.0.1:9000
```

The binary stores objects in `./data` by default.
Continue with step 2 of the [quickstart](#quickstart) to test it.

## Configure clients

Configure your AWS CLI or SDK with pail's endpoint, access key pair, and region.
pail accepts any region in a signature. If you specify a `CreateBucket` location constraint, match pail's region. The default is `us-east-1`.

For S3 SDK clients, enable path-style addressing or configure [virtual-hosted style](#virtual-hosted-style).

### AWS CLI

Set `AWS_ENDPOINT_URL` to use pail as the default endpoint in the current shell.

```bash
export AWS_ENDPOINT_URL=http://127.0.0.1:9000
aws s3 ls
```

To generate a presigned URL for the object from the quickstart, run the following command.

```bash
aws s3 presign s3://demo/hello.txt
```

### SQS

For SQS, use the same endpoint as S3. Pass the endpoint with `--endpoint-url` or set `AWS_ENDPOINT_URL_SQS`. pail routes requests with the `sqs` signing scope to SQS.

```bash
aws --endpoint-url http://127.0.0.1:9000 sqs create-queue --queue-name demo
```

For FIFO queues, use names ending in `.fifo` and set `FifoQueue=true`. Configure dead-letter queues with `RedrivePolicy` and `RedriveAllowPolicy`. See [SQS compatibility](docs/sqs-sns-compatibility.md#sqs).

On SQS queues, SNS FIFO topics, and SNS subscriptions, boolean attributes accept `True` and `False`. Responses use lowercase values.

To retry a FIFO receive within five minutes, pass the same `ReceiveRequestAttemptId` to `ReceiveMessage`. The retry returns the same messages if they haven't changed.

A queue URL includes the request host and account `000000000000`, as in `http://127.0.0.1:9000/000000000000/demo`. You can use any host that reaches pail.

### SNS

For SNS, use the same endpoint as S3 and SQS. Pass the endpoint with `--endpoint-url` or set `AWS_ENDPOINT_URL_SNS`. SNS requests use the `sns` signing scope.

```bash
aws --endpoint-url http://127.0.0.1:9000 sns create-topic --name demo
```

A topic ARN has the format `arn:aws:sns:<region>:000000000000:<name>`. To receive messages from a standard topic, subscribe a queue or a URL.

- For a queue, use the `sqs` protocol and the queue ARN. pail confirms the subscription immediately without checking the queue policy.
- For a URL, use the `http` or `https` protocol. pail posts a `SubscriptionConfirmation` to the URL. Confirm the subscription using its `SubscribeURL`. pail then posts notifications in the background and retries failed deliveries.

For an SNS FIFO topic, use a name ending in `.fifo` and set `FifoTopic=true`. Subscribe SQS FIFO queues for ordered delivery. FIFO topics also support standard queues. Pass `MessageGroupId` when you publish. Pass `MessageDeduplicationId` unless the topic uses content-based deduplication.

A subscription `RedrivePolicy` sends failed deliveries to an SQS dead-letter queue.
For AWS comparisons of HTTPS delivery, signatures, filtering, retries, and unsubscribe behavior, see the [differential test suite](test/diff/README.md).

Use a filter policy to limit which messages a subscription receives. Set `DeliveryPolicy` to control retries, rate, and content type for HTTP and HTTPS delivery. See [SNS compatibility](docs/sqs-sns-compatibility.md#sns).

### KMS

For KMS, use the same endpoint as S3. Pass the endpoint with `--endpoint-url` or set `AWS_ENDPOINT_URL_KMS`. KMS requests use the `kms` signing scope.

```bash
aws --endpoint-url http://127.0.0.1:9000 kms create-key --description demo
```

pail persists symmetric keys, aliases, tags, and key states.
Use KMS to encrypt data with an encryption context, generate data keys or random bytes, and rotate keys.
Use `ReEncrypt` to rewrap data keys with current key material.
S3, SQS, and SNS encryption settings do not call KMS. See [KMS compatibility](docs/kms-compatibility.md).

### STS

Use `GetCallerIdentity` to retrieve the account and ARN associated with pail's configured credentials.

```bash
aws --endpoint-url http://127.0.0.1:9000 sts get-caller-identity
```

For request formats and response fields, see [STS compatibility](docs/sts-compatibility.md).

### Cognito user pools

Set `--cognito-config` to load local user pools and app clients.
For password sign-in, point your SDK at the pool's authentication hostname and call `InitiateAuth` with `USER_PASSWORD_AUTH`.
For browser sign-in, configure an OIDC provider or enable the mock sign-in page for test accounts.
Both flows issue RS256-signed tokens. Your app can verify them with the pool's JSON Web Key Set (JWKS).
See [Cognito user pool configuration](docs/cognito-compatibility.md#configure-a-user-pool).

### Browser form uploads

Use a presigned form to upload directly from a browser to pail.

1. Set bucket CORS rules that allow your application's origin and the `POST` method.

   ```bash
   aws --endpoint-url http://127.0.0.1:9000 s3api put-bucket-cors --bucket demo --cors-configuration \
     '{"CORSRules":[{"AllowedOrigins":["https://app.example.com"],"AllowedMethods":["POST"],"AllowedHeaders":["*"]}]}'
   ```

2. On your backend, use an AWS SDK to create a presigned `POST` form. Sign the form policy with Signature Version 4.
3. Return the form's URL and fields to the browser.
4. In the browser, add the fields to a `FormData` object. Add the file last.
5. Send the form to the URL.

### Virtual-hosted style

By default, pail accepts path-style requests such as `http://127.0.0.1:9000/<bucket>/<key>`. To enable virtual-hosted-style requests, start pail with `--domain localhost`. Use `http://<bucket>.localhost:9000/<key>` and make sure the hostname resolves to pail.

## Supported operations

| Area | Operations |
| --- | --- |
| Buckets | `ListBuckets`, `CreateBucket`, `HeadBucket`, `DeleteBucket`, `GetBucketLocation` |
| Objects | `PutObject`, `GetObject`, `HeadObject`, `GetObjectAttributes`, `DeleteObject`, `DeleteObjects`, `CopyObject` |
| Listing | `ListObjectsV2`, `ListObjects`, `ListObjectVersions` |
| Versioning | `PutBucketVersioning`, `GetBucketVersioning` |
| Multipart uploads | `CreateMultipartUpload`, `UploadPart`, `UploadPartCopy`, `CompleteMultipartUpload`, `AbortMultipartUpload`, `ListParts`, `ListMultipartUploads` |
| CORS | `PutBucketCors`, `GetBucketCors`, `DeleteBucketCors` |
| Tagging | `PutObjectTagging`, `GetObjectTagging`, `DeleteObjectTagging`, `PutBucketTagging`, `GetBucketTagging`, `DeleteBucketTagging` |
| Lifecycle | `PutBucketLifecycleConfiguration`, `GetBucketLifecycleConfiguration`, `DeleteBucketLifecycle` |
| ACLs | `GetBucketAcl`, `PutBucketAcl`, `GetObjectAcl`, `PutObjectAcl` |
| Ownership controls | `PutBucketOwnershipControls`, `GetBucketOwnershipControls`, `DeleteBucketOwnershipControls` |
| Event notifications | `PutBucketNotificationConfiguration`, `GetBucketNotificationConfiguration` |
| Browser forms | `POST Object` |
| SQS | `CreateQueue`, `GetQueueUrl`, `DeleteQueue`, `PurgeQueue`, `ListQueues`, `ListDeadLetterSourceQueues`, `GetQueueAttributes`, `SetQueueAttributes`, `TagQueue`, `UntagQueue`, `ListQueueTags`, `SendMessage`, `SendMessageBatch`, `ReceiveMessage`, `DeleteMessage`, `DeleteMessageBatch`, `ChangeMessageVisibility`, `ChangeMessageVisibilityBatch` |
| SNS | `CreateTopic`, `DeleteTopic`, `ListTopics`, `GetTopicAttributes`, `SetTopicAttributes`, `TagResource`, `UntagResource`, `ListTagsForResource`, `Subscribe`, `ConfirmSubscription`, `Unsubscribe`, `ListSubscriptions`, `ListSubscriptionsByTopic`, `GetSubscriptionAttributes`, `SetSubscriptionAttributes`, `Publish`, `PublishBatch` |
| KMS keys | `CreateKey`, `DescribeKey`, `ListKeys`, `UpdateKeyDescription`, `EnableKey`, `DisableKey`, `ScheduleKeyDeletion`, `CancelKeyDeletion` |
| KMS rotation | `EnableKeyRotation`, `DisableKeyRotation`, `GetKeyRotationStatus`, `ListKeyRotations`, `RotateKeyOnDemand` |
| KMS aliases, tags, and policies | `CreateAlias`, `UpdateAlias`, `DeleteAlias`, `ListAliases`, `TagResource`, `UntagResource`, `ListResourceTags`, `GetKeyPolicy`, `PutKeyPolicy`, `ListKeyPolicies` |
| KMS cryptography | `Encrypt`, `Decrypt`, `ReEncrypt`, `GenerateDataKey`, `GenerateDataKeyWithoutPlaintext`, `GenerateRandom` |
| STS | `GetCallerIdentity` |
| Cognito user pools | `InitiateAuth` with `USER_PASSWORD_AUTH`, OIDC discovery, JWKS, and federated authorization code flow |

For S3 requests, pail verifies checksums, applies conditional headers, and accepts `aws-chunked` streaming uploads. A multipart object can hold up to 10,000 parts of 5 GiB each, for a total of 48.8 TiB. See the [S3 compatibility details](docs/s3-compatibility.md).

## Authentication

- S3, SQS, SNS, KMS, and STS requests use AWS Signature Version 4 (SigV4) with the configured access key pair.
- Presigned URLs accept SigV4 and Signature Version 2 (SigV2). Form policies require SigV4. SigV2 `Authorization` headers aren't supported.
- CORS preflight requests and operations allowed by a public ACL grant need no signature.
- The SNS `SubscribeURL` and `UnsubscribeURL` links need no signature. Use `SubscribeURL` to confirm a subscription with its token. Use `UnsubscribeURL` to remove a subscription that you confirmed through its link.

pail accepts a signed request for up to 15 minutes. Anyone who captures a request can replay it during that time. Bind HTTP to loopback. Use [HTTPS](#https) for local tests that cross an untrusted network.

Anyone with the keys can subscribe a URL to an SNS topic, including a local network address. pail sends HTTP requests to the subscribed URL.

## Configuration

Set options with command-line flags or `PAIL_*` environment variables. Flags take precedence. pail treats empty environment variables as unset.

| Flag | Variable | Default | Description |
| --- | --- | --- | --- |
| `--addr` | `PAIL_ADDR` | `127.0.0.1:9000` | HTTP listen address. |
| `--add-tls-addr` | `PAIL_ADD_TLS_ADDR` | empty | HTTPS listen address. |
| `--tls-cert` | `PAIL_TLS_CERT` | empty | Path to a PEM certificate chain for HTTPS. |
| `--tls-key` | `PAIL_TLS_KEY` | empty | Path to the matching PEM private key for HTTPS. |
| `--data` | `PAIL_DATA` | `./data` | Data directory. pail creates it at startup. One pail process owns it. |
| `--access-key` | `PAIL_ACCESS_KEY_ID` | none, required | Access key ID. |
| `--secret-key` | `PAIL_SECRET_ACCESS_KEY` | none, required | Secret access key. |
| `--region` | `PAIL_REGION` | `us-east-1` | Region. |
| `--domain` | `PAIL_DOMAIN` | empty | Base domain for virtual-hosted-style requests. Empty turns them off. |
| `--log-level` | `PAIL_LOG_LEVEL` | `info` | One of `debug`, `info`, `warn`, `error`. Case-insensitive. |
| `--sns-tls-skip-verify` | `PAIL_SNS_TLS_SKIP_VERIFY` | `false` | Do not verify the certificates of HTTPS SNS subscription endpoints. Use it only for local testing: it removes server authentication for every HTTPS subscription. |
| `--cognito-config` | `PAIL_COGNITO_CONFIG` | empty | Path to the local Cognito user pool configuration. An empty value disables Cognito. |
| `--healthcheck` | none | off | Check the `/_pail/health` endpoint at `--addr`, then exit. The check needs no keys. |
| `--version` | none | none | Print the build version and exit. |

If a key is empty, pail exits with an error that names the missing setting. Set `PAIL_SECRET_ACCESS_KEY` to keep the secret key out of process lists.

### HTTPS

Add an HTTPS listener by setting the TLS address, certificate, and key.

```bash
pail --add-tls-addr 127.0.0.1:9443 --tls-cert server.pem --tls-key server-key.pem
```

`--add-tls-add` is an alias for `--add-tls-addr`. Both listeners serve the same APIs and share data.
For HTTPS clients, trust the issuing certificate authority and use a hostname that the certificate covers.

### Docker

- The image sets `PAIL_ADDR=0.0.0.0:9000` and `PAIL_DATA=/data`.
- To change the listen address, set `PAIL_ADDR` with `-e`.
  Changing the address only with `--addr` leaves the health check pointing at the address in `PAIL_ADDR`.
- To add HTTPS, set `PAIL_ADD_TLS_ADDR=0.0.0.0:9443`. Publish the port on loopback with `-p 127.0.0.1:9443:9443`.
  Mount the PEM files read-only and set `PAIL_TLS_CERT` and `PAIL_TLS_KEY` to their container paths.
  The container user, UID 65532, needs read access to both files.
- The container runs as UID 65532. A named volume needs no setup. For a bind mount, give UID 65532 ownership of the directory, as in `chown 65532 ./data`.

### Health check

`GET /_pail/health` returns `200` without requiring credentials.

Run `pail --healthcheck` to check the endpoint over HTTP at `--addr`. The command exits with status `0` for a `200` response. Otherwise, it reports an error and exits with status `1`. For a wildcard address such as `0.0.0.0:9000`, the command checks loopback.

```bash
PAIL_ADDR=127.0.0.1:9000 pail --healthcheck
```

The Docker image and `compose.yaml` use `pail --healthcheck` for the container health check.

## Development

For project conventions, see the [repository guidelines](AGENTS.md). For Go style references, see [Go code style](docs/code-style.md).

For persisted files and version transitions, see [Storage layout](docs/storage.md).

- Run `go test ./...` for the unit tests and AWS SDK for Go v2 tests.
- Run `make smoke` to build and start pail, then test it with the AWS CLI and Boto3. Install the AWS CLI and Boto3 first. CI runs these tests in the `smoke` job.
- The CI `docker` job builds the image and starts the container. After the health check passes, the job tests the container with the AWS CLI.

## License

pail uses the [MIT License](LICENSE).
