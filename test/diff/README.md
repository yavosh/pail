# Differential suite

This suite checks pail against AWS S3, SQS, SNS, KMS, Secrets Manager, EventBridge, STS, and Cognito as a black box. It talks to AWS and pail over HTTP only.

Each scenario in `scenarios_test.go` is a list of raw requests. One SigV4 signer signs them, so AWS and pail receive the same requests. A streaming step sends its body `aws-chunked` and signs each chunk with the suite's own code, so a recording checks that code against AWS. A presigned step signs the query string with the same signer and an unsigned payload. The suite does not use an SDK, because SDK retries and normalization would hide differences. The clients do not follow redirects or decompress responses, for the same reason.

The signer writes a bare subresource such as `?location` as `?location=`, as the AWS SDKs do. Golden files show the scenario form.

## Replay

Replay is the default mode, and CI runs it:

```bash
go test ./test/diff
```

Replay starts pail in-process, sends every scenario that has a golden file, and compares the results with `testdata/golden/<scenario>.json`. A scenario without a golden file is skipped.

## Record

Record mode sends the scenarios to AWS in `us-east-1` and writes the golden files. A maintainer runs it by hand and commits the result.

```bash
eval "$(aws configure export-credentials --format env)"
go test ./test/diff -record -run TestDiff -v
```

- Record mode reads `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, and `AWS_SESSION_TOKEN`. The `export-credentials` command sets them from your profile or SSO login.
- It creates only buckets named `pail-diff-<random>`, and deletes them afterward, also when a step fails.
- It never calls `ListBuckets`, so the golden files never contain your other buckets.
- Review the golden file diff before you commit it.

Record again after you add or change a scenario. Each golden step stores a fingerprint of its method, key, query, headers, body, and signing mode, so replay fails when a step changed since it was recorded. A step's `compare` headers join the fingerprint when set.

Check these steps by hand in a new recording:

- `bucket-lifecycle/head-after-delete`: AWS deletes buckets with eventual consistency, so this step can flap. Record it again if it does.
- Object writes and listings: AWS adds a default CRC64NVME checksum to every object. It shows as `x-amz-checksum-*` headers on writes and `ChecksumAlgorithm` and `ChecksumType` in listings. pail adds the same default.

The `cors-configuration`, `lifecycle-configuration`, `acl-grants`, and `post-policy` scenarios have AWS recordings checked during replay.
The ACL scenario creates an ACL-enabled AWS bucket with `ObjectWriter` ownership.
Form steps build signed multipart policies with the suite's signing code.
They validate successful uploads and rejected signatures, expired policies, keys, fields, and sizes.

The `presigned-v2` scenario compares SigV2 uploads, downloads, response overrides, ACLs, and rejected URLs.
Record it with `go test ./test/diff -record -run '^TestDiff/presigned-v2$' -v`.
The AWS recording includes `403 AccessDenied` for missing `Expires`.

The `conditional-deletes` scenario covers matching, mismatching, wildcard, missing-key, and stale-ETag deletes, plus mixed and quiet batches.
Its maintainer-recorded AWS fixture replays all 30 exchanges successfully, including `412 PreconditionFailed` for mismatched ETags and `404 NoSuchKey` for conditional missing keys.
Re-record it with `go test ./test/diff -record -run '^TestDiff/conditional-deletes$' -v`; never edit the golden file manually.

The `streaming-transport` scenario uploads an unsigned `aws-chunked` body with a CRC32 trailer.
HTTP chunked transfer sends the body without a wire `Content-Length` header.
The local deterministic suite checks the PUT response and compares the downloaded bytes with the original upload.

A maintainer can record the AWS result with:

```bash
direnv exec . go test ./test/diff -record -run '^TestDiff/streaming-transport$' -v -count=1 -timeout=5m
```

## SQS and SNS

The `sqs-*` and `sns-*` scenarios cover the SQS JSON protocol and the SNS query protocol.

The boolean attribute scenarios cover capitalized values, lowercase storage, repeated creates, deduplication, and raw delivery.
Their AWS golden files verify these behaviors. Re-record them with:

```bash
direnv exec . go test ./test/diff -record -run '^TestDiff/(sqs|sns)-boolean-attributes$' -v -count=1 -timeout=5m
```

- A step sets `service` (`sqs` or `sns`) and, for SQS, `target` (the `X-Amz-Target` value). The suite signs it for that service without `x-amz-content-sha256` and POSTs it to `/`.
- `{name}` in a query, header, or body is the scenario's random `pail-diff-` name. The variables `{uploadId}`, `{queueUrl}`, `{queueArn}`, `{receiptHandle}`, `{messageId}`, `{topicArn}`, and `{subscriptionArn}` hold the latest value that a response returned. A response without a value keeps the earlier one. `{subscriptionArn}` ignores `pending confirmation` and `PendingConfirmation`.
- `{httpEndpoint}` differs by target. Against AWS it is a public URL that the maintainer owns, because AWS refuses internal endpoints. Against pail it is `https://127.0.0.1:1/pail`, so pail's confirmation posts never leave the machine. Responses mask either value as `{httpEndpoint}`.
- Recording creates only `pail-diff-` queues and topics, and deletes them afterward, also when a step fails.
- Scenarios never call `ListTopics` or `ListSubscriptions`, and call `ListQueues` only with `QueueNamePrefix`. Golden files never contain your other resources.

Record only these scenarios:

```bash
go test ./test/diff -record -run '^TestDiff/(sqs|sns)-' -v
```

The recording identity needs these actions, scoped to `pail-diff-*` resources where IAM allows it:

- SQS: `sqs:CreateQueue`, `sqs:GetQueueUrl`, `sqs:GetQueueAttributes`, `sqs:SetQueueAttributes`, `sqs:SendMessage`, `sqs:ReceiveMessage`, `sqs:DeleteMessage`, `sqs:ChangeMessageVisibility`, `sqs:PurgeQueue`, `sqs:TagQueue`, `sqs:UntagQueue`, `sqs:ListQueueTags`, `sqs:ListQueues`, and `sqs:DeleteQueue`.
- SNS: `sns:CreateTopic`, `sns:DeleteTopic`, `sns:GetTopicAttributes`, `sns:SetTopicAttributes`, `sns:Subscribe`, `sns:ConfirmSubscription`, `sns:Unsubscribe`, `sns:ListSubscriptionsByTopic`, `sns:GetSubscriptionAttributes`, `sns:SetSubscriptionAttributes`, `sns:Publish`, `sns:TagResource`, `sns:UntagResource`, and `sns:ListTagsForResource`.

A recording makes a few dozen SQS and SNS requests, well inside the free tier.

`sqs-queue-basics/list-queues` can flap, because `ListQueues` right after `CreateQueue` is eventually consistent. Record it again if it does.

`sqs-queue-basics/receive-message` can come back empty on a standard queue. A step that uses a variable no earlier response set then stops the recording, instead of committing a wrong golden file. The failure names the previous step's status and error code.

The SQS API scenarios are:

- `sqs-auth-errors`: `ListQueues` with no credentials, an unknown key, a bad signature, and a skewed clock.
- `sqs-queue-basics`: queue lifecycle, send, receive, and delete.
- `sqs-message-attributes`: String, Number, and Binary attributes, and the `MessageAttributeNames` filter (`All`, an exact name, `prefix.*`, and none).
- `sqs-visibility`: visibility timeouts, receipt handles that are stale, deleted, or garbage, and `PurgeQueue`.
- `sqs-batches`: batch operations, partial failures, and batch validation errors.
- `sqs-errors`: queue name, attribute, size, and parameter errors, an unknown operation, malformed JSON, and tags.

Record the four newer scenarios with:

```bash
go test ./test/diff -record -run '^TestDiff/sqs-(message-attributes|visibility|batches|errors)$' -v
```

The recording masks `SenderId`, because it is the recording identity's IAM unique ID. The suite also drops the `Message` text of failed batch entries, which differs between servers.

The FIFO and dead-letter scenarios are:

- `sqs-fifo`: FIFO queue creation and its errors (`FifoQueue` changes, `FifoQueue` on a standard name), high-throughput attributes, send rules (missing group, missing deduplication ID, per-message delay), deduplication, group locking, and content-based deduplication with its `MessageDeduplicationId`.
- `sqs-dead-letter`: `RedrivePolicy` validation, a FIFO target for a standard source, `RedriveAllowPolicy` `denyAll` and `allowAll`, the move to the dead-letter queue, `DeadLetterQueueSourceArn`, and `ListDeadLetterSourceQueues`.
- `sqs-edge-cases`: a missing `QueueUrl`, `ReceiptHandle`, and `VisibilityTimeout`, list attribute values, non-object JSON bodies, `FifoQueue` `false` on a standard queue, a queue as its own dead-letter target, `RedriveAllowPolicy` shape errors, a malformed `Authorization` header, and a message over 1 MiB.
- `sqs-fair-queue`: FIFO attributes and `MessageDeduplicationId` on a standard queue, `MessageGroupId` on a standard queue, and what a receive returns for it.

Record them with:

```bash
go test ./test/diff -record -run '^TestDiff/sqs-(fifo|dead-letter|fair-queue)$' -v
```

The recording identity also needs `sqs:ListDeadLetterSourceQueues`.

The `sqs-receive-retries`, `sqs-receive-retry-empty`, and `sqs-receive-retry-validation` scenarios cover FIFO receive attempts.
They verify repeated tokens, changed parameters, empty selections, purge, message modifications, and validation on both queue types.
The retry scenario checks message identities and receive counts before normalization.
Record them with `direnv exec . go test ./test/diff -record -run '^TestDiff/sqs-receive-retr' -v -count=1`.

The SNS FIFO scenarios are `sns-fifo-attributes`, `sns-fifo-delivery`,
`sns-fifo-dedup-Topic`, and `sns-fifo-dedup-MessageGroup`.
They cover topic settings, validation, ordered FIFO delivery, raw delivery,
batch results, and deduplication observed through standard queues.
Their AWS recordings replay against pail. The delivery scenario also checks
duplicate identifiers, increasing sequence numbers, and envelope identifiers
before normalization masks their values. Raw delivery uses a separate subscription,
so AWS subscription-update propagation does not affect the recording.
Credentials are loaded through direnv. A maintainer can record them with:

```bash
direnv exec . go test ./test/diff -record -run '^TestDiff/sns-fifo-' -v -count=1 -timeout=5m
```

The SNS scenarios are:

- `sns-auth-errors`: `GetTopicAttributes` with no credentials, an unknown key, a bad signature, and a skewed clock.
- `sns-topic-basics`: create, read, publish to, and delete a topic, and the error for a deleted topic.
- `sns-topic-attributes`: attributes set at creation and later, idempotent and conflicting `CreateTopic`, invalid and FIFO topic names, tags, and `DeleteTopic` of a deleted topic.
- `sns-sqs-delivery`: a topic with an SQS subscription, in envelope, raw, and `MessageStructure` `json` delivery, with message attributes and `String.Array`.
- `sns-publish-batch`: `PublishBatch` successes, a partial failure, and the batch validation errors.
- `sns-errors`: `Publish` and `Subscribe` validation errors, a missing subscription, an unknown action, and a deleted topic.
- `sns-filter-policies`: filter policies in attribute and body scope, their validation errors and limits, `{}`, and the attribute order.
- `sns-filter-edge-cases`: `anything-but` on an absent attribute and on another type, `exists` `false` on a missing body path, body policies with `MessageStructure` `json`, and the key count of nested policies.
- `sns-edge-cases`: the attribute order of `GetTopicAttributes`, tag limits and tag errors for a missing topic, `MessageDeduplicationId` on a standard topic, a bad message attribute type, `PublishBatch` limits, `Unsubscribe` of a missing subscription, a FIFO queue endpoint, and `MessageGroupId` forwarded to SQS.
- `sns-delivery-policy`: topic and subscription `DeliveryPolicy` normalization, the effective policy of an HTTP subscription, and the validation errors.
- `sns-http-subscriptions`: HTTP endpoint errors, pending subscriptions, `ConfirmSubscription` errors, unsigned links, and `Unsubscribe` of pending and SQS subscriptions.

AWS delivers to an SQS queue only when the queue policy allows the topic. The `sns-sqs-delivery` scenario sets a policy that lets the service `sns.amazonaws.com` send when `aws:SourceArn` equals the topic ARN. pail does not enforce queue policies.

Record the four newer scenarios with:

```bash
go test ./test/diff -record -run '^TestDiff/sns-(topic-attributes|sqs-delivery|publish-batch|errors)$' -v
```

## KMS

The `kms-symmetric` scenario covers keys, aliases, tags, encryption context, data keys, reencrypt, and key states.
It uses AWS JSON 1.1 and the `kms` signing scope.
`{keyId}` and `{previousKeyId}` identify the latest two keys returned in metadata.
`{kmsCiphertext}` holds the latest ciphertext in memory.

The scenario checks decrypted payloads, data key lengths, and key ARN relationships before normalization.
Fixtures mask ciphertext, plaintext output, key material identifiers, and timestamps.
Scenarios never call `ListKeys` or unfiltered `ListAliases`, so recordings cannot expose unrelated keys or aliases.
Local deterministic replay covers the scenario. Its recorded AWS golden file replays all 25 steps against pail.

A maintainer can record it with:

```bash
direnv exec . go test ./test/diff -record -run '^TestDiff/kms-symmetric$' -v -count=1 -timeout=5m
```

Recording creates two KMS keys and one temporary alias.
It schedules the created keys for deletion with a seven-day waiting period, including cleanup after failures.
AWS does not support immediate key deletion. Key creation and cryptographic requests can incur charges.
The recording identity needs permission for the scenario's KMS operations and `kms:ScheduleKeyDeletion` for cleanup.
Review and commit the AWS recording separately; never generate a replacement golden file from pail.

The `kms-rotation` scenario checks rotation history, historical decryption, and rewrapping a data key.
It also checks deadlines after repeated enable requests and a change to the rotation period.
It compares the data-key bytes and material relationships before masking them.
Local deterministic replay covers this scenario. AWS recording polls for on-demand rotation for up to one minute.
The scenario creates one key and schedules it for deletion during cleanup.

A maintainer can record it with the following command.

```bash
direnv exec . go test ./test/diff -record -run '^TestDiff/kms-rotation$' -v -count=1 -timeout=5m
```

## Secrets Manager

The `secretsmanager-versions` scenario checks version creation, retries, and reads by name, ARN, stage, and ID. It verifies the synthetic string and binary values before masking them. The fixture also masks the ARN and timestamps.

The recorded AWS fixture and local deterministic replay cover all ten steps. To rerecord the fixture, a maintainer can run:

```bash
direnv exec . go test ./test/diff -record -run '^TestDiff/secretsmanager-versions$' -v -count=1 -timeout=5m
```

Recording creates one random `pail-diff-` secret. Cleanup schedules deletion only for the ARN returned by the successful create, with a seven-day recovery window. The AWS identity needs `secretsmanager:DeleteSecret` for cleanup.

## EventBridge

The `eventbridge-rules` scenario covers bus and rule lifecycle, exact event pattern matching, and mixed-entry publishing.
It verifies bus and rule ARNs and event IDs before masking account IDs, timestamps, and random IDs.
The scenario creates one random custom bus and one rule. The recorder cleans up only the resources it created.

Local deterministic replay runs without an AWS golden file. A maintainer can record the AWS responses with the following command.

```bash
direnv exec . go test ./test/diff -record -run '^TestDiff/eventbridge-rules$' -v -count=1 -timeout=5m
```

## STS

The `sts-caller-identity` scenario sends a signed `GetCallerIdentity` request.
It checks that the account matches the caller ARN and that the response request IDs match.
Normalization masks the account ID, caller ARN, and caller user ID.
Replay compares pail with the recorded AWS response.

To record the AWS response, a maintainer can run:

```bash
go test ./test/diff -record -run '^TestDiff/sts-caller-identity$' -v
```

## Cognito password sign-in

`TestCognitoInitiateAuth` covers `USER_PASSWORD_AUTH` and wrong passwords.
It checks both JWT signatures against the issuer's JWKS and verifies the issuer, subject, client, and token use.
The golden file contains normalized claims and status codes. It omits credentials, raw tokens, and error messages.
Local checks run even before an AWS golden file exists.

For an approved AWS recording, use a dedicated `us-east-1` pool with the original Cognito issuer.
Use a synthetic, confirmed user without MFA.
The app client must allow `USER_PASSWORD_AUTH` and use the default one-hour token lifetime.
Use a public app client with no client secret.
Set `COGNITO_DIFF_POOL_ID`, `COGNITO_DIFF_CLIENT_ID`, and `COGNITO_DIFF_USERNAME`.
Set `COGNITO_DIFF_PASSWORD` through your approved secret source.

```bash
go test ./test/diff -record -run '^TestCognitoInitiateAuth$' -v -count=1 -timeout=5m
```

The recording calls `InitiateAuth` and reads JWKS for that pool.

`TestCognitoMockSignIn` exercises pail's account picker locally.
It covers account selection, cancellation, PKCE, single-use codes, and JWT signatures.

## Live SNS HTTPS callbacks

`TestSNSHTTPDelivery` receives callbacks through a dedicated HTTPS endpoint.
Its `sns-http-live-*` fixtures cover signatures 1 and 2, envelopes, headers,
raw messages, typed attributes, subjects, HTTPS JSON selection, and filtering.
They also cover unsigned confirmation, unsubscribe and restoration, authenticated
unsubscribe, HTTP errors, redirects, retry exhaustion, and recovery.

Local replay creates a loopback HTTPS receiver and never uses the public URL:

```bash
go test ./test/diff -run '^TestSNSHTTPDelivery$' -v
```

Recording requires a public HTTPS URL that forwards requests to a local listener.
For example, start a temporary tunnel in another terminal:

```bash
cloudflared tunnel --url http://127.0.0.1:18786
```

Pass its HTTPS URL to the recording command:

```bash
direnv exec . go test ./test/diff -record -run '^TestSNSHTTPDelivery$' \
  -sns-http-public-url=https://YOUR-TEMPORARY-HOST \
  -sns-http-listen=127.0.0.1:18786 -v -count=1 -timeout=15m
```

The listener accepts callbacks only on random test paths. It exposes no control API.
It limits request bodies, headers, callback storage, and request durations.
Stop the temporary tunnel after recording. The test closes its listener and deletes
only the temporary `pail-diff-*` topics and queues it created.

The suite verifies signatures and identifier relationships before normalization.
Certificate and action links must name the expected target. Certificate requests
never follow redirects. Tokens remain in memory and are masked before recording.
Subscription attributes are compared by key and value, independent of XML entry order.

Retry timings are logged for diagnosis, not stored as exact golden values.
Callback waits are bounded. Dead-letter polling allows two minutes for AWS delivery.
Filter exclusion uses an accepted barrier message and a five-second observation window.
Permanent errors and redirects use a five-second quiet window; this is a bounded
observation, not proof that AWS can never deliver a duplicate later.

Retry exhaustion cases verify dead-letter payloads. Permanent HTTP error redrive
arrival remains unverified against AWS; local redrive tests cover pail's behavior.
Live transport uses HTTPS. Existing local tests cover the shared HTTP delivery path.
Nonlinear backoff, throttling rates, and the default long retry schedule remain outside
this comparison.

## What is compared

- The status code.
- The S3 error `Code`. The error `Message` and diagnostic fields are not compared.
- A fixed list of headers, in `normalize_test.go`, and the headers that a step names in `compare`. `Last-Modified`, `x-amz-request-id`, and `x-amz-id-2` are compared for presence only.
- Request IDs on empty `400` responses for literal `..` path segments are ignored; AWS front ends vary in sending them.
- `Content-Length` only for object data. XML formatting and error messages differ between servers.
- The body. Successful object reads are compared byte for byte, including XML content. A body that is not valid UTF-8 is stored as base64. Protocol XML is compared element by element. This includes `GET ?tagging` and `GET ?attributes` responses, which have no XML `Content-Type` header. Values that change on every run, such as dates, owner IDs, upload IDs, continuation tokens, and the `Location` URL of a completed upload, are compared for presence only. Bucket names in protocol responses become `{bucket}`.
- SQS JSON bodies become sorted `path: value` lines, with array indexes such as `Messages[0].Body`. An error keeps only its `__type`. Values that change on every run, such as `ReceiptHandle`, `SenderId`, and timestamps, are compared for presence only.
- An SQS message body that holds an SNS `Notification` or `SubscriptionConfirmation` envelope is flattened into a nested object, such as `Messages[0].Body.Message: hello`. The keys `Signature`, `SigningCertURL`, `Timestamp`, `UnsubscribeURL`, `SubscribeURL`, and `Token` are compared for presence only, and so is the `MD5OfBody` of such a message. `MessageId`, `TopicArn`, `Type`, `Subject`, `Message`, `SignatureVersion`, and `MessageAttributes` stay compared.
- The `Message` of a failed SNS batch entry is dropped, as for SQS.
- In SQS and SNS bodies, the endpoint, the scenario name, UUIDs, and 12-digit account IDs become `{endpoint}`, `{name}`, `{uuid}`, and `{account}`. An SNS `ErrorResponse` keeps its `Type` and `Code`.
- `x-amzn-query-error` by value, and `x-amzn-RequestId` for presence only. SQS and SNS steps never compare `Content-Length`.

## Known differences

`testdata/known-diffs.txt` lists accepted differences, one per line:

```text
<scenario>/<step> <field> <reason, with an issue link>
```

`<field>` is `status`, `body`, or `header:<Name>`, as the failure message prints it. An unlisted difference fails the test. A listed difference that no longer occurs also fails, so the list stays current.

## Pending steps

`testdata/pending.txt` lists steps recorded before pail implements them, one per line:

```text
<scenario>/<step> <reason, with an issue link>
```

Replay tolerates differences in a pending step, and logs them when you run `go test -v`. A difference in any other step still fails, so the steps that already work stay checked. Once a pending step has no unlisted difference, the test fails until you remove its line. A line that names no step also fails.

Use `pending.txt` for behavior pail will implement, with the issue that implements it. Use `known-diffs.txt` for accepted, permanent differences.

## Add a scenario

1. Add the scenario to `scenarios()`. Use a new bucket per scenario, and delete what you create. A step can write `{name}` or a variable such as `{uploadId}` in its query, headers, or body. See [SQS and SNS](#sqs-and-sns) for the variables. `{uploadId}` stands for the ID that the latest `CreateMultipartUpload` step returned.
2. Record it against AWS.
3. Run replay. For each step that differs, fix pail, add the step to `pending.txt` with the issue that will implement it, or list the accepted difference in `known-diffs.txt`.
4. Commit the golden file together with its `pending.txt` and `known-diffs.txt` lines, so CI stays green.
