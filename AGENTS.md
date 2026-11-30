# AGENTS.md

Guidance for coding agents working in this repository.

## Project overview

pail is a small AWS-compatible server written in pure Go. HTTP and optional HTTPS listeners serve S3, SQS, SNS, EventBridge, KMS, Secrets Manager, STS, and optional Cognito user pools. It targets local testing and personal projects. The goal is AWS API compatibility, not scale.

## Build and development commands

```bash
make build           # CGO_ENABLED=0 local build
go run ./cmd/pail --access-key dev --secret-key devsecret   # run the server; flags fall back to PAIL_* variables
./pail --version                                       # build identity
./pail --healthcheck                                   # exit 0 when pail at --addr answers /_pail/health; needs no keys
make docker          # docker build -t pail:dev; CI builds and runs the image in the docker job
make test            # go test -race ./...
make fmt             # go fmt and goimports
go test ./test/      # aws-sdk-go-v2 tests against an in-process pail, path-style and virtual-hosted
go test ./test/diff  # replay the AWS golden files against pail; see test/diff/README.md
make lint            # golangci-lint
make smoke           # build and run client smoke tests
specs/check.sh       # TLA+ models of internal/store; needs Java and tla2tools.jar (specs/S3Versions.md)
make build && PYTHON="uv run --with boto3==1.42.97 python" scripts/smoke.sh   # AWS CLI and boto3 against a real pail
```

`make smoke` requires the AWS CLI and a Python environment with Boto3.
CI runs the same checks in the `smoke` job.

## Architecture

### Design principles

- **Pure Go, zero CGO**: The binary must compile with `CGO_ENABLED=0`.
- **API compatibility over scale**: Match the AWS behavior that clients depend on. Do not add complexity for throughput or clustering.

## Go conventions

- Go 1.27.4 or later. Use `log/slog` for logging, never `log.Printf`. Log through the package's `clog*` helper, never a package-level `slog.Info`: every line carries a `component` naming its subsystem, and `forbidigo` enforces it. The helper lives in the package's `component.go`, for example `func clogServer() *slog.Logger { return slog.With("component", "server") }`.
- Prefer the standard library. Put all packages under `internal/`.
- Wrap errors with `fmt.Errorf("context: %w", err)`. Error strings are lowercase with no trailing punctuation. Add sentinel errors only when a caller needs `errors.Is`.
- Pass `context.Context` as the first parameter.
- Import order: stdlib, third-party, then `github.com/yavosh/pail`. goimports enforces this.
- Write table-driven tests with the stdlib `testing` package only. Use `t.Helper()` and `t.Cleanup`. Failures report input, got, and want.
- Time-dependent tests use `testing/synctest`, not sleeps. HTTP endpoints inside a bubble use `httptest.NewTestServer`; its in-memory network is the only one `synctest` can see.
- Comments are 2 to 3 lines at most. State the one non-obvious thing and stop.
- Every long-lived goroutine takes a `context.Context` or a stop channel, and the starter stops it. Prefer synchronous functions.
- Bind the HTTP and optional HTTPS listeners before serving. They share one router, engines, and shutdown deadline. Listener failures close established connections before releasing storage.
- `--console-addr` adds a separate HTTP origin for the embedded Preact console. Keep AWS object responses off that origin. Share the engines and server shutdown with the other listeners. The console uses signed read requests and the browser stores its credentials.
- Accept interfaces, return structs. Define an interface in the package that consumes it. Shared backend contracts, such as `vfs.FS`, are the exception: every backend must return the same types, so they live in a neutral package, like `io/fs`.
- Indent error flow. No `else` after `return`. No naked returns. Don't panic outside `main` or `init`.
- Use one short receiver name per type. Never mix value and pointer receivers.
- Initialisms keep their case: `bucketID`, `URL`, `ETag`.
- `main()` is a few lines: it parses flags, sets up a signal context, and calls `run(ctx, ...) error`.
- HTTP handlers: register routes in one place, do setup at construction, and declare request and response types next to the handler. When middleware or auth is part of what you verify, test the route through `httptest.NewTestServer` and the real mux.
- S3 requests bypass `http.ServeMux`, because it redirects paths that are not clean, such as `a//b`, and those are valid keys. `internal/s3api` routes them from one operation table. `ServeMux` serves only pail's own `/_pail/` endpoints.
- `internal/server/router.go` routes requests by SigV4 credential scope to the SQS, SNS, EventBridge, KMS, Secrets Manager, and STS handlers. Unsigned `AmazonSQS.*`, `AWSEvents.*`, `TrentService.*`, and `secretsmanager.*` targets reach their service's authentication handler. An unsigned `GET /` whose query has `Action=ConfirmSubscription` or `Action=Unsubscribe` also goes to SNS; the router reads only the query. Everything else, including other unsigned requests, goes to `internal/s3api`.
- `internal/stsapi` serves AWS Query `GetCallerIdentity`. It verifies the configured static credentials and returns identity fields derived from the shared account ID.
- `internal/kms` holds persistent symmetric keys and aliases. `internal/kmsapi` serves AWS JSON 1.1 with `TrentService` targets. Key state and cryptographic operations share one mutex. Commit `kms/state.json` through `CreatePrivateTemp` before publishing changes in memory. Authenticate ciphertext metadata and canonical encryption context. Expire scheduled deletions lazily. Key policies are stored without enforcement. See `docs/kms-compatibility.md` and `docs/storage.md`.
- KMS rotation retains earlier material in an append-only generation list. Resolve v1 ciphertext to generation zero. Authenticate the generation in v2 headers. Process due rotations lazily under the engine mutex.
- `internal/secretapi` serves Secrets Manager over AWS JSON 1.1. `internal/secret` encrypts each version with a KMS-wrapped data key. Bind the encrypted value and wrapped key to the secret ARN and version ID. Commit metadata and ciphertext through `CreatePrivateTemp` before publishing stage changes. Keep plaintext values out of logs and fixtures.
- `internal/eventsapi` serves EventBridge over AWS JSON 1.1. `internal/eventbridge` persists buses, rules, and targets together. Use the same matcher for `TestEventPattern` and publishing. Snapshot targets before releasing the EventBridge mutex, then call the queue and topic engines.
- `--cognito-config` enables `internal/cognito`. Reserve each pool's auth hostname for Cognito, including its discovery and OAuth paths. Requests on other hosts keep their existing routes. Use the configured issuer for discovery and token claims. Persist signing keys through `CreatePrivateTemp`. Keep browser transactions bounded, expire them lazily, and redeem authorization codes once. See `docs/cognito-compatibility.md`.
- Cognito `mock_provider` enables the account picker for a test pool. It is mutually exclusive with `provider`. Require the browser transaction cookie before accepting an account choice or cancellation.
- `internal/snsapi` serves the SNS query protocol and follows the `internal/sqsapi` patterns: one operation table, one response writer, one error table, request IDs, an access log, and a body cap. `internal/topic` holds topics and subscriptions. Definitions persist under `sns/topics/` and `sns/subscriptions/`, and the signing key and certificate live under `sns/`. `Publish` sends to the queue engine after it releases the engine mutex, and a failed delivery is logged, not returned. Never call the queue engine while you hold that mutex.
- SNS FIFO topics require `.fifo` names and `FifoTopic=true`. `internal/topic/fifo.go` holds transient deduplication and sequence state. `Engine.fifoPublish` serializes FIFO publishes through queue delivery. A publish can be canceled while it waits; after it records the deduplication ID, delivery ignores cancellation. Keep `e.mu` released while signing and calling SQS. FIFO envelopes have no signature fields, and FIFO batch validation runs before any entry is delivered. FIFO subscriptions accept SQS queues only; standard topics still reject FIFO queues. S3 notifications reject FIFO topics and queues.
- SNS subscription `RedrivePolicy` validation lives in `internal/topic/redrive.go`. Preserve policy text and distinguish omitted values from empty strings. Snapshot the target at publish time, and call the queue engine only after releasing the topic mutex. Redrive failed notifications once; never redrive confirmations or shutdown cancellation.
- `internal/topic/filter.go` validates a subscription filter policy when it is set. `Publish` matches it under the engine mutex, before it signs or delivers.
- `internal/server` runs `topic.Engine.RunDeliveries` next to the lifecycle worker and stops it before it closes storage. `Publish` queues HTTP and HTTPS deliveries and never sends them while it holds the engine mutex.
- `internal/topic/policy.go` validates and normalizes `DeliveryPolicy` and derives a subscription's effective policy. `runJob` in `http.go` follows it: retry delays, a per-subscription throttle, and the `Content-Type`. Pending subscriptions expire after `tokenTTL`; `Engine.lock` sweeps them, so no goroutine runs for expiry. An unsigned `Unsubscribe` of an HTTP subscription keeps restore data in memory and posts an `UnsubscribeConfirmation`. Sign only after you release `e.mu`.
- `--sns-tls-skip-verify` reaches the topic engine through `topic.WithTLSSkipVerify`. Default off.
- `s3api.Options.Internal` maps `ServeMux` patterns to handlers on the `/_pail/` mux. `internal/server/router.go` uses it to serve `GET /_pail/sns/signing-cert.pem`, so s3api never imports the topic package.
- `s3api.Options.Notifier` delivers S3 event notifications. The interface is defined in `internal/s3api/notification.go` (`Exists` and `Deliver`, by ARN), so s3api imports neither the queue nor the topic package. `internal/server/router.go` implements it over the queue and topic engines. A nil Notifier makes a configuration with a destination answer 501. Handlers call `h.notify` after the store write returns, so no store lock is held, and it never runs while a queue or topic engine mutex is held. A failed delivery is logged and never fails the S3 request.
- `internal/queue` holds SQS queues. Definitions persist under `sqs/queues/` in the data directory; messages live in memory. Visibility, delay, and retention are evaluated lazily, so the engine runs no goroutine. Long polls wait on a per-queue wake channel, and `StopWaiters` releases them at shutdown. A name that ends in `.fifo` makes a FIFO queue: `take` skips groups with an in-flight message, and `Send` deduplicates for 5 minutes. `take` also moves a message that reached `maxReceiveCount` to its dead-letter queue, under the one engine mutex.
- SQS and SNS boolean attributes validate without case sensitivity and normalize to lowercase before storage or idempotency checks. Standard SNS topics accept disabled FIFO attributes only as lowercase `false`. Keep FIFO type checks consistent. Reject numeric and whitespace-padded values.
- `http.Server.RegisterOnShutdown` calls `queue.Engine.StopWaiters`, so long polls end before `Shutdown`'s deadline.
- `internal/queue/receive_retry.go` tracks FIFO receive attempts under the engine mutex. Records expire after five minutes and reference message IDs, never bodies. Validate every reference before resetting visibility. Empty selections become invalid at their original visibility deadline; retries do not extend it. Purge clears attempts; cancellation must not create one. Keep the per-queue bound and AWS retry scenarios in step with changes.
- `golangci-lint` enforces much of this (revive, nakedret, bodyclose, containedctx, usetesting, noctx, modernize, errorlint). For noctx, use `ExecContext`, `DialContext`, `HandshakeContext`, and `httptest.NewRequestWithContext`.
- Write Go 1.27 idioms, not their older equivalents. `modernize` and `errorlint` catch most of this in CI, and `go fix -stringsbuilder=false ./...` applies the mechanical half. The rest is on you: `errors.Is` and `errors.AsType[T]` over `==` and type assertions, `errors.Join` for accumulated errors, `cmp.Or` for fallback chains (every argument is evaluated, so no side effects), typed `atomic.Bool` and `atomic.Pointer[T]` over `atomic.Value`, `sync.OnceValue` over a `sync.Once` plus a result variable, `slices.Sorted(maps.Keys(m))` for deterministic map output, `new(v)` over a temporary variable taken by address, and method-aware `ServeMux` patterns with `r.PathValue`.
- Never use `time.Tick`. It cannot be stopped, which breaks the goroutine-lifetime rule above. Use `time.NewTicker` and `Stop` it.
- Before you write or review Go code, read [`docs/code-style.md`](docs/code-style.md). It lists the external style guides these rules come from (Effective Go, Google Go Style, modern Go idioms, Dave Cheney, Mat Ryer). Where this list is silent, follow those guides.

## Versioning

- The current version of a key, or its delete marker, always lives in `objects/<sha256(key)>.json`. Noncurrent versions and markers live in `versions/<sha256(key)>/<versionID>.json`; `null.json` is the null version. A bucket that was never versioned uses no `versions/` path, and its responses must not change.
- Every transition runs under the key lock in `store.install` or `store.deleteVersion`. Write the new file before you remove the old one: a write saves the old current record under `versions/` before it replaces `objects/`, and a permanent delete writes the promoted record to `objects/` before it removes the old files. A key with any version always has an `objects/` file.
- `lookupLocked` and `keyVersions` read a key's version files under the key lock. Never read `objects/` and `versions/` for one key in separate steps without it: a promotion and a write can move a version between them. `specs/S3Versions.tla` checks this; update it and `specs/check.sh` results with any new transition.
- `record.Seq` orders versions. A version ID is the hex of `Seq` plus random bytes. `store.Open` calls `recoverVersions` to drop duplicates and orphans that a crash leaves. Keep that function in step with any new transition.
- A key has at most one null version. A suspended write replaces it, wherever it lives.
- Versioning state is the `versioning` bucket configuration (`Status`). It never returns to unset. `checkVersionID` in `internal/s3api/route.go` is the one place that validates a `versionId` format. The store decides whether the version exists.
- A delete marker satisfies `errors.Is(err, store.ErrNoSuchKey)` through `*store.DeleteMarkerError`. Read paths add the marker headers with `writeReadError`.
- Lifecycle expiration of a versioned key adds a delete marker through `install`, under the exclusive bucket lock and the key lock.

## Bucket settings and browser uploads

- `internal/tag` holds tags and their limits. Object tags persist in `store.ObjectOptions.Tags` with the metadata, and `store.PutObjectTags` changes only them under the key lock. Bucket tags persist as the `tagging` bucket configuration. A lifecycle tag filter matches through `tag.Has`.

- `internal/s3api/configuration.go` validates CORS and lifecycle XML and checks request checksums.
- Bucket configurations persist atomically in `internal/store/configuration.go`.
- `internal/lifecycle` holds expiration and multipart cleanup rules. The server owns the cleanup worker and stops it before closing storage.
- Lifecycle cleanup holds the bucket lock exclusively. It reads current metadata before deleting eligible objects, and it holds each key's lock while it changes that key.
- `internal/acl` holds ACL documents. Object ACLs travel with metadata through uploads and multipart completion.
- ACL grants use the literal `xsi:type` prefix in responses because SDK decoders require it.
- `internal/account` holds the one account ID that S3, SQS, SNS, KMS, and STS share. `expectedOwner` in `internal/s3api/handler.go` checks `x-amz-expected-bucket-owner` for every bucket request before the operation runs. Call `checkExpectedOwner` for other owner headers, such as `x-amz-source-expected-bucket-owner`.
- `CopyObject` sets `PutOptions.IfMatch` and `IfNoneMatch` through `writeConditions`, so the store evaluates destination conditions with the write.
- Anonymous overwrites check ownership again under the object lock before committing.
- Anonymous GET and HEAD check the ACL from the metadata snapshot used for the response.
- Conditional deletes read current metadata under the object lock and hold it through deletion. `store.DeleteOptions.IfMatch` distinguishes an absent condition from an empty one. Single deletes use `If-Match`; batch deletes use each XML `ETag` and preserve errors in `Quiet` mode.
- `internal/sigv4/post.go` verifies signed form policies. The file arrives last, and size checks finish before storage commits.
- pail enables ACLs unless a bucket has `BucketOwnerEnforced` ownership controls (`internal/s3api/ownership.go`, stored as the `ownership` bucket configuration), and still authenticates one account. Storage transitions, version actions, and email grantees remain unsupported.

## Client tests

- SQS, SNS, and KMS tests use `p.sqsClient()`, `p.snsClient()`, and `p.kmsClient()`, not `forEachStyle`: addressing styles are S3-only. Keep SDK defaults, including SQS MD5 validation.
- Every S3 feature adds aws-sdk-go-v2 tests in `test/`. Use `forEachStyle`, so each test runs path-style and virtual-hosted.
- Keep the SDK's default settings, such as checksums. The harness sets them explicitly, because `s3.New` skips the config loader that would. It turns retries off, so a test sees the first answer. Any other change names the issue that removes the need.
- Use lowercase bucket names without dots. The SDK silently falls back to path-style for other names, so the virtual-hosted run would not test virtual-hosted routing.
- Send raw or presigned requests through `pail.httpClient`. It routes every host to the test server, with no DNS or proxy.
- The SDK sends `aws-chunked` uploads only over HTTPS. Use `startPailTLS` to test them; it serves `example.com`, which the `httptest` certificate covers. `forEachStyle` starts a plain-HTTP pail, so such a test loops over `styles` itself.
- Keep user metadata names lowercase on the wire. The boto3 smoke test checks casing that Go HTTP clients normalize.
- `scripts/smoke.sh` runs the AWS CLI and boto3 (pinned) against a real pail, with their default settings. Both script files isolate themselves from real AWS credentials and point every client at pail's endpoint. They unset `AWS_ENDPOINT_URL_SQS` and `AWS_ENDPOINT_URL_SNS` as part of that isolation. Keep that when you edit them. boto3 presigns URLs with its default client. Browser POST policies use an explicit SigV4 client.
- `internal/sigv4/sigv2.go` verifies SigV2 query signatures. Routing supplies the virtual bucket; canonical resources preserve path escapes and sort S3 subresources. SigV2 Authorization headers remain unsupported.
- aws-sdk-go-v2 is a test-only dependency. CI checks that `go list -deps ./cmd/pail` names no `aws` or `smithy` package.

## Release

- A `v*` tag runs `.github/workflows/release.yml`. It refuses a commit without a green `ci.yml` run, attaches Linux and macOS binaries to a GitHub release, and pushes `ghcr.io/yavosh/pail`.
- Images support Linux amd64 and arm64. Stable releases publish version tags without `v`, a major.minor tag, and `latest`.
- After the first image publish, open [package settings](https://github.com/users/yavosh/packages/container/pail/settings) and change visibility to **Public**. GitHub creates packages as private; repository visibility does not make them public. Verify an anonymous pull of `ghcr.io/yavosh/pail:latest` with an empty Docker configuration directory.
- Before you tag, check that the CI run on the commit is not cancelled (`cancel-in-progress` cancels a superseded run). Re-run a cancelled run first.
- The Dockerfile builds only `./cmd/pail` with `CGO_ENABLED=0` into a distroless static image. The image has no shell or `curl`, so its healthcheck is `pail --healthcheck`.
- Pin every action by SHA, with the version in a comment. Docker base images use floating `golang:1.27` and `gcr.io/distroless/static-debian12:nonroot` tags.

## Documentation

- Update `README.md`, `docs/s3-compatibility.md`, `docs/sqs-sns-compatibility.md`, `docs/limitations.md`, and `AGENTS.md` in the same PR as the change. Stale docs are a bug.
- `README.md` summarizes pail. Exact S3 behavior, limits, and AWS differences go in `docs/s3-compatibility.md`. What pail doesn't do goes in `docs/limitations.md`.
- Client setup and examples go in `docs/client-setup.md`. Server setup and settings go in `docs/configuration.md`.
- Exact SQS and SNS behavior goes in `docs/sqs-sns-compatibility.md`.
- Exact EventBridge behavior goes in `docs/eventbridge-compatibility.md`.
- Exact KMS behavior goes in `docs/kms-compatibility.md`. The standalone service does not enable S3, SQS, or SNS encryption.
- Exact Secrets Manager behavior goes in `docs/secrets-manager-compatibility.md`.
- Exact STS behavior goes in `docs/sts-compatibility.md`.
- Cognito configuration and behavior go in `docs/cognito-compatibility.md`.
- Storage paths and version transitions go in [`docs/storage.md`](docs/storage.md). Keep package comments short and link there.
- Follow the [Google developer documentation style guide](https://developers.google.com/style).
- Plan docs go in `docs/plans/YYYY-MM-DD-<slug>.md`, one per effort. `tasks/` is scratch, not the plan.

## Differential suite

- `test/diff` covers AWS S3, SQS, SNS, EventBridge, KMS, Secrets Manager, STS, and Cognito. It compares pail against AWS golden files when available. New service behavior adds a scenario there.
- Scenarios never call `ListBuckets`, `ListTopics`, or `ListSubscriptions`, and call `ListQueues` only with `QueueNamePrefix`. Golden files must not expose the account's other resources.
- KMS scenarios never call `ListKeys` or unfiltered `ListAliases` against AWS. Compare decrypted payloads and key relationships before masking ciphertext and data keys. Maintainer recording schedules only the created keys for deletion with a seven-day waiting period.
- The STS scenario verifies the ARN and account relationship. Mask the caller account, ARN, and user ID before writing the fixture.
- The Cognito recording uses a dedicated pool, public app client, and synthetic user. Verify token signatures and claim relationships before normalization. Keep credentials and raw tokens out of golden files.
- Compare successful object bodies byte for byte, including XML objects. Normalize only protocol XML, never stored object content.
- Never edit a golden file by hand. Record it with `go test ./test/diff -record`, which needs AWS credentials, so a maintainer runs it.
- AWS recording credentials are loaded by direnv. Agent shells must load that environment explicitly; do not inspect `.envrc` or print credentials. Record SNS FIFO fixtures with `direnv exec . go test ./test/diff -record -run '^TestDiff/sns-fifo-' -v -count=1 -timeout=5m`.
- A value that must differ between AWS and pail, such as an HTTP endpoint, is a per-target variable in the harness. AWS refuses internal endpoints, and pail must never post to a public one in tests.
- `TestSNSHTTPDelivery` records real HTTPS callbacks with explicit public-URL and loopback-listener flags. Local replay ignores those flags and uses a loopback TLS receiver. Verify signatures, trusted links, and identifier relationships before normalization. Never record confirmation tokens or raw signatures.
- Fix a difference in pail, or list it in `test/diff/testdata/known-diffs.txt` with a reason and an issue link.
- A feature PR removes its steps from `test/diff/testdata/pending.txt`. The PR is done when they pass.

## After opening a PR

GitHub runs Greptile on PRs. After opening a PR, check the Greptile review and its inline comments.
Batch related changes and review fixes into as few commits and pushes as practical to limit review costs.

When CI is green, review the diff adversarially across correctness, simplicity, code reuse, and security. Reuse existing helpers. Delete dead code that the change created. Fix real findings on the same branch. If there are none, say "no findings".

## Pre-push checklist

```bash
# Needs Go 1.27.4 and golangci-lint >= 2.15.0 for compatible Go export data support.
go fix -stringsbuilder=false ./...   # the one modernizer .golangci.yml rejects
goimports -w .
golangci-lint run ./...
go test ./... -race
govulncheck ./...    # not yet enforced in CI
```
