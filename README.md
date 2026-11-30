# pail

[![Greptile: The War on Bugs](https://www.greptile.com/badge.svg)](https://www.greptile.com/?utm_source=oss_badge&utm_medium=readme&utm_campaign=greptile_for_open_source)

pail is a lightweight AWS simulator written in pure Go for **local development and testing only**.
It supports S3, SQS, SNS, EventBridge, KMS, Secrets Manager, STS `GetCallerIdentity`, and optional Cognito user pools.
Use the AWS CLI or an AWS SDK to send requests over HTTP or HTTPS.
Use the optional [browser console](docs/configuration.md#browser-console) to browse local service resources.
See the [limitations](docs/limitations.md).

## Supported services

This README describes the `main` branch. For a tagged version, check the [release notes](https://github.com/yavosh/pail/releases).

| Service | What you can test | Compatibility |
| --- | --- | --- |
| Amazon S3 | Object storage on disk, versioning, multipart uploads, presigned URLs, and event notifications. | [S3 compatibility](docs/s3-compatibility.md) |
| Amazon SQS | Standard and FIFO queues, dead-letter queues, and FIFO receive retries. | [SQS compatibility](docs/sqs-sns-compatibility.md#sqs) |
| Amazon SNS | Standard and FIFO topics, delivery to SQS, and signed HTTP and HTTPS notifications from standard topics. | [SNS compatibility](docs/sqs-sns-compatibility.md#sns) |
| Amazon EventBridge | Event buses, exact-match rules, and delivery to standard SQS queues and SNS topics. | [EventBridge compatibility](docs/eventbridge-compatibility.md) |
| AWS KMS | Symmetric encryption, data keys, automatic and on-demand key rotation, and data key rewrapping. | [KMS compatibility](docs/kms-compatibility.md) |
| AWS Secrets Manager | Create, describe, read, and update encrypted secrets with version staging. | [Secrets Manager compatibility](docs/secrets-manager-compatibility.md) |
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

- **Go.** With Go 1.27.4 or later, run `go install github.com/yavosh/pail/cmd/pail@latest`.
  Then [start the binary](docs/configuration.md#run-a-binary).
- **Release binaries.** Download a binary from the [pail releases](https://github.com/yavosh/pail/releases).
  Then [start the binary](docs/configuration.md#run-a-binary).
- **Source.** Follow the steps to [build from source](docs/configuration.md#build-from-source).
- **Docker Compose.** Follow the steps to [run pail with Docker Compose](docs/configuration.md#docker-compose).

## Configure clients

Set up your AWS CLI or SDK and try service examples. See [Client setup](docs/client-setup.md).

## Supported operations

For operation lists and AWS compatibility details, follow the links in [Supported services](#supported-services).

## Configuration

For command-line flags, authentication, HTTPS, and container settings, see [Server configuration](docs/configuration.md).

## Development

See the [build and development commands](AGENTS.md#build-and-development-commands), [Go code style](docs/code-style.md), and [storage layout](docs/storage.md).

## License

pail uses the [MIT License](LICENSE).
