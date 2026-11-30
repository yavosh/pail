# Secrets Manager

Implement the four SDK operations in [issue #105](https://github.com/yavosh/pail/issues/105).

1. Route Secrets Manager traffic through the server and authenticate it with SigV4.
2. Store one encrypted record per secret. Commit ciphertext and staging-label changes together.
3. Wrap per-version data keys with the local default key or a caller-selected KMS key.
4. Test the SDK and CLI, version transitions, retry behavior, storage failures, and restart persistence.
5. Add a differential scenario with synthetic inputs and masked values.

The existing S3, SQS, SNS, KMS, STS, and Cognito suites cover shared routing and startup paths.
Exercise bad credentials and malformed requests on the new route.
Deletion and recovery, scheduled rotation, replication, and IAM policy enforcement are follow-up work.
