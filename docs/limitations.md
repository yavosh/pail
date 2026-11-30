# Limitations

Use pail only for local development and testing.
For setup, see the [quickstart](../README.md#quickstart).

- It has no clustering, replication, or multi-tenant support.
- It serves one access key pair and one region.
- The [browser console](configuration.md#browser-console) is read-only. It displays queue counts and secret metadata.
- HTTPS loads the certificate and key at startup. Restart pail to load replacements.
- S3 event notifications go to SQS queues and SNS topics only, not to Lambda or EventBridge. See [Event notifications](s3-compatibility.md#event-notifications).
- EventBridge supports application events and exact-match rules. Schedules, FIFO targets, delivery retries, archives, and cross-account routing are unavailable. [EventBridge compatibility](eventbridge-compatibility.md)
- It has no MFA Delete, bucket policies, or storage tiers. S3 stores encryption, storage class, and website redirect settings without encrypting, archiving, or locking objects.
- Unsupported S3 operations fail with `501 NotImplemented`.
- KMS supports customer-managed symmetric encryption keys. Asymmetric keys, HMAC keys, grants, imported keys, attestation, and external stores are unsupported.
- KMS stores key policies without enforcing them or checking policy lockout. It uses the configured account credentials for access.
- KMS key material is stored locally in an unencrypted file with owner-only permissions. It has no HSM protection.
- KMS ciphertext works only with the pail data directory that owns its key. It cannot be exchanged with AWS KMS.
- KMS does not yet encrypt S3 objects, SQS messages, or SNS messages. See [KMS compatibility](kms-compatibility.md).
- Secrets Manager supports creating, describing, reading, and updating secrets. Scheduled rotation, deletion and recovery, replication, and IAM policy enforcement are unavailable. [Secrets Manager compatibility](secrets-manager-compatibility.md)
- STS serves `GetCallerIdentity` for the configured access key pair. Role assumption and temporary credentials are unsupported. [STS compatibility](sts-compatibility.md)
- Cognito supports startup-configured user pools, password sign-in, and browser sign-in through OIDC or a local test account picker. Signup, MFA, refresh tokens, and identity pools are unsupported. [Cognito compatibility](cognito-compatibility.md)
- SQS messages live in memory and are lost when pail restarts. Queue definitions persist.
- SQS FIFO queues don't model high-throughput quotas. Receive retry state is limited to 10,000 active attempts per queue and resets on restart. Dead-letter queues move a message on the next receive, not in the background.
- SQS uses the AWS JSON protocol only, which current SDKs and the AWS CLI send. It doesn't support the legacy query protocol.
- Standard SNS topics reject capitalized disabled FIFO attributes; use lowercase `false`.
- SNS delivers to SQS queues and to HTTP and HTTPS endpoints. It supports subscription filter policies on message attributes and on the message body. FIFO topics deliver only to SQS queues. It has no SMS, email, Lambda, or mobile push.
- SNS subscription dead-letter policies persist, but pending deliveries and dead-letter messages do not. SQS delivery failures redrive immediately; pail does not reproduce AWS’s extended SQS retry schedule.
- SNS FIFO deduplication and sequence numbers reset on restart. Message archiving, replay, and throughput quotas are unsupported.
- Live SNS callback coverage uses HTTPS and a short custom retry policy. Default and nonlinear retry timing, throttling, and permanent HTTP-error dead-letter arrival remain unverified against AWS.
- SNS signs standard-topic notifications with pail's own certificate, which pail serves at `/_pail/sns/signing-cert.pem`. A verifier that requires an `amazonaws.com` host rejects it.
