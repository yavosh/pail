# EventBridge event buses

Implement the local event bus in [issue #106](https://github.com/yavosh/pail/issues/106).

1. Route AWS JSON 1.1 requests to the EventBridge handler and validate SigV4.
2. Store event bus, rule, and target changes in one atomic commit.
3. Use one exact-value matcher for `TestEventPattern` and `PutEvents`.
4. Reuse SQS and SNS delivery after taking a snapshot of matched targets.
5. Verify routing and persistence with SDK tests and an isolated differential scenario.

The S3 notification and SNS tests cover existing delivery paths that share the server adapter.
Exercise mixed event batches, disabled rules, removed targets, and delivery errors in the SDK tests.
Schedules, retries, FIFO targets, and S3 integration are follow-up work.
