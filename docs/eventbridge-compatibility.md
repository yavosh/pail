# EventBridge compatibility

Use EventBridge to test application events and rule-based delivery.
Send AWS SDK or CLI calls to pail's endpoint with the configured access keys.
The API uses AWS JSON 1.1, `POST /`, and the `AWSEvents.<Operation>` target.
The SigV4 service name is `events`.

## Supported operations

| Resource | Operations |
| --- | --- |
| Event buses | `CreateEventBus`, `DescribeEventBus`, `DeleteEventBus` |
| Rules | `PutRule`, `DescribeRule`, `EnableRule`, `DisableRule`, `DeleteRule` |
| Targets | `PutTargets`, `ListTargetsByRule`, `RemoveTargets` |
| Events | `PutEvents`, `TestEventPattern` |

The default bus exists at startup. Operations that accept an optional bus use it when you omit the bus.
Rule and event operations accept a bus name or full ARN.
New rules are enabled by default. Updates replace the rule's properties and preserve its targets.
Bus, rule, and target configuration survives a restart. [Storage layout](storage.md#eventbridge-configuration)

## Event patterns

Put exact JSON values in arrays. An event matches when every pattern field matches one value in its array.
Patterns can match top-level fields, such as `source` and `detail-type`, and nested fields in `detail`.
Matching uses case-sensitive strings and exact JSON number representations.
Missing fields fail to match. Explicit JSON `null` matches a `null` pattern value.
An event array matches when one of its values matches.
pail treats dots in field names literally and rejects duplicate JSON keys.
`TestEventPattern` uses the same matcher as `PutEvents`.
Operators such as `prefix`, `numeric`, and `$or` are unsupported.

## Delivery

`PutEvents` accepts up to 10 entries. An entry needs `Source`, `DetailType`, and a JSON object in `Detail`.
The combined entry size must be less than 1 MiB. Source names starting with `aws.` are reserved.
Results follow request order. An entry for an unknown bus returns a successful result and is dropped.
Each rule can have up to five targets.

Attach standard SQS queues or standard SNS topics from the configured region and account.
Remove a rule's targets before deleting that rule. Delete a custom bus's rules before deleting the bus.
Each matching rule sends the EventBridge event envelope to its targets.
SQS receives the envelope as the message body. SNS publishes it as the message.
The envelope's `id` matches the `EventId` returned by `PutEvents`.
Delivery failures are logged separately from ingestion results.

## Limits

pail supports one account and one region. S3 integration, schedules, FIFO targets, event archives, replay, target input transformations, retries, and dead-letter queues are unavailable.
Partner buses, custom encryption, and IAM resource policy enforcement are unsupported.

For AWS API details, see the [Amazon EventBridge API reference](https://docs.aws.amazon.com/eventbridge/latest/APIReference/Welcome.html).
