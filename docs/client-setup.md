# Client setup

Start pail and configure the AWS CLI with the local example credentials and region from the [quickstart](../README.md#quickstart).
To configure an AWS SDK, use the same endpoint, access key pair, and region.

pail accepts any region in a signature. If you pass a location constraint to `CreateBucket`, use pail's configured region.
The default region is `us-east-1`.

## Set the AWS CLI endpoint

Set `AWS_ENDPOINT_URL` to use pail as the default endpoint in the current shell.

```bash
export AWS_ENDPOINT_URL=http://127.0.0.1:9000
```

Pass `--endpoint-url` to select the endpoint for a particular command.

```bash
aws --endpoint-url http://127.0.0.1:9000 s3 ls
```

## Configure S3 addressing

By default, pail accepts path-style URLs such as `http://127.0.0.1:9000/<bucket>/<key>`.
To use these URLs with an S3 SDK, enable path-style addressing in the client.

To use virtual-hosted-style addressing, start pail with `--domain localhost`.
Use `http://<bucket>.localhost:9000/<key>` and make sure the hostname resolves to pail.
See [S3 request compatibility](s3-compatibility.md#requests).

## Generate a presigned S3 URL

Use the `demo` bucket and `hello.txt` object from the [quickstart](../README.md#quickstart).

```bash
aws --endpoint-url http://127.0.0.1:9000 s3 presign s3://demo/hello.txt
```

## Upload an S3 object from a browser

Use a presigned form to upload directly from a browser to pail.
Create the `demo` bucket first as shown in the [quickstart](../README.md#quickstart).
Replace `https://app.example.com` with your application's origin in the following command.

1. Allow your application's origin and the `POST` method in the bucket's CORS rules.

   ```bash
   aws --endpoint-url http://127.0.0.1:9000 s3api put-bucket-cors --bucket demo --cors-configuration \
     '{"CORSRules":[{"AllowedOrigins":["https://app.example.com"],"AllowedMethods":["POST"],"AllowedHeaders":["*"]}]}'
   ```

2. On your backend, use an AWS SDK to create a presigned `POST` form. Sign the form policy with Signature Version 4.
3. Return the form's URL and fields to the browser.
4. In the browser, add the fields to a `FormData` object. Add the file last.
5. Send the form to the URL.

## Create an SQS queue

Use the same endpoint as S3. Pass it with `--endpoint-url` or set `AWS_ENDPOINT_URL_SQS`.

```bash
aws --endpoint-url http://127.0.0.1:9000 sqs create-queue --queue-name demo
```

For FIFO queues, receive retries, redrive policies, and queue URLs, see [SQS compatibility](sqs-sns-compatibility.md#sqs).

## Create an SNS topic

Use the same endpoint as S3. Pass it with `--endpoint-url` or set `AWS_ENDPOINT_URL_SNS`.

```bash
aws --endpoint-url http://127.0.0.1:9000 sns create-topic --name demo
```

For subscription protocols, FIFO topics, and delivery and filter policies, see [SNS compatibility](sqs-sns-compatibility.md#sns).

## Create a KMS key

Use the same endpoint as S3. Pass it with `--endpoint-url` or set `AWS_ENDPOINT_URL_KMS`.

```bash
aws --endpoint-url http://127.0.0.1:9000 kms create-key --description demo
```

For key operations and encryption behavior, see [KMS compatibility](kms-compatibility.md).

## Send an EventBridge event

This example uses the default region, `us-east-1`.

```bash
endpoint=http://127.0.0.1:9000
aws --endpoint-url "$endpoint" sqs create-queue --queue-name events-demo
aws --endpoint-url "$endpoint" events put-rule --name events-demo \
  --event-pattern '{"source":["demo.app"]}'
aws --endpoint-url "$endpoint" events put-targets --rule events-demo \
  --targets Id=queue,Arn=arn:aws:sqs:us-east-1:000000000000:events-demo
aws --endpoint-url "$endpoint" events put-events \
  --entries '[{"Source":"demo.app","DetailType":"created","Detail":"{}"}]'
```

For bus and rule behavior, see [EventBridge compatibility](eventbridge-compatibility.md).

## Read a test secret

```bash
aws --endpoint-url http://127.0.0.1:9000 secretsmanager create-secret \
  --name demo/config --secret-string 'sample-value'
aws --endpoint-url http://127.0.0.1:9000 secretsmanager get-secret-value \
  --secret-id demo/config --query SecretString --output text
```

For version and key behavior, see [Secrets Manager compatibility](secrets-manager-compatibility.md).

## Get the STS caller identity

Call `GetCallerIdentity` to retrieve the account and ARN for pail's configured credentials.

```bash
aws --endpoint-url http://127.0.0.1:9000 sts get-caller-identity
```

For request formats and response fields, see [STS compatibility](sts-compatibility.md).

## Configure Cognito user pools

For password sign-in, browser sign-in, and token verification, see [Cognito user pool configuration](cognito-compatibility.md#configure-a-user-pool).
