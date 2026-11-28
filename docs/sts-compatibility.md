# STS compatibility

pail serves AWS Security Token Service (STS) on the same HTTP and optional HTTPS endpoints as S3.
It supports [`GetCallerIdentity`](https://docs.aws.amazon.com/STS/latest/APIReference/API_GetCallerIdentity.html) using the configured access key pair.

## Protocol

- Sign requests with SigV4 scope `sts`, using the `Authorization` header.
- Send `Action=GetCallerIdentity` and `Version=2011-06-15` in the query string of `GET /` or the form body of `POST /`.
- For `POST /`, use `Content-Type: application/x-www-form-urlencoded`. The request body limit is 4 KiB.
- Each STS response uses `text/xml` and includes `x-amzn-RequestId`.
- The router selects STS by signing scope. A request without a recognizable STS scope follows the other routing rules.

## Caller identity

The response identifies pail's shared account.

| Field | Value |
| --- | --- |
| `Account` | `000000000000` |
| `Arn` | `arn:aws:iam::000000000000:root` |
| `UserId` | `000000000000` |

`GetCallerIdentity` is a read-only operation.
Role assumption, session tokens, and presigned STS requests are unsupported.
