# Server configuration

Use pail for local development and testing. For a Docker example, see the [quickstart](../README.md#quickstart).

## Run a binary

Install pail with [Go](../README.md#install) or download a release archive.
The [release archives](https://github.com/yavosh/pail/releases) include binaries for Linux and macOS on amd64 and arm64.
Each release includes `sha256sums.txt`.

Run the following commands to start pail with the local example credentials.
If you built from source or extracted the binary into the current directory, run `./pail`.

```bash
export PAIL_ACCESS_KEY_ID=AKIAEXAMPLEKEY000000
export PAIL_SECRET_ACCESS_KEY=example-secret-key
pail --addr 127.0.0.1:9000
```

The binary listens on loopback by default and stores objects in `./data`.
Continue with step 2 of the [quickstart](../README.md#quickstart) to test it.

## Build from source

Run `make build` from a source checkout to build the `pail` binary. Then [start the binary](#run-a-binary).
Run `make docker` to build the `pail:dev` image.

## Docker Compose

Run the following commands from a source checkout to build and start pail.
Before starting, replace the port mapping in `compose.yaml` with `"127.0.0.1:9000:9000"` to publish on loopback.
You can also set the keys in a `.env` file next to `compose.yaml`.

```bash
export PAIL_ACCESS_KEY_ID=AKIAEXAMPLEKEY000000
export PAIL_SECRET_ACCESS_KEY=example-secret-key
docker compose up -d
```

## Authentication

S3, SQS, SNS, KMS, and STS requests use AWS Signature Version 4 (SigV4) with the configured access key pair.
For exceptions, see [S3 authentication](s3-compatibility.md#authentication) and [unsigned SNS links](sqs-sns-compatibility.md#unsigned-links).
For user sign-in, see [Cognito user pool configuration](cognito-compatibility.md#configure-a-user-pool).

For requests signed with the `Authorization` header, pail accepts timestamps within 15 minutes of server time.
Anyone who captures a header-signed request can replay it within that window.
Bind HTTP to loopback.
Use [HTTPS](#https) for local tests that cross an untrusted network.

For S3 presigned URL expiry rules, see [SigV4 presigned URLs](s3-compatibility.md#presigned-urls-with-sigv4) and [SigV2 presigned URLs](s3-compatibility.md#presigned-urls-with-sigv2).

Anyone with the keys can subscribe a URL to an SNS topic, including a local network address.
pail sends HTTP requests to the subscribed URL.

## Flags and environment variables

Set options with command-line flags or `PAIL_*` environment variables. Flags take precedence. pail treats empty environment variables as unset.

| Flag | Variable | Default | Description |
| --- | --- | --- | --- |
| `--addr` | `PAIL_ADDR` | `127.0.0.1:9000` | HTTP listen address. |
| `--console-addr` | `PAIL_CONSOLE_ADDR` | empty | Separate HTTP listen address for the browser console. |
| `--add-tls-addr` | `PAIL_ADD_TLS_ADDR` | empty | HTTPS listen address. |
| `--tls-cert` | `PAIL_TLS_CERT` | empty | Path to a PEM certificate chain for HTTPS. |
| `--tls-key` | `PAIL_TLS_KEY` | empty | Path to the matching PEM private key for HTTPS. |
| `--data` | `PAIL_DATA` | `./data` | Data directory. pail creates it at startup. One pail process owns it. |
| `--access-key` | `PAIL_ACCESS_KEY_ID` | none, required | Access key ID. |
| `--secret-key` | `PAIL_SECRET_ACCESS_KEY` | none, required | Secret access key. |
| `--region` | `PAIL_REGION` | `us-east-1` | Region. |
| `--domain` | `PAIL_DOMAIN` | empty | Base domain for virtual-hosted-style requests. Empty turns them off. |
| `--log-level` | `PAIL_LOG_LEVEL` | `info` | One of `debug`, `info`, `warn`, `error`. Case-insensitive. |
| `--sns-tls-skip-verify` | `PAIL_SNS_TLS_SKIP_VERIFY` | `false` | Do not verify the certificates of HTTPS SNS subscription endpoints. Use this only for local testing. It removes server authentication for every HTTPS subscription. |
| `--cognito-config` | `PAIL_COGNITO_CONFIG` | empty | Path to the local Cognito user pool configuration. An empty value disables Cognito. |
| `--healthcheck` | none | off | Check the `/_pail/health` endpoint at `--addr`, then exit. The check needs no keys. |
| `--version` | none | none | Print the build version and exit. |

If a key is empty, pail exits with an error that names the missing setting. Set `PAIL_SECRET_ACCESS_KEY` to keep the secret key out of process lists.

## Browser console

Set `--console-addr` to give the console its own browser origin.

```bash
pail --console-addr 127.0.0.1:9001
```

Open [http://127.0.0.1:9001/](http://127.0.0.1:9001/) and enter the configured pail access keys.
The console saves them in local storage for that browser origin.
If pail rejects the keys, the console clears them and shows the sign-in form.
Use **Change credentials** to remove the saved keys manually.

The console browses resources without changing them.
Download S3 objects from their detail page.
Queue pages show counts and attributes. Secret pages show metadata and version stages.
Cognito pages show configured pools and app client IDs when Cognito is enabled.
For Docker, set `PAIL_CONSOLE_ADDR=0.0.0.0:9001` and publish `127.0.0.1:9001:9001`.

The Go build embeds the console assets. To rebuild the Preact bundle after editing the source, run:

```bash
npm --prefix internal/console/web ci
npm --prefix internal/console/web run build
```

The console serves bundled dependency licenses at `/_pail/console/licenses.txt`.

## HTTPS

Add an HTTPS listener by setting the TLS address, certificate, and key.

```bash
pail --add-tls-addr 127.0.0.1:9443 --tls-cert server.pem --tls-key server-key.pem
```

`--add-tls-add` is an alias for `--add-tls-addr`. Both listeners serve the same APIs and share data.
For HTTPS clients, trust the issuing certificate authority and use a hostname that the certificate covers.

## Docker

The [pail container package](https://github.com/yavosh/pail/pkgs/container/pail) provides Linux amd64 and arm64 images.
The `latest` tag tracks the latest stable release. To pin a release, use a tag such as `0.9.0` without the `v` prefix.

- The image sets `PAIL_ADDR=0.0.0.0:9000` and `PAIL_DATA=/data`. It listens on all container interfaces.
  Publish the HTTP port on host loopback with `-p 127.0.0.1:9000:9000`.
- To change the listen address, set `PAIL_ADDR` with `-e`.
  Changing the address only with `--addr` leaves the health check pointing at the address in `PAIL_ADDR`.
- To add HTTPS, set `PAIL_ADD_TLS_ADDR=0.0.0.0:9443`. Publish the port on loopback with `-p 127.0.0.1:9443:9443`.
  Mount the PEM files read-only and set `PAIL_TLS_CERT` and `PAIL_TLS_KEY` to their container paths.
  The container user, UID 65532, needs read access to both files.
- The container runs as UID 65532. A named volume needs no setup. For a bind mount, give UID 65532 ownership of the directory, as in `chown 65532 ./data`.

## Health check

`GET /_pail/health` returns `200` without requiring credentials.

Run `pail --healthcheck` to check the endpoint over HTTP at `--addr`. The command exits with status `0` for a `200` response. Otherwise, it reports an error and exits with status `1`. For a wildcard address such as `0.0.0.0:9000`, the command checks loopback.

```bash
PAIL_ADDR=127.0.0.1:9000 pail --healthcheck
```

The Docker image and `compose.yaml` use `pail --healthcheck` for the container health check.
