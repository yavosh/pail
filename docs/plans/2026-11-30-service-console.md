# Service console

Embed a lightweight Preact console in pail. The optional console listener serves `/_pail/console/` from a separate browser origin.

1. Show service links on the home page. Give each service its own route and resource view.
2. Reuse engine reads for buckets, objects, queues, topics, keys, secrets, buses, and rules. Show STS identity and configured Cognito pool metadata.
3. Sign same-origin requests with pail's existing SigV4 verifier. Save credentials in browser local storage after a successful check.
4. Prompt after an authentication failure. Keep saved credentials during transient network or service errors.
5. Verify the signed API and browser navigation against a local pail instance.

The console exposes read-only resource views. Browsing queue attributes leaves message visibility unchanged.
