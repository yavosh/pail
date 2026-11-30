import { Sha256 } from "@aws-crypto/sha256-js";
import { SignatureV4 } from "@smithy/signature-v4";

const base = "/_pail/console/";
const storageKey = "pail.console.credentials";

export class RequestError extends Error {
  constructor(status, message) {
    super(message);
    this.status = status;
  }
}

export function savedCredentials() {
  try {
    const value = JSON.parse(localStorage.getItem(storageKey));
    return typeof value?.accessKeyId === "string" && value.accessKeyId &&
      typeof value?.secretAccessKey === "string" && value.secretAccessKey
      ? value
      : null;
  } catch {
    return null;
  }
}

export function remember(credentials) {
  try {
    if (credentials) {
      localStorage.setItem(storageKey, JSON.stringify(credentials));
    } else {
      localStorage.removeItem(storageKey);
    }
  } catch {
    // Credentials still work until this page is closed if storage is blocked.
  }
}

export async function getConfig(signal) {
  const response = await fetch(base + "config", { signal, credentials: "omit" });
  if (!response.ok) throw new Error("Could not load pail's configuration.");
  return response.json();
}

export function createClient(region, credentials) {
  const signer = new SignatureV4({
    service: "pail-console",
    region,
    credentials,
    sha256: Sha256,
  });

  async function request(operation, location, signal) {
    const path = base + operation;
    const body = JSON.stringify(location);
    const signed = await signer.sign({
      method: "POST",
      protocol: window.location.protocol,
      hostname: window.location.hostname,
      path,
      headers: { host: window.location.host, "content-type": "application/json" },
      body,
    });
    const headers = new Headers(signed.headers);
    headers.delete("host");
    const response = await fetch(path, {
      method: "POST",
      headers,
      body,
      signal,
      credentials: "omit",
      redirect: "error",
    });
    if (!response.ok) {
      const data = await response.json().catch(() => null);
      throw new RequestError(response.status, data?.error || "pail could not load this resource.");
    }
    return response;
  }

  return {
    browse: async (location, signal) => (await request("browse", location, signal)).json(),
    download: async (location) => (await request("download", location)).blob(),
  };
}
