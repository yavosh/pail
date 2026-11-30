import { Fragment, h, render } from "preact";
import { useCallback, useEffect, useMemo, useRef, useState } from "preact/hooks";
import { createClient, getConfig, remember, savedCredentials } from "./api.js";

const services = [
  { id: "s3", mark: "S3", name: "Amazon S3", detail: "Buckets, folders, and objects", color: "mint" },
  { id: "sqs", mark: "SQS", name: "Amazon SQS", detail: "Queues, settings, and message counts", color: "rose" },
  { id: "sns", mark: "SNS", name: "Amazon SNS", detail: "Topics and subscriptions", color: "pink" },
  { id: "events", mark: "EB", name: "Amazon EventBridge", detail: "Event buses, rules, and targets", color: "violet" },
  { id: "kms", mark: "KMS", name: "AWS KMS", detail: "Keys, configuration, and status", color: "amber" },
  { id: "secrets", mark: "SM", name: "AWS Secrets Manager", detail: "Secret metadata and version stages", color: "coral" },
  { id: "sts", mark: "STS", name: "AWS STS", detail: "Account and caller identity", color: "blue" },
  { id: "cognito", mark: "CO", name: "Amazon Cognito", detail: "User pools and app clients", color: "teal" },
];

const routeFields = ["view", "name", "parent", "prefix", "cursor"];

function href(location = {}) {
  const query = new URLSearchParams();
  for (const field of routeFields) {
    if (location[field]) query.set(field, location[field]);
  }
  return "#/" + (location.service || "") + (query.size ? "?" + query.toString() : "");
}

function readRoute() {
  const [service, search] = window.location.hash.slice(2).split("?", 2);
  if (!services.some((entry) => entry.id === service)) return {};
  const query = new URLSearchParams(search);
  return { service, ...Object.fromEntries(routeFields.filter((f) => query.has(f)).map((f) => [f, query.get(f)])) };
}

function useRoute() {
  const [route, setRoute] = useState(readRoute);
  useEffect(() => {
    const update = () => setRoute(readRoute());
    window.addEventListener("hashchange", update);
    return () => window.removeEventListener("hashchange", update);
  }, []);
  return route;
}

function parentOf(loc) {
  switch (loc.view) {
    case "object":
      return { service: "s3", view: "bucket", name: loc.parent, prefix: loc.prefix };
    case "bucket":
      if (loc.prefix) {
        const prefix = loc.prefix.slice(0, loc.prefix.slice(0, -1).lastIndexOf("/") + 1);
        return { service: "s3", view: "bucket", name: loc.name, prefix };
      }
      break;
    case "subscription":
      return { service: "sns", view: "topic", name: loc.parent };
    case "rule":
      return { service: "events", view: "bus", name: loc.parent };
  }
  return { service: loc.service };
}

function ServiceMark({ service }) {
  return <span class={`service-mark ${service.color}`} aria-hidden="true">{service.mark}</span>;
}

function Sidebar({ active }) {
  return <aside class="sidebar">
    <a class="brand" href={href()} aria-label="pail console home">
      <span class="brand-symbol" aria-hidden="true">p</span>
      <span>pail <small>console</small></span>
    </a>
    <nav aria-label="Services" class="service-nav">
      <a class="nav-home" href={href()} aria-current={!active ? "page" : undefined}>Overview</a>
      {services.map((service) => <a key={service.id} href={href({ service: service.id })}
        aria-current={active === service.id ? "page" : undefined}>
        <ServiceMark service={service} />
        {service.name}
      </a>)}
    </nav>
  </aside>;
}

function Catalog() {
  return <section class="content" aria-labelledby="page-title">
    <header class="page-heading"><h1 id="page-title">Services</h1></header>
    <div class="service-grid">
      {services.map((service) => <a class="service-card" key={service.id} href={href({ service: service.id })}>
        <ServiceMark service={service} />
        <div><h2>{service.name}</h2><p>{service.detail}</p></div>
      </a>)}
    </div>
  </section>;
}

function Problem({ message, retry }) {
  return <div class="notice" role="alert">
    <span>{message}</span>
    <button class="button" type="button" onClick={retry}>Retry</button>
  </div>;
}

function Credentials({ connect, config, configError, retry, message, waiting }) {
  const dialog = useRef(null);
  useEffect(() => { dialog.current.showModal(); }, []);
  return <dialog class="credentials" ref={dialog} aria-labelledby="connect-title" onCancel={(event) => event.preventDefault()}>
    <h2 id="connect-title">Connect to pail</h2>
    <p>Enter the access keys configured on this server. This browser saves them for your next visit.</p>
    {configError && <Problem message={configError} retry={retry} />}
    <form onSubmit={(event) => {
      event.preventDefault();
      const form = new FormData(event.currentTarget);
      connect({ accessKeyId: form.get("accessKeyId").trim(), secretAccessKey: form.get("secretAccessKey") });
    }}>
      <label for="access-key">Access key ID</label>
      <input id="access-key" name="accessKeyId" required autofocus autocomplete="off" spellcheck={false} />
      <label for="secret-key">Secret access key</label>
      <input id="secret-key" name="secretAccessKey" type="password" required autocomplete="off" />
      {message && <p class="field-error" role="alert">{message}</p>}
      <button class="button primary" type="submit" disabled={waiting || !config}>{waiting ? "Connecting…" : "Connect"}</button>
    </form>
  </dialog>;
}

function ResourceTable({ data, loc }) {
  const [filter, setFilter] = useState("");
  const rows = data.rows || [];
  const query = filter.trim().toLowerCase();
  const shown = query ? rows.filter((row) => row.cells.some((cell) => cell.toLowerCase().includes(query))) : rows;
  return <div class="resource-table">
    {rows.length > 0 && <label class="filter">
      <span class="sr-only">Filter this page</span>
      <input type="search" placeholder="Filter this page" value={filter} onInput={(e) => setFilter(e.currentTarget.value)} />
    </label>}
    {shown.length > 0 ? <div class="table-scroll"><table aria-label={data.title}>
      <thead><tr>{data.columns.map((column) => <th key={column} scope="col">{column}</th>)}</tr></thead>
      <tbody>{shown.map((row, i) => <tr key={i}>
        {row.cells.map((cell, j) => <td key={j}>{j === 0 && row.to
          ? <a href={href({ ...row.to, service: loc.service })}>{cell}</a>
          : cell || "—"}</td>)}
      </tr>)}</tbody>
    </table></div> : <p class="empty">{query ? "No matches on this page." : data.empty || "No resources found."}</p>}
    {data.next && <div class="pagination"><a class="button" href={href({ ...loc, cursor: data.next })}>Next page</a></div>}
  </div>;
}

function Explorer({ api, loc, service, onUnauthorized }) {
  const [result, setResult] = useState(null);
  const [attempt, setAttempt] = useState(0);
  const [downloadError, setDownloadError] = useState("");
  const [downloading, setDownloading] = useState(false);
  const key = href(loc);
  const retry = () => setAttempt((n) => n + 1);
  useEffect(() => {
    const controller = new AbortController();
    setResult(null);
    api.browse(loc, controller.signal).then(
      (data) => setResult({ key, data }),
      (error) => {
        if (controller.signal.aborted) return;
        if (error.status === 401) onUnauthorized();
        else setResult({ key, error: error.message });
      },
    );
    return () => controller.abort();
  }, [api, key, attempt, onUnauthorized]);

  async function download() {
    setDownloading(true);
    setDownloadError("");
    try {
      const blob = await api.download(loc);
      const url = URL.createObjectURL(blob);
      const link = document.createElement("a");
      link.href = url;
      link.download = loc.name.split("/").filter(Boolean).at(-1) || "object";
      link.click();
      setTimeout(() => URL.revokeObjectURL(url), 30_000);
    } catch (error) {
      if (error.status === 401) onUnauthorized();
      else setDownloadError(error.message);
    } finally {
      setDownloading(false);
    }
  }

  const current = result?.key === key ? result : null;
  const data = current?.data;
  return <section class="content" aria-labelledby="page-title">
    {loc.view && <a class="back" href={href(parentOf(loc))}>Back to list</a>}
    <header class="page-heading">
      <h1 id="page-title">{data?.title || service.name}</h1>
      <div class="page-actions">
        <button class="button" type="button" onClick={retry}>Refresh</button>
        {data && loc.view === "object" && <button class="button primary" type="button" onClick={download} disabled={downloading}>
          {downloading ? "Downloading…" : "Download"}
        </button>}
      </div>
    </header>
    {!current && <p role="status" class="loading">Loading resources…</p>}
    {current?.error && <Problem message={current.error} retry={retry} />}
    {downloadError && <p class="notice" role="alert">{downloadError}</p>}
    {data?.facts?.length > 0 && <dl class="facts">
      {data.facts.map(({ label, value }, i) => <div key={i}><dt>{label}</dt><dd>{value || "—"}</dd></div>)}
    </dl>}
    {data?.columns && <ResourceTable key={key} data={data} loc={loc} />}
  </section>;
}

function App() {
  const loc = useRoute();
  const service = services.find((entry) => entry.id === loc.service);
  const [cfg, setConfig] = useState(null);
  const [configError, setConfigError] = useState("");
  const [attempt, setAttempt] = useState(0);
  const [credentials, setCredentials] = useState(savedCredentials);
  const [verified, setVerified] = useState(false);
  const [connectionError, setConnectionError] = useState("");
  const [authMessage, setAuthMessage] = useState("");
  const [waiting, setWaiting] = useState(false);
  const region = cfg?.region;
  const api = useMemo(() => region && credentials ? createClient(region, credentials) : null, [region, credentials]);
  const retry = () => setAttempt((n) => n + 1);

  const forget = useCallback((message = "") => {
    remember(null);
    setVerified(false);
    setCredentials(null);
    setAuthMessage(message);
  }, []);

  const rejected = useCallback(() => forget("pail rejected the saved credentials. Enter your access keys again."), [forget]);

  useEffect(() => {
    if (cfg) return;
    const controller = new AbortController();
    setConfigError("");
    getConfig(controller.signal).then(setConfig, (error) => {
      if (!controller.signal.aborted) setConfigError(error.message);
    });
    return () => controller.abort();
  }, [cfg, attempt]);

  useEffect(() => {
    if (!api || verified) return;
    const controller = new AbortController();
    setConnectionError("");
    api.browse({ service: "sts" }, controller.signal).then(
      () => { if (!controller.signal.aborted) setVerified(true); },
      (error) => {
        if (controller.signal.aborted) return;
        if (error.status === 401) rejected();
        else setConnectionError(error.message);
      },
    );
    return () => controller.abort();
  }, [api, verified, rejected, attempt]);

  async function connect(candidate) {
    if (!candidate.accessKeyId || !candidate.secretAccessKey) {
      setAuthMessage("Enter both access keys.");
      return;
    }
    setWaiting(true);
    setAuthMessage("");
    try {
      await createClient(region, candidate).browse({ service: "sts" });
      remember(candidate);
      setConnectionError("");
      setVerified(true);
      setCredentials(candidate);
    } catch (error) {
      setAuthMessage(error.message);
    } finally {
      setWaiting(false);
    }
  }

  return <div class="shell">
    <Sidebar active={loc.service} />
    <main class="workspace">
      <header class="toolbar">
        <nav aria-label="Location">
          <a href={href()}>Services</a>
          {service && <><span aria-hidden="true">/</span><a href={href({ service: service.id })}>{service.name}</a></>}
        </nav>
        <div class="connection">
          {region && <span class="region">{region}</span>}
          {credentials && <button class="button" type="button" onClick={() => forget()}>Change credentials</button>}
        </div>
      </header>
      {credentials && configError && <div class="content"><Problem message={configError} retry={retry} /></div>}
      {credentials && connectionError && <div class="content"><Problem message={connectionError} retry={retry} /></div>}
      {service && verified && api
        ? <Explorer key={href(loc)} api={api} loc={loc} service={service} onUnauthorized={rejected} />
        : <Catalog />}
      {!credentials && <Credentials connect={connect} config={cfg} configError={configError} retry={retry}
        message={authMessage} waiting={waiting} />}
    </main>
  </div>;
}

render(<App />, document.getElementById("app"));
