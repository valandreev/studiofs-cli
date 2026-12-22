// Read-only page over the local status API. See docs/local-status-api.md.
// Null, missing and unrecognized values are always shown as unknown.

const STATUS_URL = "/api/v1/status";
const POLL_MS = 2_000;
const TICK_MS = 1_000;
const REQUEST_DEADLINE_MS = 8_000;
/** Above the slowest bounded collection plus one poll. Covers computer sleep. */
const REPORT_EXPIRY_MS = 10_000;
const UNKNOWN = "Unknown";

// Maps, unlike object literals, have no inherited names for a value to hit.
const STATES = new Map([
  ["mounted", ["Mounted", ""]],
  ["starting", ["Starting", "warn"]],
  ["degraded", ["Degraded", "warn"]],
  ["failed", ["Mount failed", "bad"]],
  ["disconnected", ["Disconnected", ""]],
  ["unknown", [UNKNOWN, "warn"]],
]);

const DOCTOR = "Run studiofs doctor for this volume.";
const IF_IT_CONTINUES = "If this continues, run studiofs doctor for this volume.";
// What the reason means, then what to do about it.
const REASONS = new Map([
  ["mount_starting", ["The mount is not attached yet.", `Wait for the mount to finish. ${IF_IT_CONTINUES}`]],
  ["mount_failed", ["The mount process reported a failure.", `Keep the local cache. ${DOCTOR}`]],
  ["reported_degraded", ["The mount reported degraded synchronization.", `Keep the local cache. ${DOCTOR}`]],
  ["attention_required", ["The last check found a problem.", `Keep the local cache. ${DOCTOR}`]],
  ["stale_record", ["An earlier mount ended without cleaning up. Unpublished work may remain on this computer.", "Mount it again so that unpublished work can continue. Keep its local cache."]],
  ["multiple_mounts", ["This volume has more than one active mount.", "Unmount the mount you do not need."]],
  ["unrecognized_status", ["The mount was started by a newer StudioFS.", "Restart the dashboard with the same StudioFS version as the mount."]],
  ["diagnostics_unavailable", ["The mount is active but did not answer the check.", `Wait for the next check. ${IF_IT_CONTINUES}`]],
  ["sample_not_fresh", ["The mount did not give current, consistent evidence.", "Wait for the next check. If this continues, check the mount and the system clock."]],
  ["discovery_incomplete", ["Some local StudioFS files could not be read.", `Check access to the local StudioFS folder. ${DOCTOR}`]],
]);

const NO_ACTION = "No action needed.";
// For a state whose reason is absent or not recognized.
const FALLBACKS = new Map([
  ["mounted", ["", NO_ACTION]],
  ["starting", ["The mount is not attached yet.", `Wait for the mount to finish. ${IF_IT_CONTINUES}`]],
  ["degraded", ["The mount has a problem.", `Keep the local cache. ${DOCTOR}`]],
  ["failed", ["The mount failed.", `Keep the local cache. ${DOCTOR}`]],
  ["disconnected", ["", "Mount the volume to check whether its work is published."]],
  ["unknown", ["This dashboard does not recognize the reported status.", `Update StudioFS. ${IF_IT_CONTINUES}`]],
]);
const EXPLAINED_BY_ACTIONS = new Set(["attention_required", "sample_not_fresh"]);

const ACTIONS = new Map([
  ["refresh", "Wait for the next check. If this continues, check the mount and the system clock."],
  ["wait_for_publication", "Keep the volume mounted until its work is published."],
  ["investigate_failure", `Keep the local cache. ${DOCTOR}`],
  ["check_connection", "Check access to the metadata service."],
  ["wait_for_catch_up", "Wait until this computer has applied the shared changes."],
]);

const VALIDITIES = new Map([
  ["missing", "no sample time"],
  ["incompatible", "incompatible sample"],
  ["restarted", "mount restarted"],
  ["reset", "counters reset"],
  ["future", "sample time is ahead of the clock"],
  ["stale", "stale sample"],
  ["retained", "earlier sample"],
  ["conflict", "incomplete or conflicting evidence"],
]);

const isNumber = (value) => typeof value === "number" && Number.isFinite(value) && value >= 0;
const count = (value) => (isNumber(value) ? value.toLocaleString("en-US") : UNKNOWN);

function bytes(value) {
  if (!isNumber(value)) return UNKNOWN;
  const units = ["B", "KiB", "MiB", "GiB", "TiB", "PiB"];
  let unit = 0;
  while (value >= 1024 && unit < units.length - 1) {
    value /= 1024;
    unit += 1;
  }
  return `${unit ? value.toFixed(1) : value} ${units[unit]}`;
}

function duration(ms) {
  const seconds = Math.floor(ms / 1000);
  if (seconds < 60) return `${seconds} s`;
  if (seconds < 3_600) return `${Math.floor(seconds / 60)} min`;
  if (seconds < 86_400) return `${Math.floor(seconds / 3_600)} h`;
  return `${Math.floor(seconds / 86_400)} d`;
}

const ago = (ms) => (ms < 1_000 ? "just now" : `${duration(ms)} ago`);
const clock = (ms) => new Date(ms).toLocaleString();
const words = (code) => String(code).replaceAll("_", " ");

function localData(phases, suffix) {
  const accepted = phases?.accepted_writes === "observed";
  switch (phases?.local_durability) {
    case "pending":
      return `${accepted ? "Writes accepted; some" : "Some"} data is not synced to the local disk yet${suffix}`;
    case "observed":
      return `${accepted ? "Writes accepted; local" : "Local"} disk sync observed${suffix}`;
    default:
      return accepted ? `Writes accepted; local disk sync not confirmed${suffix}` : UNKNOWN;
  }
}

function published(sync, current) {
  const suffix = current ? "" : " (last known)";
  switch (sync?.outbound) {
    case "synchronized":
      // Only current evidence confirms publication.
      return current ? ["Synchronized at last check", "ok"] : [UNKNOWN, ""];
    case "pending":
      return [`Not fully published yet${suffix}`, "warn"];
    case "failed":
      return [`Publication failed${suffix}`, "bad"];
    default:
      return [UNKNOWN, ""];
  }
}

const SERVICES = new Map([
  ["connected", "Connected"],
  ["disconnected", "Disconnected"],
]);

function metadataService(volume, current) {
  const label = current && SERVICES.get(volume.sync.metadata_service);
  const error = volume.metadata?.last_error;
  return (label || UNKNOWN) + (error ? `; last error: ${words(error)}` : "");
}

function incoming(volume, current) {
  if (!current) return UNKNOWN;
  switch (volume.sync.inbound) {
    case "caught_up":
      return "Caught up at last check";
    case "catching_up": {
      const left = volume.metadata?.remaining_version_distance;
      return `Catching up${isNumber(left) && left > 0 ? `; ${count(left)} versions left` : ""}`;
    }
    default:
      return UNKNOWN;
  }
}

/** Without a coverage marker the size can be an estimate in either direction. */
function pendingSize({ pending_upload_bytes: size, pending_upload_bytes_complete: complete }) {
  if (!isNumber(size) || typeof complete !== "boolean") return "size unknown";
  return complete ? bytes(size) : `at least ${bytes(size)}`;
}

function pendingUploads(transfer) {
  if (!isNumber(transfer.pending_uploads)) return UNKNOWN;
  const parts = [`${count(transfer.pending_uploads)} (${pendingSize(transfer)})`];
  if (transfer.active_uploads > 0) parts.push(`${count(transfer.active_uploads)} active`);
  if (transfer.pending_retries > 0) parts.push(`${count(transfer.pending_retries)} waiting to retry`);
  if (transfer.pending_uploads > 0 && isNumber(transfer.oldest_pending_upload_age_ms))
    parts.push(`oldest ${duration(transfer.oldest_pending_upload_age_ms)}`);
  return parts.join("; ");
}

const total = (number, size) =>
  isNumber(number) || isNumber(size) ? `${count(number)} (${isNumber(size) ? bytes(size) : "size unknown"})` : UNKNOWN;

function disk(cache) {
  const { disk_available_bytes: available, disk_total_bytes: size } = cache;
  if (!isNumber(available) || !isNumber(size)) return [UNKNOWN, ""];
  const text = `${bytes(available)} free of ${bytes(size)}`;
  return isLow(cache) ? [`Low space: ${text}`, "warn"] : [text, ""];
}

function metrics({ cache, transfer }) {
  const rows = [];
  if (cache) {
    const limit = cache.dirty_limit_bytes;
    const dirty = bytes(cache.dirty_bytes);
    rows.push(
      ["unpublished", "Unfinished local data", dirty === UNKNOWN || !(limit > 0) ? dirty : `${dirty} of ${bytes(limit)} limit`],
      ["disk", "Cache disk", ...disk(cache)],
      ["cache-hits", "Cache hits", total(cache.hits, cache.hit_bytes)],
    );
  }
  if (transfer) {
    rows.push(
      ["pending-uploads", "Waiting to upload", pendingUploads(transfer)],
      ["uploaded", "Uploaded", total(transfer.completed_uploads, transfer.completed_upload_bytes)],
      ["downloaded", "Downloaded", total(transfer.downloads, transfer.downloaded_bytes)],
    );
    if (transfer.download_errors > 0)
      rows.push(["download-errors", "Download errors", count(transfer.download_errors), "warn"]);
  }
  return rows;
}

const isLow = (cache) =>
  isNumber(cache?.disk_available_bytes) &&
  isNumber(cache.disk_total_bytes) &&
  // The same limit as studiofs doctor.
  cache.disk_available_bytes < Math.ceil(cache.disk_total_bytes / 10);

/** Everything a card shows except the age of its check. */
function describe(volume, expired) {
  const known = STATES.has(volume.state) ? volume.state : "unknown";
  const state = expired ? "unknown" : known;
  const [label, tone] = STATES.get(state);
  const [meaning, advice] = REASONS.get(volume.reason) ?? FALLBACKS.get(known);
  const current = !expired && volume.sync?.validity === "fresh";
  const actions = (Array.isArray(volume.sync?.actions) ? volume.sync.actions : [])
    .map((action) => ACTIONS.get(action))
    .filter(Boolean);
  // Reported actions already explain a mounted volume and these two reasons.
  const explained = actions.length > 0 && (known === "mounted" || EXPLAINED_BY_ACTIONS.has(volume.reason));
  let next = explained ? actions : [advice, ...actions];
  const lowSpace = current && isLow(volume.cache);
  if (lowSpace) next = [...next.filter((text) => text !== NO_ACTION), "Free some space on the cache disk."];
  if (expired) next = ["Wait for the dashboard to receive a new report."];

  const mount = volume.mount;
  const suffix = current ? "" : " (last known)";
  const status = [
    ["state", "Status", expired ? `${label}; last reported: ${STATES.get(known)[0]}` : label, tone],
    ["local", "Local data", localData(volume.sync?.phases, suffix)],
    ["published", "Published", ...published(volume.sync, current)],
  ];
  if (volume.sync)
    status.push(
      ["metadata", "Metadata service", metadataService(volume, current)],
      ["incoming", "Incoming changes", incoming(volume, current)],
    );
  status.push(["next", "Next action", [...new Set(next)].join(" ")]);

  const failure = Array.isArray(volume.recent_events)
    ? volume.recent_events.findLast((event) => event?.kind === "publish_failed")
    : null;
  return {
    name: volume.name,
    state,
    place: mount
      ? [mount.mount_point, mount.read_only === true && "read-only"].filter(Boolean).join(" · ")
      : known === "disconnected" && !expired ? "Not mounted" : "Mount point unknown",
    meaning: expired ? "" : meaning,
    failure: failure ? `Recent publication failure: ${isNumber(failure.generated_unix_ms) ? clock(failure.generated_unix_ms) : "time unknown"}` : "",
    status,
    metrics: metrics(volume),
    metricsTitle: `Cache and transfers (totals since mount)${current ? "" : ". Last known values"}`,
  };
}

/** Text for the check row. `last` is the newest successful check this page saw. */
function checked(volume, expired, elapsed, last, now) {
  const sync = volume.sync;
  if (!expired && sync?.validity === "fresh" && isNumber(sync.age_ms) && isNumber(sync.generated_unix_ms))
    return `Last successful check: ${clock(sync.generated_unix_ms)} (${ago(sync.age_ms + elapsed)})`;
  let text = "No live check.";
  if (expired) text = "No current check.";
  else if (sync) {
    const age = isNumber(sync.age_ms) ? `${duration(sync.age_ms + elapsed)} old` : "age unknown";
    text = `No current check: ${age}, ${VALIDITIES.get(sync.validity) ?? "unrecognized sample"}.`;
  } else if (volume.mount) text = "No current check.";
  return last ? `${text} Last successful check: ${clock(last)} (${ago(Math.max(0, now - last))})` : text;
}

const isReport = (report) =>
  report?.api_version === 1 &&
  Array.isArray(report.volumes) &&
  report.volumes.every((volume) => typeof volume?.name === "string");

export function start({ document, fetch, now, setTimeout, clearTimeout }) {
  const [summary, updated, notice, empty, list] = ["summary", "updated", "notice", "empty", "volumes"].map((id) =>
    document.getElementById(id),
  );
  let report = null;
  let requestedAt = 0;
  let problem = null;
  let loading = false;
  let pollTimer;
  let tickTimer;
  let cards = new Map();
  let lastChecks = new Map();

  const element = (tag, text = "", className = "") => {
    const node = document.createElement(tag);
    node.textContent = text;
    if (className) node.className = className;
    return node;
  };
  const setText = (node, text) => {
    if (node.textContent !== text) node.textContent = text;
    node.hidden = !text;
  };
  const table = (rows) => {
    const node = element("dl");
    for (const [key, label, text, tone] of rows) {
      const row = element("div");
      row.dataset.row = key;
      const value = element("dd", text);
      if (tone) value.dataset.tone = tone;
      row.append(element("dt", label), value);
      node.append(row);
    }
    return node;
  };

  function build(view, key) {
    const node = element("article");
    node.dataset.state = view.state;
    const check = element("p", "", "place");
    check.dataset.row = "check";
    node.append(element("h2", view.name), element("p", view.place, "place"));
    if (view.meaning) node.append(element("p", view.meaning));
    node.append(table(view.status), check);
    if (view.failure) {
      const failure = element("p", view.failure);
      failure.dataset.tone = "warn";
      node.append(failure);
    }
    if (view.metrics.length) node.append(element("h3", view.metricsTitle), table(view.metrics));
    else node.append(element("p", "Cache and upload metrics are unavailable.", "place"));
    return { node, check, key };
  }

  function render() {
    // A negative age means that the clock moved. Neither case is current.
    const elapsed = now() - requestedAt;
    const expired = Boolean(report) && (problem !== null || elapsed < 0 || elapsed > REPORT_EXPIRY_MS);
    const partial = report && report.discovery_complete !== true;
    const lines = [];
    if (problem) lines.push(problem);
    else if (expired) lines.push("The last report is out of date.");
    if (expired) lines.push("The values below are the last known ones.");
    else if (partial) lines.push("Some local StudioFS files could not be read. Volumes may be missing.");
    setText(notice, lines.join(" "));
    if (!report) {
      setText(summary, problem ? "Volume status is unknown" : "Checking local volumes…");
      setText(updated, "");
      setText(empty, "");
      return;
    }

    const volumes = report.volumes;
    const tally = new Map();
    const next = new Map();
    for (const volume of volumes) {
      const view = describe(volume, expired);
      const label = STATES.get(view.state)[0].toLowerCase();
      tally.set(label, (tally.get(label) ?? 0) + 1);
      const key = JSON.stringify(view);
      const old = cards.get(volume.name);
      const card = old?.key === key ? old : build(view, key);
      setText(card.check, checked(volume, expired, Math.max(0, elapsed), lastChecks.get(volume.name), now()));
      next.set(volume.name, card);
    }
    cards = next;
    const nodes = [...cards.values()].map((card) => card.node);
    if (nodes.length !== list.children.length || nodes.some((node, i) => node !== list.children[i]))
      list.replaceChildren(...nodes);

    const title = `${volumes.length} ${volumes.length === 1 ? "volume" : "volumes"}`;
    const states = [...tally].sort((a, b) => b[1] - a[1]).map(([label, n]) => `${n} ${label}`);
    setText(summary, expired ? `${title} at the last report; status unknown` : [title, states.join(", ")].filter(Boolean).join(": "));
    setText(updated, elapsed < 0 ? "Last report: age unknown" : `Last report: ${ago(elapsed)}`);
    let none = "";
    if (!volumes.length)
      none = partial || expired
        ? "The list of volumes on this computer is unknown."
        : "No volumes found on this computer. Create one with studiofs init or connect an existing one with studiofs discover.";
    setText(empty, none);
  }

  async function load() {
    const started = now();
    let response;
    let body;
    try {
      response = await fetch(STATUS_URL, { cache: "no-store", signal: AbortSignal.timeout(REQUEST_DEADLINE_MS) });
      body = await response.json();
    } catch {
      problem = response
        ? "The dashboard service sent an unreadable reply."
        : "Cannot reach the dashboard service on this computer. It may have stopped.";
      return;
    }
    if (!response.ok) {
      problem = body?.error === "discovery_unavailable"
        ? "The dashboard service could not read the local volumes."
        : "The dashboard service rejected the request. Reload the page from its local address.";
      return;
    }
    if (!isReport(body)) {
      problem = "The dashboard service sent an unsupported report. Restart it and reload this page.";
      return;
    }
    report = body;
    requestedAt = started;
    problem = null;
    lastChecks = new Map(report.volumes.map(({ name, sync }) => [
      name,
      sync?.validity === "fresh" && isNumber(sync.generated_unix_ms) ? sync.generated_unix_ms : lastChecks.get(name),
    ]));
  }

  const visible = () => document.visibilityState !== "hidden";

  async function refresh() {
    clearTimeout(pollTimer);
    if (loading) return;
    loading = true;
    try {
      await load();
      render();
    } finally {
      loading = false;
      // A hidden page collects nothing until it is shown again.
      if (visible()) pollTimer = setTimeout(refresh, POLL_MS);
    }
  }

  function tick() {
    clearTimeout(tickTimer);
    if (!visible()) return;
    render();
    tickTimer = setTimeout(tick, TICK_MS);
  }

  document.addEventListener("visibilitychange", () => {
    if (visible()) {
      tick();
      refresh();
    } else {
      clearTimeout(pollTimer);
      clearTimeout(tickTimer);
    }
  });
  // A tab opened in the background starts when it is first shown.
  if (visible()) {
    tick();
    refresh();
  }
}

if (typeof document !== "undefined")
  start({
    document,
    fetch: (...args) => fetch(...args),
    now: () => Date.now(),
    setTimeout: (...args) => setTimeout(...args),
    clearTimeout: (id) => clearTimeout(id),
  });
