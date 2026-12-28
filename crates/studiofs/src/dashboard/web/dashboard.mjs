// Read-only page over the local status API. See docs/local-status-api.md.
// Null, missing and unrecognized values are always shown as unknown.

const STATUS_URL = "/api/v1/status";
const POLL_MS = 2_000;
const TICK_MS = 1_000;
const REQUEST_DEADLINE_MS = 8_000;
/** Above the slowest bounded collection plus one poll. Covers computer sleep. */
const REPORT_EXPIRY_MS = 10_000;
const HISTORY_MS = 60_000;
const HISTORY_POINTS = 30;
const MAX_CODE_LENGTH = 64;
const SVG = "http://www.w3.org/2000/svg";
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
const LOW_SPACE =
  "Free space on this disk outside the StudioFS cache. Do not delete the cache; it may hold unpublished writes.";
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
  return `${unit ? value.toFixed(1) : Math.round(value)} ${units[unit]}`;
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
const words = (code) => String(code).slice(0, MAX_CODE_LENGTH).replaceAll("_", " ");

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
  if (transfer.pending_retries > 0) parts.push(`retries so far: ${count(transfer.pending_retries)}`);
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

function cacheRows(cache) {
  const limit = cache.dirty_limit_bytes;
  const dirty = bytes(cache.dirty_bytes);
  return [
    ["cache-used", "Cache used", bytes(cache.used_bytes)],
    ["cache-dirty", "Not uploaded yet", bytes(cache.stored_dirty_bytes)],
    ["cache-evictable", "Can be evicted", bytes(cache.evictable_bytes)],
    ["cache-pinned", "Pinned (cannot be evicted now)", bytes(cache.pinned_bytes)],
    ["unpublished", "Unfinished local data", dirty === UNKNOWN || !(limit > 0) ? dirty : `${dirty} of ${bytes(limit)} limit`],
    ["disk", "Cache disk", ...disk(cache)],
    ["cache-hits", "Cache hits", total(cache.hits, cache.hit_bytes)],
  ];
}

const transferRows = (transfer) => [
  ["pending-uploads", "Waiting to upload", pendingUploads(transfer)],
  ["queued-downloads", "Read-ahead queue", count(transfer.queued_prefetches)],
  ["uploaded", "Uploaded", total(transfer.completed_uploads, transfer.completed_upload_bytes)],
  ["downloaded", "Downloaded", total(transfer.downloads, transfer.downloaded_bytes)],
];

const COUNTERS = ["completed_upload_bytes", "downloaded_bytes", "download_attempts", "download_attempt_ms"];

/**
 * Changes between consecutive current samples of one mount, for about a minute.
 * Anything else is a gap: it only ends the baseline.
 */
function track(history, { mount, sync, transfer }) {
  const started = mount?.started_unix_ms;
  const at = sync?.generated_unix_ms;
  if (!sync || !transfer || !isNumber(started)) return undefined;
  if (sync.validity !== "fresh" || !isNumber(at)) return history && { ...history, last: null };
  const known = history?.started === started ? history : { last: null, points: [] };
  const { last } = known;
  if (last?.at === at) return history;
  const points = known.points.filter((point) => point.to <= at && point.to > at - HISTORY_MS);
  if (last && at > last.at && at - last.at <= REPORT_EXPIRY_MS) {
    const point = { from: last.at, to: at };
    for (const key of COUNTERS)
      point[key] = isNumber(transfer[key]) && isNumber(last[key]) ? transfer[key] - last[key] : null;
    // Counters go back only when an operator resets them.
    if (COUNTERS.every((key) => !(point[key] < 0))) points.push(point);
  }
  const sample = { at };
  for (const key of COUNTERS) sample[key] = transfer[key];
  return { started, last: sample, points: points.slice(-HISTORY_POINTS) };
}

const sum = (points, value) => points.reduce((all, point) => all + value(point), 0);
const seconds = (points) => sum(points, ({ from, to }) => to - from) / 1000;

function speed(key, label, counter, history, current) {
  const last = current ? history?.last : null;
  if (!isNumber(last?.[counter])) return [key, label, UNKNOWN];
  const points = history.points.filter((point) => point[counter] !== null);
  if (!points.length) return [key, label, `${UNKNOWN} until the next check`];
  const rates = points.map(({ from, to, [counter]: size }) => ({ from, to, rate: size / ((to - from) / 1000) }));
  const newest = rates.at(-1);
  const now = newest.to === last.at ? `${bytes(newest.rate)}/s now` : "Unknown now";
  const average = bytes(sum(points, (point) => point[counter]) / seconds(points));
  const peak = bytes(Math.max(...rates.map(({ rate }) => rate)));
  const period = duration(seconds(points) * 1000);
  return [key, label, `${now}; ${average}/s average, ${peak}/s peak over ${period}`, "", { label, rates, end: last.at }];
}

function downloadTime(history, current) {
  const points = (current && history?.points.filter((p) => p.download_attempts !== null && p.download_attempt_ms !== null)) || [];
  if (!points.length) return UNKNOWN;
  const attempts = sum(points, (point) => point.download_attempts);
  const period = duration(seconds(points) * 1000);
  if (!attempts) return `No download attempts in the last ${period}`;
  const ms = sum(points, (point) => point.download_attempt_ms) / attempts;
  return `${ms < 1000 ? `${Math.round(ms)} ms` : `${(ms / 1000).toFixed(1)} s`} average over ${period}`;
}

const activityRows = (history, current) => [
  speed("upload-speed", "Upload speed", "completed_upload_bytes", history, current),
  speed("download-speed", "Download speed", "downloaded_bytes", history, current),
  ["download-time", "Time per download attempt", downloadTime(history, current)],
  // The mount has no counter for this.
  ["upload-time", "Time per upload", "Not measured by StudioFS"],
];

const BACKENDS = new Map([
  ["postgres", "PostgreSQL"],
  ["redis_compatible", "Valkey or Redis"],
  ["redb_local", "None, local volume"],
]);
const LIFECYCLES = new Map([
  ["local_ready", ["Local data is ready; sync is starting", "warn"]],
  ["catching_up", ["Catching up", ""]],
  ["target_reached", ["Startup changes applied", ""]],
  ["allocator_pending", ["Waiting for permission to write", "warn"]],
  ["live", ["Live", ""]],
  ["degraded", ["Degraded; read-only until sync recovers", "warn"]],
  ["fatal", ["Stopped after a fatal error", "bad"]],
  ["read_only_compatible", ["Read-only for this StudioFS version", "warn"]],
]);

function versions({ local_applied_version: applied, remote_head_version: shared }, current) {
  if (!isNumber(applied) && !isNumber(shared)) return UNKNOWN;
  const behind = isNumber(applied) && isNumber(shared) && shared > applied ? `; ${count(shared - applied)} behind` : "";
  return `Applied ${count(applied)}; shared ${count(shared)}${current ? " at last check" : ""}${behind}`;
}

function metadataRows(metadata, sync, current) {
  const [state, tone] = LIFECYCLES.get(metadata.lifecycle) ?? [UNKNOWN, ""];
  const time = metadata.last_successful_sync_unix_ms;
  const { pending_ops: pending, inflight_ops: active } = metadata;
  return [
    ["backend", "Backend", BACKENDS.get(sync?.backend) ?? UNKNOWN],
    ["versions", "Versions", versions(metadata, current)],
    ["lifecycle", "Sync state", metadata.rebootstrap_required === true ? `${state}; a new metadata copy is required` : state, tone],
    ["last-sync", "Last successful sync", isNumber(time) ? clock(time) : UNKNOWN],
    ["pending-changes", "Changes to publish", isNumber(pending) || isNumber(active) ? `${count(pending)} waiting; ${count(active)} in progress` : UNKNOWN],
  ];
}

function errorRows({ recent_events: events, transfer, metadata }) {
  const errors = (key, label, number, detail) => {
    if (number === 0 && !detail) return [key, label, "None since mount"];
    const amount = isNumber(number) ? number > 0 && `${count(number)} since mount` : UNKNOWN;
    return [key, label, [amount, detail].filter(Boolean).join("; "), number > 0 || detail ? "warn" : ""];
  };
  const rows = [];
  if (Array.isArray(events)) {
    const failures = events.filter((event) => event?.kind === "publish_failed");
    const time = failures.at(-1)?.generated_unix_ms;
    rows.push(failures.length
      ? ["publish-errors", "Publication", `${count(failures.length)} in recent activity; latest ${isNumber(time) ? clock(time) : "at an unknown time"}`, "warn"]
      : ["publish-errors", "Publication", "None in recent activity"]);
  } else rows.push(["publish-errors", "Publication", UNKNOWN]);
  if (transfer) {
    const retries = transfer.download_retries;
    rows.push(errors("download-errors", "Downloads", transfer.download_errors, retries > 0 ? `retries: ${count(retries)}` : ""));
  }
  if (metadata)
    rows.push(errors("sync-errors", "Metadata sync", metadata.sync_errors, metadata.last_error ? `last: ${words(metadata.last_error)}` : ""));
  return rows;
}

const isLow = (cache) =>
  isNumber(cache?.disk_available_bytes) &&
  isNumber(cache.disk_total_bytes) &&
  // The same limit as studiofs doctor.
  cache.disk_available_bytes < Math.ceil(cache.disk_total_bytes / 10);

/** Everything a card shows except the age of its check. */
function timestamp(ms) {
  return Number.isSafeInteger(ms) && ms > 0 && ms <= 8.64e15
    ? new Date(ms).toISOString() : UNKNOWN;
}

function tierView(tier, current, now) {
  if (!tier || !current) return [UNKNOWN, null];
  const { sampled_unix_ms: sampled, valid_until_unix_ms: until,
    restore_expires_unix_ms: expiry, hot_bytes: hot, target_bytes: target } = tier;
  if (tier.freshness !== "fresh" || !isNumber(sampled) || sampled > now ||
      !isNumber(until) || until <= now || (expiry != null && !(expiry > now))) {
    return [tier.freshness === "unknown" ? UNKNOWN : `Unknown (stale, sampled ${timestamp(sampled)})`, null];
  }
  const excess = isNumber(hot) && isNumber(target) && hot > target
    ? ` (${bytes(hot - target)} over target)` : "";
  return [
    `Desired ${tier.desired ?? UNKNOWN}, observed ${tier.observed ?? UNKNOWN}`,
    ["Tier placement (logical encoded bytes)", [
      ["tier-sampled", "Sampled", timestamp(sampled)],
      ["tier-target", "Configured hot target", bytes(target)],
      ["tier-hot", "Confirmed hot", bytes(hot) + excess],
      ["tier-remote", "Confirmed remote", bytes(tier.remote_bytes)],
      ["tier-pending", "Pending placement", bytes(tier.pending_bytes)],
      ["tier-unknown", "Unknown placement", bytes(tier.unknown_bytes)],
      ["tier-reason", "Placement reason", tier.reason?.replaceAll("_", " ") ?? UNKNOWN],
      ["tier-expiry", "Restore expires", timestamp(expiry)],
    ]],
  ];
}

function describe(volume, expired, history, now) {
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
  if (lowSpace) next = [...next.filter((text) => text !== NO_ACTION), LOW_SPACE];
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
  const [placement, tierSection] = tierView(volume.tier,
    current && (known === "mounted" || known === "degraded"), now);
  status.push(["tier", "Tier", placement]);
  status.push(["next", "Next action", [...new Set(next)].join(" ")]);

  const { cache, metadata, transfer } = volume;
  const measured = cache || metadata || transfer;
  const title = (text) => `${text}${current ? "" : ". Last known values"}`;
  return {
    name: volume.name,
    state,
    place: mount
      ? [mount.mount_point, mount.read_only === true && "read-only"].filter(Boolean).join(" · ")
      : known === "disconnected" && !expired ? "Not mounted" : "Mount point unknown",
    meaning: expired ? "" : meaning,
    status,
    activity: transfer ? activityRows(history, current) : [],
    sections: [
      measured && [title("Recent errors"), errorRows(volume)],
      tierSection,
      cache && [title("Cache"), cacheRows(cache)],
      metadata && [title("Metadata sync"), metadataRows(metadata, volume.sync, current)],
      transfer && [title("Transfers (totals since mount)"), transferRows(transfer)],
    ].filter(Boolean),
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
  let histories = new Map();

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
  /** One bar per measured interval. Gaps stay empty; a measured zero is a thin bar. */
  const chart = ({ label, rates, end }) => {
    const svg = document.createElementNS(SVG, "svg");
    const path = document.createElementNS(SVG, "path");
    const peak = Math.max(...rates.map(({ rate }) => rate));
    const x = (time) => Math.max(0, 120 - (end - time) / (HISTORY_MS / 120));
    const bar = ({ from, to, rate }) => {
      const height = (peak ? Math.max(1, (rate / peak) * 24) : 1).toFixed(1);
      const width = Math.max(0.5, x(to) - x(from) - 1).toFixed(1);
      return `M${x(from).toFixed(1)} 24v-${height}h${width}v${height}z`;
    };
    svg.setAttribute("viewBox", "0 0 120 24");
    svg.setAttribute("preserveAspectRatio", "none");
    svg.setAttribute("role", "img");
    svg.setAttribute("aria-label", `${label} during the last minute`);
    path.setAttribute("d", rates.map(bar).join(""));
    svg.append(path);
    return svg;
  };
  const table = (rows) => {
    const node = element("dl");
    for (const [key, label, text, tone, history] of rows) {
      const row = element("div");
      row.dataset.row = key;
      const value = element("dd", text);
      if (tone) value.dataset.tone = tone;
      if (history) value.append(chart(history));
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
    const activity = element("div");
    node.append(activity);
    for (const [title, rows] of view.sections) node.append(element("h3", title), table(rows));
    if (!view.sections.length)
      node.append(element("p", "Cache, transfer and metadata metrics are unavailable.", "place"));
    return { node, check, key, activity, activityKey: "[]" };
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
      const { activity, ...view } = describe(volume, expired, histories.get(volume.name), now());
      const label = STATES.get(view.state)[0].toLowerCase();
      tally.set(label, (tally.get(label) ?? 0) + 1);
      const key = JSON.stringify(view);
      const old = cards.get(volume.name);
      const card = old?.key === key ? old : build(view, key);
      setText(card.check, checked(volume, expired, Math.max(0, elapsed), lastChecks.get(volume.name), now()));
      // Activity changes with every sample, so it must not rebuild the rest.
      const activityKey = JSON.stringify(activity);
      if (card.activityKey !== activityKey) {
        card.activity.replaceChildren(...(activity.length ? [element("h3", "Activity in the last minute"), table(activity)] : []));
        card.activityKey = activityKey;
      }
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
    histories = new Map(report.volumes.map((volume) => [volume.name, track(histories.get(volume.name), volume)]));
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
      // A failed poll is a gap: the next sample starts a new interval.
      if (problem)
        histories = new Map([...histories].map(([name, history]) => [name, history && { ...history, last: null }]));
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
