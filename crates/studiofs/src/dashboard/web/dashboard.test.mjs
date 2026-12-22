// Deterministic UI checks: node --test crates/studiofs/src/dashboard/web/dashboard.test.mjs
// They need no packages, browser, network or running volume.
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import { start } from "./dashboard.mjs";

const read = (name) => readFileSync(new URL(name, import.meta.url), "utf8");
const HTML = read("dashboard.html");
const FIXTURE = read("report.fixture.json");
const live = (change = () => {}) => {
  const volume = JSON.parse(FIXTURE).volumes[0];
  change(volume);
  return volume;
};
const bare = (name, state, reason = null, mount = null) => ({
  name, uuid: null, state, reason, mount,
  sync: null, metadata: null, cache: null, transfer: null, recent_events: null,
});

// Only the DOM surface the page uses. Setting markup is deliberately absent.
class Element {
  constructor(tag) { this.tag = tag; this.children = []; this.dataset = {}; this.hidden = false; this.own = ""; }
  set textContent(text) { this.own = String(text); this.children = []; }
  get textContent() { return this.own + this.children.map((c) => c.textContent).join(" "); }
  set innerHTML(_) { throw new Error("markup from data"); }
  append(...nodes) { this.children.push(...nodes); }
  replaceChildren(...nodes) { this.own = ""; this.children = nodes; }
}

const settle = () => new Promise(setImmediate);

const open = (...replies) => openAs("visible", ...replies);

async function openAs(visibilityState, ...replies) {
  const ids = [...HTML.matchAll(/ id="([^"]+)"/g)].map((m) => m[1]);
  const nodes = Object.fromEntries(ids.map((id) => [id, new Element("div")]));
  const timers = new Map();
  let now = 1_798_000_000_000;
  let nextTimer = 1;
  const listeners = {};
  const page = {
    nodes, requests: [], timers,
    document: {
      visibilityState,
      createElement: (tag) => new Element(tag),
      getElementById: (id) => nodes[id] ?? null,
      addEventListener: (type, run) => { listeners[type] = run; },
    },
    cards: () => nodes.volumes.children,
    card: (name) => nodes.volumes.children.find((c) => c.textContent.startsWith(name)),
    // Fires due timers in order. Replies settle before the next one.
    async advance(ms) {
      const end = now + ms;
      for (;;) {
        const due = [...timers].filter(([, t]) => t.at <= end).sort((a, b) => a[1].at - b[1].at)[0];
        if (!due) break;
        timers.delete(due[0]);
        now = Math.max(now, due[1].at);
        due[1].run();
        await settle();
      }
      now = end;
    },
    async setVisible(visible) {
      page.document.visibilityState = visible ? "visible" : "hidden";
      listeners.visibilitychange();
      await settle();
    },
    jump: (ms) => { now += ms; },
    replies,
  };
  start({
    document: page.document,
    now: () => now,
    setTimeout: (run, ms) => { timers.set(nextTimer, { run, at: now + ms }); return nextTimer++; },
    clearTimeout: (id) => timers.delete(id),
    fetch: async (url, options) => {
      page.requests.push({ url, options });
      const reply = replies.length > 1 ? replies.shift() : replies[0];
      if (reply instanceof Error) throw reply;
      if (reply instanceof Promise) return reply;
      if (reply === "hang") return new Promise(() => {});
      const { status = 200, body } = reply;
      return { ok: status === 200, status, json: async () => structuredClone(body) };
    },
  });
  await settle();
  return page;
}

const report = (volumes, extra = {}) => ({
  body: { api_version: 1, generated_unix_ms: 1_798_000_000_000, discovery_complete: true, volumes, ...extra },
});
const row = (card, label) => {
  const find = (node) => {
    for (const child of node.children) {
      if (child.dataset.row === label) return child;
      const inner = find(child);
      if (inner) return inner;
    }
  };
  return find(card)?.textContent ?? null;
};

test("page assets are local and the page has no controls or credentials", () => {
  assert.deepEqual([...HTML.matchAll(/(?:src|href)="([^"]+)"/g)].map((m) => m[1]), [
    "data:,", "/dashboard.css", "/dashboard.mjs",
  ]);
  assert.doesNotMatch(HTML, /<(form|input|button|iframe)|style=|onclick|<script>/i);
  assert.match(HTML, /name="viewport"/);
  assert.match(HTML, /<noscript>/);
});

test("no volumes is an explicit empty state", async () => {
  const page = await open(report([]));
  assert.equal(page.cards().length, 0);
  assert.equal(page.nodes.empty.hidden, false);
  assert.match(page.nodes.empty.textContent, /No volumes found on this computer/);
  assert.equal(page.nodes.notice.hidden, true);
});

test("an incomplete or failed discovery is never an empty list", async () => {
  const partial = await open(report([], { discovery_complete: false }));
  assert.doesNotMatch(partial.nodes.empty.textContent, /No volumes found/);
  assert.match(partial.nodes.notice.textContent, /Volumes may be missing/);

  const failed = await open({ status: 503, body: { api_version: 1, error: "discovery_unavailable" } });
  assert.equal(failed.nodes.empty.hidden, true);
  assert.match(failed.nodes.notice.textContent, /could not read the local volumes/);
  assert.match(failed.nodes.summary.textContent, /unknown/i);
});

test("one page lists several mounted and disconnected volumes", async () => {
  const page = await open(report([
    bare("archive", "disconnected"),
    live(),
    live((v) => { v.name = "renders"; v.mount.read_only = true; }),
  ]));
  assert.deepEqual(page.cards().map((c) => c.dataset.state), ["disconnected", "mounted", "mounted"]);
  assert.equal(page.nodes.empty.hidden, true);
  assert.equal(page.nodes.summary.textContent, "3 volumes: 2 mounted, 1 disconnected");
  assert.match(page.card("projects").textContent, /\/mnt\/projects/);
  assert.match(page.card("renders").textContent, /read-only/);
  assert.match(row(page.card("projects"), "published"), /Synchronized at last check/);
  assert.match(row(page.card("projects"), "check"), /Last successful check: .*\(just now\)/);
});

test("a disconnected volume is neither synchronized nor zero", async () => {
  const page = await open(report([bare("archive", "disconnected"), bare("old", "disconnected", "stale_record")]));
  for (const card of page.cards()) {
    assert.match(row(card, "local"), /Unknown/);
    assert.match(row(card, "published"), /Unknown/);
    assert.match(row(card, "check"), /No live check/);
    assert.match(card.textContent, /Cache and upload metrics are unavailable/);
    assert.doesNotMatch(card.textContent, /synchronized|\b0\b/i);
  }
  assert.match(row(page.card("old"), "next"), /Mount it again/);
  assert.match(row(page.card("old"), "next"), /Keep its local cache/);
});

test("states without evidence explain themselves", async () => {
  const mount = { mount_point: "Z:", bridge: null, read_only: null, started_unix_ms: null };
  const cases = [
    ["starting", "mount_starting", "starting", "Starting"],
    ["failed", "mount_failed", "failed", "Mount failed"],
    ["unknown", "diagnostics_unavailable", "unknown", "Unknown"],
    ["unknown", "multiple_mounts", "unknown", "Unknown"],
    ["unknown", "unrecognized_status", "unknown", "Unknown"],
    ["unknown", "discovery_incomplete", "unknown", "Unknown"],
    // Values added within v1.
    ["paused", "new_reason", "unknown", "Unknown"],
    ["constructor", "constructor", "unknown", "Unknown"],
    ["failed", "new_reason", "failed", "Mount failed"],
  ];
  for (const [state, reason, shown, label] of cases) {
    const page = await open(report([bare("demo", state, reason, mount)]));
    const [card] = page.cards();
    assert.equal(card.dataset.state, shown, state);
    assert.match(row(card, "state"), new RegExp(label), state);
    assert.ok(row(card, "next").length > 20, reason);
    assert.doesNotMatch(row(card, "next"), /No action needed/, reason);
    assert.match(row(card, "published"), /Unknown/);
    assert.doesNotMatch(card.textContent, /undefined|null|NaN|function|\b0\b/);
  }
});

test("local acceptance, local durability and publication are separate", async () => {
  const page = await open(report([live((v) => {
    v.sync.outbound = "pending";
    v.sync.actions = ["wait_for_publication"];
    v.sync.phases.local_durability = "pending";
    Object.assign(v.transfer, { pending_uploads: 2, pending_upload_bytes: 4096, active_uploads: 1, oldest_pending_upload_age_ms: 65_000 });
    v.cache.dirty_bytes = 4096;
  })]));
  const [card] = page.cards();
  assert.equal(card.dataset.state, "mounted");
  assert.match(row(card, "local"), /Writes accepted; some data is not synced to the local disk yet/);
  assert.match(row(card, "published"), /Not fully published yet/);
  assert.match(row(card, "next"), /Keep the volume mounted/);
  assert.match(row(card, "pending-uploads"), /2 \(4\.0 KiB\)/);
  assert.match(row(card, "pending-uploads"), /oldest 1 min/);
  assert.match(row(card, "unpublished"), /4\.0 KiB of 2\.0 GiB/);

  const unproven = await open(report([live((v) => { v.sync.phases.local_durability = "unknown"; })]));
  assert.match(row(unproven.cards()[0], "local"), /Writes accepted; local disk sync not confirmed/);
  const failed = await open(report([live((v) => {
    v.state = "degraded"; v.reason = "attention_required";
    v.sync.outbound = "failed"; v.sync.actions = ["investigate_failure"];
    v.recent_events = [{ sequence: 3, generated_unix_ms: 1_797_999_990_000, subsystem: "zeroio", kind: "publish_failed" }];
  })]));
  assert.match(row(failed.cards()[0], "published"), /Publication failed/);
  assert.match(row(failed.cards()[0], "next"), /Keep the local cache/);
  assert.match(failed.cards()[0].textContent, /Recent publication failure/);
});

test("a degraded volume shows its connection and next action", async () => {
  const page = await open(report([live((v) => {
    v.state = "degraded"; v.reason = "attention_required";
    v.sync.metadata_service = "disconnected"; v.sync.inbound = "unknown";
    v.sync.actions = ["check_connection", "investigate_failure"];
    v.metadata.last_error = "remote_unavailable";
  })]));
  const [card] = page.cards();
  assert.equal(card.dataset.state, "degraded");
  assert.match(row(card, "metadata"), /Disconnected.*remote unavailable/);
  assert.match(row(card, "incoming"), /Unknown/);
  assert.match(row(card, "next"), /Check access to the metadata service/);
});

test("a stale sample keeps last known work but proves nothing", async () => {
  const stale = (outbound) => live((v) => {
    v.state = "unknown"; v.reason = "sample_not_fresh";
    Object.assign(v.sync, { validity: "stale", age_ms: 5000, outbound, actions: ["refresh"], inbound: "unknown", metadata_service: "unknown" });
  });
  let page = await open(report([stale("pending")]));
  let [card] = page.cards();
  assert.equal(card.dataset.state, "unknown");
  assert.match(row(card, "published"), /Not fully published yet \(last known\)/);
  assert.match(row(card, "check"), /No current check.*5 s old.*stale/);
  assert.doesNotMatch(row(card, "check"), /Last successful check/);
  assert.match(card.textContent, /Last known values/);
  assert.match(row(card, "metadata"), /Unknown/);
  // Even a contradictory report cannot turn an old sample into confirmation.
  page = await open(report([stale("synchronized")]));
  assert.match(row(page.cards()[0], "published"), /Unknown/);
  assert.doesNotMatch(page.cards()[0].textContent, /synchronized/i);
});

test("missing measurements are unknown, measured zero is zero", async () => {
  const zero = await open(report([live()]));
  assert.match(row(zero.cards()[0], "pending-uploads"), /0 \(0 B\)/);
  const page = await open(report([live((v) => {
    for (const group of ["cache", "transfer", "metadata"])
      for (const key of Object.keys(v[group])) v[group][key] = null;
    v.recent_events = null;
  })]));
  const [card] = page.cards();
  for (const label of ["unpublished", "disk", "cache-hits", "pending-uploads", "uploaded", "downloaded"])
    assert.match(row(card, label), /Unknown/, label);
});

test("pending upload size follows its reported coverage", async () => {
  const shown = async (complete) => row((await open(report([live((v) => {
    Object.assign(v.transfer, { pending_uploads: 2, pending_upload_bytes: 4096, pending_upload_bytes_complete: complete });
  })]))).cards()[0], "pending-uploads");
  assert.equal(await shown(true), "Waiting to upload 2 (4.0 KiB)");
  assert.equal(await shown(false), "Waiting to upload 2 (at least 4.0 KiB)");
  // An older mount omits the marker and may have estimated the size.
  assert.equal(await shown(null), "Waiting to upload 2 (size unknown)");
});

test("unrecognized enum values are unknown", async () => {
  // The second name exists on every JavaScript object.
  for (const value of ["later_value", "constructor"]) {
    const page = await open(report([live((v) => {
      Object.assign(v.sync, { outbound: value, inbound: value, metadata_service: value });
      Object.assign(v.sync.phases, { accepted_writes: value, local_durability: value });
    })]));
    const [card] = page.cards();
    assert.equal(row(card, "local"), "Local data Unknown");
    assert.equal(row(card, "published"), "Published Unknown");
    assert.equal(row(card, "metadata"), "Metadata service Unknown");
    assert.equal(row(card, "incoming"), "Incoming changes Unknown");
  }
});

test("low disk space uses the Doctor threshold", async () => {
  const disk = async (available, total) => row((await open(report([live((v) => {
    v.cache.disk_available_bytes = available; v.cache.disk_total_bytes = total;
  })]))).cards()[0], "disk");
  const [card] = (await open(report([live((v) => {
    v.cache.disk_available_bytes = 1; v.cache.disk_total_bytes = 100;
  })]))).cards();
  assert.equal(row(card, "next"), "Next action Free some space on the cache disk.");
  assert.match(await disk(10, 101), /Low space/);
  assert.doesNotMatch(await disk(10, 100), /Low space/);
  assert.match(await disk(0, 100), /Low space/);
  assert.doesNotMatch(await disk(null, null), /Low space/);
});

test("losing the service withdraws every current claim and recovers", async () => {
  const good = report([bare("archive", "disconnected"), live()]);
  const page = await open(good, new Error("refused"));
  await page.advance(2000);
  assert.equal(page.requests.length, 2);
  assert.match(page.nodes.notice.textContent, /Cannot reach the dashboard service/);
  assert.equal(page.card("projects").dataset.state, "unknown");
  assert.match(row(page.card("projects"), "state"), /last reported: mounted/i);
  assert.equal(page.card("archive").dataset.state, "unknown");
  assert.match(row(page.card("projects"), "published"), /Unknown/);
  assert.match(row(page.card("projects"), "check"), /Last successful check/);
  assert.match(page.nodes.summary.textContent, /status unknown/);
  assert.doesNotMatch(page.nodes.volumes.textContent, /synchronized/i);
  page.replies.splice(0, page.replies.length, good);
  await page.advance(2000);
  assert.equal(page.card("projects").dataset.state, "mounted");
  assert.equal(page.nodes.notice.hidden, true);
});

test("an unsupported or malformed report is an error", async () => {
  for (const body of [{ api_version: 2, volumes: [] }, { api_version: 1 }, null, { api_version: 1, volumes: [null] }]) {
    const page = await open({ body });
    assert.equal(page.nodes.empty.hidden, true);
    assert.match(page.nodes.notice.textContent, /unsupported report/);
  }
});

test("refresh is bounded to one request at a time and pauses when hidden", async () => {
  const page = await open(report([live()]));
  assert.equal(page.requests.length, 1);
  assert.equal(page.requests[0].url, "/api/v1/status");
  assert.ok(page.requests[0].options.signal, "each request has a deadline");
  const [card] = page.cards();
  await page.advance(10_000);
  assert.equal(page.requests.length, 6);
  assert.equal(page.cards()[0], card, "an unchanged card is not rebuilt");
  await page.setVisible(false);
  await page.advance(60_000);
  assert.equal(page.requests.length, 6);
  page.replies.splice(0, page.replies.length, new Error("refused"));
  await page.setVisible(true);
  assert.equal(page.requests.length, 7);
  assert.equal(page.cards()[0].dataset.state, "unknown", "the minute-old report is not current");
});

test("a tab opened in the background waits until it is shown", async () => {
  const page = await openAs("hidden", report([live()]));
  await page.advance(60_000);
  assert.equal(page.requests.length, 0);
  assert.equal(page.timers.size, 0);
  await page.setVisible(true);
  assert.equal(page.requests.length, 1);
  assert.equal(page.cards()[0].dataset.state, "mounted");
});

test("a tab hidden during a request does not schedule another", async () => {
  let answer;
  const slow = new Promise((resolve) => { answer = resolve; });
  const page = await open(report([live()]), slow);
  await page.advance(2000);
  await page.setVisible(false);
  answer({ ok: true, status: 200, json: async () => report([live()]).body });
  await settle();
  await page.advance(60_000);
  assert.equal(page.requests.length, 2);
  assert.equal(page.timers.size, 0);
});

test("a report expires while the next reply is still outstanding", async () => {
  const page = await open(report([live()]), "hang");
  await page.advance(9000);
  assert.equal(page.requests.length, 2, "no second request piles up");
  assert.equal(page.cards()[0].dataset.state, "mounted");
  assert.match(row(page.cards()[0], "check"), /9 s ago/);
  await page.advance(2000);
  assert.equal(page.cards()[0].dataset.state, "unknown");
  assert.match(page.nodes.notice.textContent, /out of date/);
});

test("a clock change withdraws the current report", async () => {
  const page = await open(report([live()]), "hang");
  page.jump(-3_600_000);
  await page.setVisible(true);
  assert.equal(page.cards()[0].dataset.state, "unknown");
});

test("last successful check survives a later unanswered check", async () => {
  const mount = { mount_point: "/mnt/projects", bridge: null, read_only: null, started_unix_ms: null };
  const page = await open(report([live()]), report([bare("projects", "unknown", "diagnostics_unavailable", mount)]));
  await page.advance(2000);
  assert.match(row(page.cards()[0], "check"), /No current check.*Last successful check: /);
});

test("names and paths are rendered as text", async () => {
  const name = '<img src=x onerror="alert(1)">';
  const page = await open(report([live((v) => { v.name = name; v.mount.mount_point = "</dd><script>"; })]));
  assert.ok(page.card(name));
  assert.match(page.cards()[0].textContent, /<\/dd><script>/);
});
