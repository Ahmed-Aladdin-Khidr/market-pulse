import { test } from "node:test";
import assert from "node:assert/strict";
import { createConnection, backoff, STALL_MS } from "../conn.js";

class FakeWS {
  static all = [];
  constructor(url) { this.url = url; this.readyState = 0; this.closed = false; this.sent = []; FakeWS.all.push(this); }
  close() { this.closed = true; this.readyState = 3; }
  send(m) { this.sent.push(m); }
  // test helpers
  openNow() { this.readyState = 1; this.onopen?.(); }
  msg(o) { this.onmessage?.({ data: JSON.stringify(o) }); }
  dropNow() { this.readyState = 3; this.onclose?.(); }
}

function setup() {
  FakeWS.all = [];
  const clock = { t: 1000 }, timers = [], statuses = [], msgs = [];
  const c = createConnection({
    hosts: ["wss://a", "wss://b"], url: () => "x@depth20", WS: FakeWS,
    now: () => clock.t, schedule: (fn, ms) => timers.push({ fn, ms }),
    onStatus: (s) => statuses.push(s), onMessage: (m) => msgs.push(m),
  });
  return { c, clock, timers, statuses, msgs };
}

test("backoff doubles and caps at 8s", () => {
  assert.deepEqual([0, 1, 2, 3, 4, 5].map(backoff), [500, 1000, 2000, 4000, 8000, 8000]);
});

test("open marks live and passes messages through", () => {
  const { c, statuses, msgs } = setup();
  c.open(); const s = FakeWS.all[0];
  assert.equal(s.url, "wss://a?streams=x@depth20");
  s.openNow(); s.msg({ stream: "x", data: 1 });
  assert.equal(c.live, true);
  assert.deepEqual(statuses.at(-1), { live: true, fresh: true });
  assert.deepEqual(msgs, [{ stream: "x", data: 1 }]);
});

test("close marks stale, switches host, retries with backoff", () => {
  const { c, timers, statuses } = setup();
  c.open(); FakeWS.all[0].openNow(); FakeWS.all[0].dropNow();
  assert.equal(c.live, false);
  assert.deepEqual(statuses.at(-1), { live: false, fresh: false });
  assert.equal(timers.at(-1).ms, 500);
  timers.at(-1).fn();
  assert.equal(FakeWS.all[1].url.startsWith("wss://b"), true);
});

test("watchdog drops a socket that is open but silent", () => {
  const { c, clock, timers } = setup();
  c.open(); const s = FakeWS.all[0]; s.openNow();
  clock.t += STALL_MS; c.check();
  assert.equal(c.live, true, "not stalled at exactly the limit");
  clock.t += 1; c.check();
  assert.equal(c.live, false);
  assert.equal(s.closed, true);
  assert.equal(timers.length, 1);
});

test("messages keep the watchdog quiet", () => {
  const { c, clock } = setup();
  c.open(); const s = FakeWS.all[0]; s.openNow();
  for (let i = 0; i < 10; i++) { clock.t += 3000; s.msg({ stream: "x" }); c.check(); }
  assert.equal(c.live, true);
});

test("late events from an old socket are ignored", () => {
  const { c, timers, msgs } = setup();
  c.open(); const old = FakeWS.all[0]; old.openNow();
  c.drop(); timers.at(-1).fn(); const cur = FakeWS.all[1]; cur.openNow();
  old.onmessage?.({ data: '{"late":1}' }); old.onclose?.();
  assert.deepEqual(msgs, []);
  assert.equal(c.live, true);
  assert.equal(timers.length, 1, "old close did not schedule another reconnect");
});

test("backoff resets after a successful open", () => {
  const { c, timers } = setup();
  c.open(); FakeWS.all[0].dropNow(); timers.at(-1).fn();
  FakeWS.all[1].dropNow(); assert.equal(timers.at(-1).ms, 1000);
  timers.at(-1).fn(); FakeWS.all[2].openNow(); FakeWS.all[2].dropNow();
  assert.equal(timers.at(-1).ms, 500);
});

test("send only when the socket is open", () => {
  const { c } = setup();
  c.open(); const s = FakeWS.all[0];
  assert.equal(c.send({ a: 1 }), false);
  s.openNow(); c.send({ a: 1 });
  assert.deepEqual(s.sent, ['{"a":1}']);
});
