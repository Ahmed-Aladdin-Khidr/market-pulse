// Reconnecting WebSocket with backoff, host fallback and a stall watchdog.
// Pure of DOM so it can be unit-tested with fakes (node --test).
export const STALL_MS = 5000;
export const backoff = (retry) => Math.min(8000, 500 * 2 ** retry);

export function createConnection({ hosts, url, onMessage, onStatus, WS = globalThis.WebSocket,
  now = () => Date.now(), schedule = (fn, ms) => setTimeout(fn, ms), stallMs = STALL_MS }) {
  let ws = null, hostIx = 0, retry = 0, lastMsg = 0, live = false;

  function open() {
    const sock = new WS(`${hosts[hostIx]}?streams=${url()}`);
    ws = sock;
    sock.onopen = () => { if (ws !== sock) return; retry = 0; lastMsg = now(); live = true; onStatus({ live: true, fresh: true }); };
    sock.onmessage = (e) => { if (ws !== sock) return; lastMsg = now(); onMessage(JSON.parse(e.data)); };
    sock.onclose = () => { if (ws === sock) drop(); };
  }
  // Leave the current socket for good and plan the next one.
  function drop() {
    const old = ws; ws = null;
    if (old) { old.onopen = old.onmessage = old.onclose = null; try { old.close(); } catch {} }
    live = false; onStatus({ live: false, fresh: false });
    hostIx = (hostIx + 1) % hosts.length;
    schedule(open, backoff(retry++));
  }
  // Call every second: a socket that is open but silent is treated as dead.
  function check() {
    if (ws && live && now() - lastMsg > stallMs) drop();
  }
  return {
    open, check, drop,
    send: (msg) => ws?.readyState === 1 && ws.send(JSON.stringify(msg)),
    get live() { return live; },
  };
}
