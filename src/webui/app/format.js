// Value formatting. A value absent from a response renders as NOT_REPORTED,
// never as 0.

export const NOT_REPORTED = '—';

export const isNum = (v) => typeof v === 'number' && !Number.isNaN(v);

const KIB = 1024;
const UNITS = ['B', 'KiB', 'MiB', 'GiB', 'TiB', 'PiB'];

// Bytes to a binary-unit string: 1536 -> "1.5 KiB".
export function bytes(n) {
  if (!isNum(n)) return NOT_REPORTED;
  let i = 0;
  let v = n;
  while (Math.abs(v) >= KIB && i < UNITS.length - 1) { v /= KIB; i += 1; }
  const digits = i === 0 || Math.abs(v) >= 100 ? 0 : 1;
  return `${v.toFixed(digits)} ${UNITS[i]}`;
}

// CPU and GPU counts: at most 2 decimals, trailing zeros dropped.
export function count(n) {
  if (!isNum(n)) return NOT_REPORTED;
  return String(parseFloat(n.toFixed(2)));
}

// The controller reports mem and disk in MiB and the rest as counts.
export function resource(name, v) {
  if (name === 'mem' || name === 'disk') {
    return isNum(v) ? bytes(v * KIB * KIB) : NOT_REPORTED;
  }
  return count(v);
}

// "TASK_RUNNING" -> "running".
export const taskState = (s) => (s ? s.replace(/^TASK_/, '').toLowerCase() : NOT_REPORTED);

// Seconds since the epoch, as the controller reports them, to a local
// "2026-12-11 18:37:37" string.
export function localTime(seconds) {
  if (!isNum(seconds) || seconds <= 0) return '';
  const d = new Date(seconds * 1000);
  const pad = (x) => String(x).padStart(2, '0');
  return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())} ` +
    `${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}`;
}

// A duration in seconds to its two largest units: "3d 4h", "5m 12s".
export function duration(seconds) {
  if (!isNum(seconds) || seconds < 0) return NOT_REPORTED;
  const parts = [['d', 86400], ['h', 3600], ['m', 60], ['s', 1]];
  let rest = Math.floor(seconds);
  const out = [];
  for (const [unit, size] of parts) {
    const n = Math.floor(rest / size);
    rest -= n * size;
    if (n > 0 || out.length > 0) out.push(`${n}${unit}`);
    if (out.length === 2) break;
  }
  return out.length ? out.join(' ') : '0s';
}

// A node's name for people: its `host` attribute when the operator set one,
// otherwise its registered hostname. `address` is the registered hostname
// when it differs from the name, otherwise null.
export function nodeName(node) {
  const host = node && node.attributes ? node.attributes.host : undefined;
  if (typeof host === 'string' && host !== '' && host !== node.hostname) {
    return {name: host, address: node.hostname};
  }
  return {name: node ? node.hostname : '', address: null};
}
