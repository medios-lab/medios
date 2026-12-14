// Reads the controller's state for the page. Every request is a same-origin
// GET, so the browser sends the credentials it holds for this origin and
// the controller's HTTP authentication applies. The page reads only
// controller routes; it never calls a node.
import {REQUEST_TIMEOUT_MS, TASK_PAGE_SIZE, TASK_PAGE_LIMIT} from './config.js';

// Task states the page lists as live. Terminal states are left out.
export const LIVE_STATES = ['TASK_STAGING', 'TASK_STARTING', 'TASK_RUNNING', 'TASK_KILLING'];

export class RequestError extends Error {
  constructor(path, detail, status) {
    super(`${path}: ${detail}`);
    this.path = path;
    this.status = status;
  }
}

async function getJson(path) {
  const abort = new AbortController();
  const timer = setTimeout(() => abort.abort(), REQUEST_TIMEOUT_MS);
  let response;
  try {
    response = await fetch(path, {signal: abort.signal, headers: {Accept: 'application/json'}});
  } catch (e) {
    const detail = abort.signal.aborted
      ? `no response within ${REQUEST_TIMEOUT_MS / 1000} s`
      : 'request failed (controller unreachable)';
    throw new RequestError(path, detail);
  } finally {
    clearTimeout(timer);
  }
  if (!response.ok) {
    throw new RequestError(path, `HTTP ${response.status} ${response.statusText}`, response.status);
  }
  return response.json();
}

// Live tasks, read from /tasks a page at a time. /tasks lists live and
// finished tasks together, newest first, so paging continues until the
// page holds `expected` live tasks (the count /state-summary reports), the
// controller runs out of tasks, or TASK_PAGE_LIMIT pages have been read.
async function liveTasks(expected) {
  const live = [];
  let pages = 0;
  let exhausted = false;
  while (live.length < expected && pages < TASK_PAGE_LIMIT) {
    const offset = pages * TASK_PAGE_SIZE;
    const body = await getJson(`tasks?limit=${TASK_PAGE_SIZE}&offset=${offset}`);
    pages += 1;
    const tasks = body.tasks || [];
    for (const t of tasks) if (LIVE_STATES.includes(t.state)) live.push(t);
    if (tasks.length < TASK_PAGE_SIZE) { exhausted = true; break; }
  }
  return {tasks: live, pages, complete: live.length >= expected || exhausted};
}

function sumStates(rows, states) {
  let n = 0;
  for (const r of rows) for (const s of states) n += r[s] || 0;
  return n;
}

// One refresh: /state-summary, /version, then as many /tasks pages as the
// live task count needs. Resolves to the model the views render.
export async function refresh() {
  const [summary, version] = await Promise.all([getJson('state-summary'), getJson('version')]);
  const nodes = summary.nodes || [];
  const frameworks = summary.frameworks || [];
  const expected = sumStates(frameworks, LIVE_STATES);
  const live = expected > 0 ? await liveTasks(expected) : {tasks: [], pages: 0, complete: true};
  return {
    controller: summary.hostname,
    version,
    nodes,
    frameworks,
    tasks: live.tasks,
    expectedTasks: expected,
    tasksComplete: live.complete,
    taskPages: live.pages,
    fetchedAt: Date.now(),
  };
}
