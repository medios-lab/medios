// The controller's read-only page: nodes, live tasks grouped by node, and
// frameworks, refreshed every REFRESH_MS. Scope and decisions: #49.
import {h, render} from 'preact';
import {useState, useEffect} from 'preact/hooks';
import htm from 'htm';
import {refresh, RequestError} from './data.js';
import {REFRESH_MS, STALE_AFTER_REFRESHES, TASK_PAGE_LIMIT, TASK_PAGE_SIZE} from './config.js';
import {resource, count, taskState, localTime, duration, nodeName, isNum, NOT_REPORTED} from './format.js';

const html = htm.bind(h);
const RESOURCES = ['cpus', 'mem', 'gpus', 'disk'];

// Polls the controller. Keeps the last good model when a refresh fails, so
// the page shows stale data marked as stale rather than nothing.
function useController() {
  const [state, setState] = useState({model: null, error: null, now: Date.now()});
  useEffect(() => {
    let live = true;
    let timer;
    const tick = async () => {
      try {
        const model = await refresh();
        if (live) setState({model, error: null, now: Date.now()});
      } catch (e) {
        if (live) setState((s) => ({...s, error: e, now: Date.now()}));
      }
      if (live) timer = setTimeout(tick, REFRESH_MS);
    };
    tick();
    const clock = setInterval(() => live && setState((s) => ({...s, now: Date.now()})), 1000);
    return () => { live = false; clearTimeout(timer); clearInterval(clock); };
  }, []);
  return state;
}

function errorText(e) {
  if (e instanceof RequestError && (e.status === 401 || e.status === 403)) {
    return `${e.message}. The controller requires credentials for its read-only routes; reload the page to sign in.`;
  }
  return e.message;
}

function Status({model, error, now}) {
  const age = model ? (now - model.fetchedAt) / 1000 : null;
  const stale = age !== null && age * 1000 > STALE_AFTER_REFRESHES * REFRESH_MS;
  return html`
    <div class=${`status ${error || stale ? 'bad' : ''}`} role="status">
      ${model
        ? html`Refreshed ${duration(age)} ago at ${localTime(model.fetchedAt / 1000)}${stale ? ' (stale)' : ''}`
        : 'Not refreshed yet'}
      ${error && html`<div class="err">Last refresh failed: ${errorText(error)}</div>`}
    </div>`;
}

function Usage({name, used, total}) {
  const frac = isNum(used) && isNum(total) && total > 0 ? Math.min(1, used / total) : null;
  return html`
    <div class="usage">
      <span class="rname">${name}</span>
      <span class="rval">${resource(name, used)} / ${resource(name, total)}</span>
      <span class="bar">${frac !== null && html`<span style=${`width:${(frac * 100).toFixed(1)}%`}></span>`}</span>
    </div>`;
}

function NodeCard({node, liveTasks, now}) {
  const {name, address} = nodeName(node);
  const res = node.resources || {};
  const used = node.used_resources || {};
  const attrs = Object.entries(node.attributes || {}).sort(([a], [b]) => a.localeCompare(b));
  const since = node.reregistered_time || node.registered_time;
  return html`
    <article class=${`card ${node.active ? '' : 'inactive'}`}>
      <header>
        <strong>${name}</strong>
        <span class=${`badge ${node.active ? 'ok' : 'bad'}`}>${node.active ? 'active' : 'inactive'}</span>
        <span class="muted small">${liveTasks} live task${liveTasks === 1 ? '' : 's'}</span>
      </header>
      ${address && html`<div class="muted small">${address}</div>`}
      <div class="usages">
        ${RESOURCES.filter((r) => r in res).map((r) => html`<${Usage} name=${r} used=${used[r]} total=${res[r]} />`)}
      </div>
      ${attrs.length > 0 && html`
        <div class="attrs">${attrs.map(([k, v]) => html`<span class="chip">${k}=${String(v)}</span>`)}</div>`}
      <div class="muted small">Registered ${localTime(since)} (${duration(now / 1000 - since)} ago)</div>
    </article>`;
}

function Nodes({model, liveByNode, now}) {
  const nodes = model.nodes.slice().sort((a, b) =>
    (a.active === b.active ? 0 : a.active ? 1 : -1) ||
    nodeName(a).name.localeCompare(nodeName(b).name, 'en', {numeric: true}));
  const inactive = nodes.filter((n) => !n.active).length;
  return html`
    <section id="nodes">
      <h2>Nodes <span class="muted">${nodes.length}${inactive ? `, ${inactive} inactive` : ''}</span></h2>
      ${nodes.length === 0 && html`<p class="empty">No nodes are registered with this controller.</p>`}
      ${nodes.map((n) => html`<${NodeCard} key=${n.id} node=${n} liveTasks=${(liveByNode.get(n.id) || []).length} now=${now} />`)}
    </section>`;
}

// Seconds since the task first reported TASK_RUNNING, or since its first
// status when it has not run yet.
function runningFor(task, now) {
  const statuses = task.statuses || [];
  const running = statuses.find((s) => s.state === 'TASK_RUNNING') || statuses[0];
  return running ? now / 1000 - running.timestamp : null;
}

function Tasks({model, liveByNode, frameworkNames, now}) {
  const nodesById = new Map(model.nodes.map((n) => [n.id, n]));
  const groups = [...liveByNode.entries()].map(([nodeId, tasks]) => ({
    nodeId, tasks, name: nodesById.has(nodeId) ? nodeName(nodesById.get(nodeId)).name : nodeId,
  })).sort((a, b) => a.name.localeCompare(b.name, 'en', {numeric: true}));
  return html`
    <section id="tasks">
      <h2>Live tasks <span class="muted">${model.tasks.length}</span></h2>
      ${!model.tasksComplete && html`
        <p class="warn">Showing ${model.tasks.length} of ${model.expectedTasks} live tasks: the page
          reads at most ${TASK_PAGE_LIMIT * TASK_PAGE_SIZE} of the controller's most recent tasks per refresh.</p>`}
      ${groups.length === 0 && html`<p class="empty">No live tasks.</p>`}
      ${groups.map((g) => html`
        <div class="group" key=${g.nodeId}>
          <h3>${g.name} <span class="muted">${g.tasks.length}</span></h3>
          <ul class="tasks">
            ${g.tasks.map((t) => html`
              <li key=${t.id}>
                <div class="tname">${t.name || t.id}</div>
                <div class="tmeta">
                  <span class=${`state s-${taskState(t.state)}`}>${taskState(t.state)}</span>
                  <span>${frameworkNames.get(t.framework_id) || t.framework_id}</span>
                  <span>${duration(runningFor(t, now))}</span>
                  ${t.resources && html`<span class="muted">${count(t.resources.cpus)} cpu, ${resource('mem', t.resources.mem)}${t.resources.gpus ? `, ${count(t.resources.gpus)} gpu` : ''}</span>`}
                </div>
              </li>`)}
          </ul>
        </div>`)}
    </section>`;
}

function Frameworks({model}) {
  const fws = model.frameworks.slice().sort((a, b) => (a.name || '').localeCompare(b.name || ''));
  const n = (f, s) => (isNum(f[s]) ? f[s] : NOT_REPORTED);
  return html`
    <section id="frameworks">
      <h2>Frameworks <span class="muted">${fws.length}</span></h2>
      ${fws.length === 0 && html`<p class="empty">No frameworks are registered.</p>`}
      <ul class="frameworks">
        ${fws.map((f) => html`
          <li key=${f.id}>
            <div><strong>${f.name}</strong>
              <span class=${`badge ${f.active ? 'ok' : 'bad'}`}>${f.active ? 'active' : 'inactive'}</span></div>
            <div class="counts small">
              <span>running ${n(f, 'TASK_RUNNING')}</span>
              <span>staging ${n(f, 'TASK_STAGING')}</span>
              <span>finished ${n(f, 'TASK_FINISHED')}</span>
              <span>failed ${n(f, 'TASK_FAILED')}</span>
              <span>killed ${n(f, 'TASK_KILLED')}</span>
              <span>lost ${n(f, 'TASK_LOST')}</span>
            </div>
          </li>`)}
      </ul>
    </section>`;
}

function App() {
  const {model, error, now} = useController();
  const liveByNode = new Map();
  if (model) {
    for (const t of model.tasks) {
      if (!liveByNode.has(t.node_id)) liveByNode.set(t.node_id, []);
      liveByNode.get(t.node_id).push(t);
    }
  }
  const frameworkNames = new Map(model ? model.frameworks.map((f) => [f.id, f.name]) : []);
  return html`
    <header class="top">
      <span class="brand">medios</span>
      ${model && html`<span class="who">${model.controller} · ${model.version.version}
        ${model.version.git_sha ? ` · ${model.version.git_sha.slice(0, 9)}` : ''}</span>`}
    </header>
    <nav class="jump"><a href="#nodes">Nodes</a><a href="#tasks">Tasks</a><a href="#frameworks">Frameworks</a></nav>
    <main>
      <${Status} model=${model} error=${error} now=${now} />
      ${model && html`
        <${Nodes} model=${model} liveByNode=${liveByNode} now=${now} />
        <${Tasks} model=${model} liveByNode=${liveByNode} frameworkNames=${frameworkNames} now=${now} />
        <${Frameworks} model=${model} />`}
    </main>`;
}

render(html`<${App} />`, document.getElementById('app'));
