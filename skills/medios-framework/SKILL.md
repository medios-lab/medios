---
name: medios-framework
description: Write a correct Medios HTTP v1 scheduler framework in Python, Go, or raw HTTP. Covers SUBSCRIBE capabilities (GPU_RESOURCES, PARTITION_AWARE, MULTI_ROLE, EXTERNAL_RESOURCES), principal and OS user rules, RecordIO framing, Medios-Stream-Id correlation, metadata-preserving resource carving, gang REQUEST shapes, update acknowledgement, reconciliation, and teardown.
---

# Write a Medios HTTP v1 Scheduler Framework

In Medios, scheduling policy lives in the external framework talking to `POST /api/v1/scheduler` on `medios-controller`. Either use `medios_sdk` (`medios-sdk-python` / `medios-sdk-go`) or speak HTTP/1.1 JSON + RecordIO directly.

## Mandatory Protocol Invariants

Violating any of the eight rules below produces silent non-offers, `400 Bad Request`, `TASK_LOST`, or `REASON_TASK_INVALID`:

| Invariant | Required wire shape | Failure if omitted |
|---|---|---|
| 1. Framework & task principals (`DR-037`) | Non-empty `framework_info.principal` on `SUBSCRIBE`, plus `TaskInfo.principal` matching `(operator\|team\|run):[A-Za-z0-9._-]+` on every launched task | `SUBSCRIBE` returns `400 Bad Request` (when HTTP auth is off); `LAUNCH` fails with `TASK_ERROR` / `REASON_TASK_INVALID` |
| 2. Existing OS user (`#187`) | `framework_info.user` set to an OS username present on every target node (e.g. `pwd.getpwuid(os.getuid()).pw_name` locally, `"root"` or `"ubuntu"` on Linux hosts) | `medios-node` fails `setuid` before fork; task ends `TASK_LOST` with no sandbox logs |
| 3. GPU & partition capabilities | Include `{"type":"GPU_RESOURCES"}` and `{"type":"PARTITION_AWARE"}` in `framework_info.capabilities` | Controller filters out GPU nodes from `OFFERS`; partitioned tasks report legacy `TASK_LOST` |
| 4. `Medios-Stream-Id` header | Read `Medios-Stream-Id` from the `SUBSCRIBE` response headers; send it on every `ACCEPT`, `DECLINE`, `REVIVE`, `SUPPRESS`, `REQUEST`, `ACKNOWLEDGE`, `KILL`, `RECONCILE`, and `TEARDOWN` (never on `SUBSCRIBE`) | Controller rejects calls with `400` / `403` |
| 5. RecordIO framing | Parse `SUBSCRIBE` chunks as `<ascii-decimal-byte-length>\n<exact-utf8-bytes>`, never line-oriented `splitlines()` | Split chunks or multi-KB `OFFERS` events fail JSON decoding |
| 6. Exact-equality `Resource.metadata` carving | Key resource matching and carving on `(name, normalized_metadata_labels)` and copy the offer's `metadata` and `allocation_info` onto `TaskInfo.resources` | Typed resources (e.g. `gpus` with `class=h100`) fail validation or cannot be summed |
| 7. Prompt offer disposition & idle suppression | Reply to every offer with `ACCEPT` or `DECLINE` (`filters.refuse_seconds`), and send `SUPPRESS` when the queue is empty (`REVIVE` when new work arrives) | Unanswered offers stay locked to your framework, starving sibling frameworks |
| 8. `ACKNOWLEDGE` and in-stream `TEARDOWN` | Send `ACKNOWLEDGE` for every `UPDATE` carrying a `uuid`; send `TEARDOWN` **before** closing the `SUBSCRIBE` stream | Unacked updates retransmit indefinitely; `TEARDOWN` after stream close fails with `Framework cannot be found` |

## Minimal Dependency-Free Python Reference Scheduler

```python
import json, os, pwd, urllib.request, uuid
import http.client
from urllib.parse import urlsplit

def run_one_task(controller_url: str, cmd: str, cpus: float = 0.5, mem_mb: float = 128.0) -> str:
    u = urlsplit(controller_url)
    user = pwd.getpwuid(os.getuid()).pw_name
    principal = "run:example-framework"

    sub_conn = http.client.HTTPConnection(u.hostname, u.port or 5050, timeout=30)
    sub_body = json.dumps({
        "type": "SUBSCRIBE",
        "subscribe": {
            "framework_info": {
                "user": user,
                "name": "minimal-http-framework",
                "principal": principal,
                "role": "*",
                "failover_timeout": 0.0,
                "capabilities": [
                    {"type": "GPU_RESOURCES"},
                    {"type": "PARTITION_AWARE"},
                ],
            }
        },
    }).encode()
    sub_conn.request("POST", "/api/v1/scheduler", body=sub_body, headers={
        "Content-Type": "application/json",
        "Accept": "application/json",
    })
    resp = sub_conn.getresponse()
    if resp.status != 200:
        raise RuntimeError(f"SUBSCRIBE HTTP {resp.status}: {resp.read()!r}")
    stream_id = resp.getheader("Medios-Stream-Id")

    def call(payload: dict) -> None:
        req = urllib.request.Request(
            f"{controller_url}/api/v1/scheduler",
            data=json.dumps(payload).encode(),
            headers={
                "Content-Type": "application/json",
                "Accept": "application/json",
                "Medios-Stream-Id": stream_id,
            },
        )
        with urllib.request.urlopen(req, timeout=15) as r:
            assert r.status in (200, 202)

    buf = bytearray()
    fw_id = None
    launched = False
    container_id = None
    node_id = None
    task_id = f"task-{uuid.uuid4().hex[:8]}"

    try:
        while True:
            chunk = resp.read1(4096) if hasattr(resp, "read1") else resp.read(1)
            if not chunk:
                raise RuntimeError("SUBSCRIBE stream closed unexpectedly")
            buf.extend(chunk)
            while True:
                nl = buf.find(b"\n")
                if nl < 0:
                    break
                size = int(bytes(buf[:nl]))
                if len(buf) < nl + 1 + size:
                    break
                ev = json.loads(bytes(buf[nl + 1 : nl + 1 + size]))
                del buf[: nl + 1 + size]

                t = ev["type"]
                if t == "SUBSCRIBED":
                    fw_id = ev["subscribed"]["framework_id"]["value"]
                elif t == "OFFERS":
                    for offer in ev["offers"].get("offers", []):
                        oid = offer["id"]
                        if launched:
                            call({"type": "DECLINE", "framework_id": {"value": fw_id},
                                  "decline": {"offer_ids": [oid], "filters": {"refuse_seconds": 30.0}}})
                            continue
                        # Carve cpus and mem preserving allocation_info
                        carved = []
                        for want_name, want_val in (("cpus", cpus), ("mem", mem_mb)):
                            match = next(
                                (r for r in offer.get("resources", [])
                                 if r.get("name") == want_name and r.get("type") == "SCALAR"
                                 and not r.get("metadata") and r["scalar"]["value"] >= want_val),
                                None,
                            )
                            if match:
                                c = json.loads(json.dumps(match))
                                c["scalar"] = {"value": want_val}
                                carved.append(c)
                        if len(carved) < 2:
                            call({"type": "DECLINE", "framework_id": {"value": fw_id},
                                  "decline": {"offer_ids": [oid], "filters": {"refuse_seconds": 5.0}}})
                            continue
                        node_id = offer["node_id"]["value"]
                        task_info = {
                            "name": task_id,
                            "task_id": {"value": task_id},
                            "node_id": offer["node_id"],
                            "principal": principal,
                            "resources": carved,
                            "command": {"shell": True, "value": cmd},
                        }
                        call({
                            "type": "ACCEPT",
                            "framework_id": {"value": fw_id},
                            "accept": {
                                "offer_ids": [oid],
                                "operations": [{"type": "LAUNCH", "launch": {"task_infos": [task_info]}}],
                                "filters": {"refuse_seconds": 5.0},
                            },
                        })
                        launched = True
                elif t == "UPDATE":
                    st = ev["update"]["status"]
                    if st.get("uuid"):
                        call({
                            "type": "ACKNOWLEDGE",
                            "framework_id": {"value": fw_id},
                            "acknowledge": {"node_id": st["node_id"], "task_id": st["task_id"], "uuid": st["uuid"]},
                        })
                    cid = st.get("container_status", {}).get("container_id", {}).get("value")
                    if cid:
                        container_id = cid
                    if st["state"] in (
                        "TASK_FINISHED", "TASK_FAILED", "TASK_KILLED", "TASK_ERROR",
                        "TASK_LOST", "TASK_DROPPED", "TASK_GONE", "TASK_GONE_BY_OPERATOR",
                    ):
                        call({"type": "TEARDOWN", "framework_id": {"value": fw_id}})
                        return st["state"]
    finally:
        sub_conn.close()
```

## Advanced Capabilities

### Attribute Placement (`OfferConstraints` vs. Client-Side Filtering)
- Never model static host traits (`os`, `gpu`, `containerizer`) as scalar resources (`linux:1` consumes the token per task). Use node `--attributes` instead.
- Filter server-side with `subscribe.offer_constraints` (`AttributeConstraint` predicates `Exists`, `TextEquals`, `TextMatches`) so non-matching nodes are never offered, or inspect `offer.attributes` client-side and `DECLINE` non-matching offers.
- An offer from a GPU-attributed node (`gpu:h100`) omits `gpus` from `offer.resources` whenever all GPUs on that node are currently allocated to running tasks. Always check `offer.resources` for `gpus >= requested` in addition to matching `offer.attributes`, and `DECLINE` residual CPU-only offers.

### Multi-Node Gang Admission (`REQUEST`)
- Send `{"type": "REQUEST", "framework_id": ..., "request": {"requests": [{"resources": [...]}, {"resources": [...]}]}}` listing one resource shape per required node (with optional `node_id` pinning). The allocator grants all shapes on distinct nodes in one `OFFERS` event or grants none.

### Coordinated External Resource Pools (`EXTERNAL_RESOURCES` v2)
- To co-allocate cluster-wide concurrency slots or consumable budgets (`medios-external-provider`) with node compute in a single `OFFERS` event:
  1. Enable `EXTERNAL_RESOURCES` and `MULTI_ROLE` capabilities on `FrameworkInfo`, list required pools in `external_resource_names`, and declare minimum per-task bundles in `offer_filters[<role>].min_allocatable_resources`.
  2. In each `OFFERS` event, pair a node offer (has `node_id`) with co-offered external pool offers (no `node_id`, carries `Offer.attributes["medios.erp.provider_name"]` and `Resource.provider_id`).
  3. Submit one `ACCEPT` listing `[node_offer_id, external_offer_ids...]` with a single-task `LAUNCH`. Tasks consuming `CONSUMABLE` pools receive `MEDIOS_ERP_CLAIM_ID` to settle actual spend against `/provider/settle`.

### Disconnection Recovery
- Persist `framework_id` and active `(task_id, node_id)` pairs in local durable storage (e.g. SQLite WAL) with a non-zero `failover_timeout` (e.g. `86400.0`).
- On stream drop, open a fresh `SUBSCRIBE` passing `framework_info.id = {"value": framework_id}` and top-level `framework_id = {"value": framework_id}`, then immediately send `RECONCILE` for all non-terminal tasks.
