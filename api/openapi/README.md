# Medios OpenAPI

This directory contains OpenAPI descriptions for the public Medios HTTP
surfaces.

The specs are split by daemon instead of collapsed into one path map because
the controller and node intentionally expose overlapping paths such as
`/api/v1`, `/state`, `/flags`, and `/health`. A single OpenAPI document cannot
define two different operations for the same method and path without lying
about the runtime API. Tooling that wants a multi-document Swagger UI can list
both specs.

- `controller.openapi.json` describes controller routes, including the
  scheduler endpoint hosted by the controller, controller internals such as
  the allocator and registrar debug routes, and shared process utility routes.
- `node.openapi.json` describes node routes, including executor and resource
  provider endpoints hosted by the node, and shared process utility routes.

Both specs include common libprocess/Medios routes exposed by the daemons:
`/files/*`, `/help`, `/logging/toggle`, `/memory-profiler/*`,
`/metrics/snapshot`, `/profiler/*`, `/system/stats.json`, `/version`, and
`/__processes__`.

`swagger-config.json` lists both specs for Swagger UI deployments that support
multiple OpenAPI documents.

The v1 APIs are typed RPC-style POST endpoints. For example, controller
operator calls use `POST /api/v1`, and the body `type` field selects the
logical call such as `GET_HEALTH` or `RESERVE_RESOURCES`. Each v1 call and
event union (`ControllerCall`, `SchedulerCall`, `NodeCall`, `ExecutorCall`,
`ResourceProviderCall` and their responses and events) is a discriminated
`oneOf` of ProtoJSON schemas, one per call type, written from the messages in
`include/medios/v1/**/*.proto`. Protocol messages set
`additionalProperties: false`, so a field added to a v1 proto must be added to
the matching schema in both specs in the same change, or clients that
validate against the spec will reject the new field.

These files are the source of the published specs. The documentation site
builds its API reference from them; edit them here, not in the docs repository.

OpenAPI validation is intentionally not part of the default local CMake build;
see `docs/design/principles/FAC3-0024-openapi-validation-ci.md`.

CI validation is tracked in #202. When editing these specs, run the same pinned
containerized linter command used by that workflow. The command should lint both
daemon specs and use a pinned Redocly CLI image or digest, not `latest`.

The schemas are hand-maintained. There is no generator and no automated
check that a schema matches its proto message; until one exists, review a v1
proto change together with the schema change it requires.
