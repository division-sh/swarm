# Changelog

All notable changes to Division Swarm are documented here.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and
this project follows [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

Division Swarm is pre-1.0; the public surface may change between minor versions
until v1.0. Each entry below lists the platform-spec version it ships against.

## [0.8.0]

### Changed

- **Projects whose `platform_version` range ends at `<0.8.0` must update that
  range before upgrading.**
- Provider manifests containing `capabilities` are refused until the block is
  deleted. Ask `swarm describe pack` for the provider's declared and enforced
  capabilities.
- A login that Swarm renews by itself is no longer ended by a network failure or
  a rate limit during the renewal: the next call renews it again. Only a refusal
  by the provider ends it. `swarm connections status` shows the reason. A login
  that an earlier version already marked `refresh_failed` stays so; connect it
  once more. (#3300)
- Taking a sub-flow out of a run that still has instances of it is refused before the run moves. Put the sub-flow back and start again until parking is supported.
- An agent's model call has no built-in time limit any more. Until now it was cut
  off after 120 seconds with `anthropic`, `openai_compatible` and
  `openai_responses`, and after one hour with `claude_cli`. Now only the agent's
  `turn_timeout`, or a value you set in `llm.claude_cli.timeout`, limits it.
- Another program may look into the SQLite database while Swarm runs. Until now
  that could lose confirmed messages at the next kill, or end the server.
- An agent with memory answers after a person's decision even if the server ends
  during the model call on that decision. Until now the answer was lost.
- After a kill, an agent with memory first repeats the model call that was cut
  off and only then takes up the next message. Until now that message could go
  first, and the message whose call was cut off was given up.
- What customers write on WhatsApp while the server is down is answered after the
  start. Until now it was shown as delivered and nobody answered it. Messages
  lost before this update don't come back: look on the phone for chats without
  an answer. If a start is stopped or fails while a message waits, that one
  message is lost, and the output says so.
- A WhatsApp account stays connected when one of its messages is handled while
  another account reconnects. Until now it could be closed until the next start,
  and a start could end with an error. (#3358)

### Fixed

- After `swarm control stop` of a run whose agent was still waiting for the
  model, the server starts again. The start settles the open calls of a run that
  has ended as uncertain and doesn't make them again. A store that no longer
  started because of this starts with this version. (#3336)
- The server also starts again after a stop that came while customers were
  writing and that left an agent's model call open. The message is asked for once
  more, in a paused run after `swarm control continue`. (#3336)
- The server also starts again when it ended just before an agent's model call
  was sent and is started about two minutes later or more. That one message is
  given up, as before with an earlier start. (#3357)
- Stopping the server while a flow's step is running no longer leaves the message
  "in progress" for good. A step that hasn't begun when the stop comes waits for
  the next start and runs once. If a step can't be claimed or its end can't be
  stored, the error is in the server's log and the step is taken up again while
  the server runs. (#3304)
- The server also starts after a change to a timer's delay if the timer had gone
  off just before the stop. What it sent is handled once. (#3304)
- A message an agent has just taken up when the server is stopped is handled once
  instead of being lost. (#3304)
- The first `swarm serve` of a project with sub-flows no longer ends now and then
  with "readiness observation is stale". (#3364)
- A customer who writes again after their flow has ended is answered. Until now
  the agent's first message of the new round was given up unless the server had
  been restarted in between. (#3365)
- A customer's message no longer stays unanswered now and then until another
  message or a restart. (#3368)
- Two messages that a customer sends at the same moment after their flow has
  ended are both handled. Until now one of them was refused or given up with
  `instance_restarted`. (#3366)
- A webhook message for a customer who has only just written for the first time
  is answered with 202 instead of now and then with 503, although it was stored.
  (#3320)
- `swarm control pause --all` and `swarm control continue --all` work after a run
  was forked onto other files. Until now both were refused with
  `BUNDLE_SCOPE_REQUIRED`. (#3372)

### Fixed

- `swarm serve` starts again after a change of only the model or the provider in
  `swarm.yaml`, or of a built-in model by an update, while customers exist. Their
  agents go on with the new model. A model call that was cut off before the change
  is given up, and the start names the command that answers its message. (#3322)
- An agent with memory keeps its conversation when you change from an API to Claude
  Code or back. Claude Code gets the conversation so far as text with the first
  message after the change, which therefore costs more. If it is too long for the
  model, nothing is cut: the message fails and says how to go on. (#3322)

## [Unreleased]

Release target: v0.7.0 on November 7, 2026, without a second release candidate.
These notes describe merged source; the open readiness items below are not
release approval or a promise of old-store migration.

### Added

- A fork from the current state carries each memory-enabled agent's conversation
  for Anthropic, OpenAI-compatible and OpenAI Responses. The original and fork
  then keep separate histories. Agents using `claude_cli` still start without
  their conversation, as do all agents in forks from earlier points. The fork
  response names the agents whose conversations had already begun. An earlier
  fork of a fork also warns about inherited conversations without turns. (#3242)
- Declared typed events emitted from nested keyed or keyless flow instances now
  undergo their declared payload-schema validation. Payloads previously admitted
  as schema-less because of the owner lookup defect are refused if they do not
  match that schema. Existing stored events are unchanged. (#3107)
  For the tested run with a delivery to a keyless child beneath a keyed
  ancestor, master refused the selected fork during frontier admission
  (`platform.target_unreachable`, `contract_frontier_route_unresolved`):
  `ticket.cross` was stored as `schema_less` and had no route selector. With
  this correction, a selected fork of the same history is refused later, at
  the topology check. That case is not supported by this change. (#3109)

- A changed pending stage-gate offer is withdrawn atomically during an upgrade
  and replaced by one empty card from the same wait. Equal offers keep their
  issued card and input. Replacement preserves the stage clock; old controls
  remain inert, including after restoring an earlier source. (#3084)

- WhatsApp link notices use the configured operator's bound conversation and
  the existing delivery journal. Down and back notices each have a ten-minute
  creation cap; intervening observed drops are counted. Delayed deliveries can
  still arrive together. Terminal causes get one independent attention notice
  per cause until authenticated recovery. (#3011)
  Observation state is memory-only: restarting during an outage can announce
  it again; a healthy start does not reconstruct an earlier recovery. These
  notices are one `Swarm Notice:` line, with no acknowledgement or reference.
  They do not prove that the operator read them. If the operator link itself
  is down, no down notice is created for later delivery. On return, its single
  recovery notice adds the observed diagnostic cause to the back sentence.

- A WhatsApp send meeting a positively identified transient down link, with its
  original request responsibility still valid, completes as the ordinary failed
  activity for the flow to handle. Its existing failure envelope and causal
  identity are unchanged; no message, destination or diagnostic cause is added.
  A failed request is not held for recovery or sent automatically after restart;
  the flow must author a new attempt. Missing/unlinked accounts, permanent
  refusals and ownership/storage/cancellation failures retain their checks.
  A write that may already have reached the provider remains uncertain. (#3011)

- Retained WhatsApp transports reconnect on the same stored device after a
  positively identified transient drop, including registered accounts. Retries
  begin after five seconds, double to a two-hour interval, and continue while
  eligible; successful login resets the next outage to five seconds. (#3011)
  The schedule is process-local. Startup still checks retained pairing and
  physical ownership; positively absent or revoked devices print
  `Not linked: run swarm channel connect whatsapp`. Logout, replacement, ban,
  storage, capture and currentness failures never grant reconnect permission.

- A configured WhatsApp HITL/operator link going down prints one normal
  `ERROR WhatsApp disconnected: <short cause>` line, including registered
  accounts. Other accounts do not receive this new normal-output line.
  Only fixed, positively observed causes are reported; otherwise it says
  `cause unknown`. Existing learned-account journey messages remain. (#3011)
  `--verbose` adds sanitized socket/lifecycle facts on the error-output sink,
  including a local occurrence correlation ID. Provider and account identifiers,
  raw SDK errors, message bodies and keys are excluded.
  SDK keepalive timeout/restoration observations are verbose-only, not health
  changes or evidence of a disconnect cause. This adds no reconnect behavior.
  Output is written by the existing joined worker, not SDK cleanup callbacks;
  a blocked writer can therefore hold that worker and its shutdown join.

- Telegram deployment connect names the authenticated bot and supplies a
  prefilled send-code link, confirms the authenticated claimant without another
  yes/no prompt, and prints the operator-ready next commands. A newly committed
  operator binding sends `Swarm operator successfully connected` through the
  existing registered acknowledgement journal before terminal success; later
  connect, serve, restart and reset do not resend it. Account approval and
  provider credential/intake checks are unchanged. Human claim deadlines for
  both providers show local date/time to seconds with the timezone. (#2988)
  Interactive provider credentials keep hidden terminal entry before cancellable
  account confirmation.

- A newly bound registered WhatsApp operator receives one journaled
  `Swarm operator successfully connected` acknowledgement before connect reports
  success. Reconnect and restart do not resend it. (#2577)

- `swarm describe pack` lists selected providers and describes their admitted
  events, connector tools, provenance and target-scoped requirements. Tool detail
  and consumption fragments share the same typed readback; credentials and live
  readiness are not inferred from installed declarations. (#1963)

- Directory-owned workflow/provider source and scoped captured declarations retain
  exact source roots and artifacts through restart and fork recovery. This is the
  local pack-source model, not a hosted Hive registry. (#2791)
- Public service-mocked journeys cover every provider family in #2853 on both
  stores where persistence is involved, including signed webhooks, connectors,
  search, external MCP over HTTP and stdio, and OAuth connect/refresh. Slack's
  signed challenge/ingress and replay coverage completes the connector journey.
  Healthy coverage additions are not claimed as product-defect reproductions.
  (#2860, #2879, #2897, #2905, #2913)
- Advisory synthetic DeepSeek evidence is separate from deterministic CI. The
  stdio MCP check uses two real inference requests and verifies that the model
  consumes the linked tool result and copies its previously hidden receipt.
  This is not live acceptance of every provider, transport or device.
  (#2877, #2913)

### Changed

- The built-in Slack sender uses a pasted bot token instead of browser OAuth.
  Re-import the Slack pack, set `slack.bot_token`, and restart `serve`. Old
  OAuth records are left in place but no longer used by the built-in sender.
  Receiving still needs the Slack app's signing secret. Other providers'
  OAuth setup is unchanged. (#3170)

- Stage-gate cards with unchanged offers remain answerable after a compatible
  workflow upgrade. Answers and continuations use the run's current source;
  the issued card stays immutable. Exact API completion replay remains available
  after the completed run is unloaded, within existing completion retention.
  Changed offers still refuse; automatic card replacement is not included.
  (#3010)

- The registered acknowledgement uses a new closed nullable-bundle journal
  schema. Incompatible upgrade and downgrade stores refuse boot; there is no
  migration. Preserve the existing database, SDK state, proofs and credentials;
  select separate fresh state and pair again rather than transplanting it. (#2577)
- An rc.1 operator-channel proof store must be removed and the channel re-paired
  before starting v0.7. Strict loading is unchanged; its refusal now includes
  this operator action instead of only the retired-field decode error. (#2942)
- Standby serve, `swarm health` and `/readyz` distinguish a held store from the
  last admitted serve instance and generation. `swarm store status` reports
  possession separately from readiness and reads interrupted-work counts without
  taking possession or changing recovery. (#2717)
- Operator setup docs now list native OpenAI Responses alongside the existing
  Anthropic API, Claude CLI, and OpenAI-compatible Chat Completions backends,
  including the required `OPENAI_API_KEY` credential example. Backend selection
  remains `--backend`, then `llm.backend`, then the default `anthropic`.
- Fork selects the live flow run; compatible live bundle upgrades are admitted
  at startup. Fixed-cut work retains its admitted source, and unsafe transitions
  refuse rather than discard work. (#2810, #2812)
- `run.fork` no longer returns `executed_event_count` in the API or CLI output.
  Existing stored fork results keep their historical value. An older command
  against a newer server prints `executed_event_count=0`; cross-version CLI
  behavior is not promised. (#3047)
- Flat `state.yaml` owns state declarations. Own-flow `writes` is a field list
  or scalar `all`; fieldless flows need no invented state row or state tool.
  State readers select the flow contract instead of a global entity type.
  This is the first grammar slice, not all of #2293. (#2807)
- Node handler keys declare inputs, emit sites determine outputs, guards are
  scalar CEL, and activities have explicit IDs. Timer and join identities are
  derived by their admitted owners. The separate gates/readiness/schema/criteria
  grammar slice is not included. (#2899)
- Reusable agent memory survives an admitted in-place upgrade; the next turn uses
  the new prompt/model, including resumed Claude CLI calls. Memory-off, authored
  rotation and explicit teardown retain their distinct behavior. (#2869)
- Stored API conversations retain ordered assistant tool calls and tool results.
  Required reasoning is retained within the current round and dropped when the
  turn ends. This does not change that retention decision. (#2867)
- Provider user turns contain the payload or admitted authored content. An
  authored projection can include `event.at` and `event.producer`; no participant
  name or request-level user field is added. Tool results are plain values, with
  relay retrieval instructions preserved under bounded rendering. (#2890)
- Generated whole-state reads return declared business fields without runtime
  metadata or the owning flow's instance-key field; a key-only state reads as
  `{}`. The operator-notice description has no appended usage paragraph.
  (#2890, #2912; completes #2910)
- API tool names use deterministic encoding plus exact admitted reverse lookup.
  Unknown/unoffered names, collisions and over-long names refuse rather than
  widening the canonical tool surface. (#2897)
- Graceful serve stop seals fresh work and drains accepted work and continuations
  before retiring their dependencies, within the existing grace period/deadline.
  Genuine expiry and incomplete cleanup remain visible. (#2895)

### Fixed

- A paused fork is treated like any paused run. Its waiting messages move to
  changed files at a start and are answered after `swarm control continue`;
  until now they waited for one more start. Its decision cards can be decided
  with `swarm mailbox decide`, which said "internal error", and in a connected
  chat, where a press had no effect. (#3378)
- Ordinary WhatsApp traffic during an unapproved linked-account preview no
  longer fences enrollment. Cancelling account or operator confirmation aborts
  without approving, rejecting or logging out the paired account; EOF retains
  the existing default-no behavior. Physical sitting qualification remains open.
  (#2577)
- WhatsApp first login works in both serve orders. Inbound replies retain the
  holder's exact source/root, restored replies drain before readiness, and resume
  waits for confirmed login. Boot output reports actual account readiness; early
  provider login-handoff ordering preserves pairing. Deterministic peer proof
  does not replace the open physical sitting. (#2847, #2854, #2857, #2863, #2873)
- Telegram connect/list keeps private admission evidence out of public JSON.
  Newly connected or newly held accounts can be picked up while serve runs.
  (#2858, #2862)
- OpenAI-compatible replay sends `content: ""` for an empty assistant reply.
  Request-refusing 4xx responses retain provider details; 408/429 remain retryable
  and no automatic redispatch is introduced. (#2861)
- Anthropic Messages sends native `tool_use` and linked `tool_result` blocks with
  their original IDs. ID-less human-task observations remain observation text
  per entry; linked results still refuse orphan references. (#2901)
- Interrupted read-only HTTP provider calls can resume during startup recovery
  through the existing retry budget and fresh authority. An immutable
  credential-free journal and replacement validation preserve provenance;
  uncertain writes and contradictory evidence remain conservative. (#2884)
- `swarm test` and serve read the same complete deployment LLM configuration,
  including OpenAI-compatible base URLs and Responses settings. (#2875)
- Signed GitHub deliveries with an authored normalized consumer retain admitted
  raw-output metadata instead of returning HTTP 503. Authentication, schema and
  duplicate checks remain strict; wholly unconsumed policy is unchanged. (#2879)
- Startup-recovery refusals name the boot step/native cause and retain
  reproducible configuration-bound diagnostics. Dev startup discloses its scratch
  store and the retained store it bypasses. Unsupported status hints are omitted;
  project-default inspection completion remains pending #2911. (#2906)
- Channel/serve store selection, credential-source readback, webhook route/schema
  diagnostics, model/cost provenance and terminal decision cards retain their
  shipped operator surfaces. (#2819, #2729, #2723, #2766, #2767, #2270, #2782)

### Removed

- Retired imports/ingress/manifest-name and manifest transport spellings have no
  aliases; directory identity and BODY transport declarations are canonical.
  The unsigned-webhook acknowledgement control is removed. (#2791)
- Use `operator_account` and `external_account`, not the old account-reference
  spellings. Permanent source-freeze surfaces are removed. (#2815, #2835)
- Old `entities.yaml`, entity-type selectors, node `execution_type`,
  `subscribes_to`, `produces`, `event_handlers`, guard registries and `on_fail`
  forms are retired. Use flat state declarations and direct handlers instead.
  (#2807, #2899)
- Per-field generated reads and runtime result envelopes are retired. External
  tool consumers must use the current whole-read business-field map and plain
  result values. (#2890, #2912)
- The `--abandon-active-runs` boot flag is removed. Use the separate explicit
  `swarm control stop --all` operation when that is intended. (#2895)

### Maintenance

- Routing cleanup removes copied identities, obsolete facades/ledgers and
  redundant projections while retaining admitted/native ownership and public
  behavior; it is not a new routing grant or a guaranteed speedup. (#2413 series)
- Long-lived test helpers and actual payload processes are bound to the outer
  test lifetime with checked stop/join. Renderer/grammar fixtures are current;
  production runner/lease policy and test bounds are unchanged.
  (#2894, #2908, #2909)

### Release Readiness

- S2 native commit-tail ordering (#2794) and served-live-run publication (#2881)
  are open v0.7 work, not shipped claims. #2911 is also pending. Refresh these
  notes after their actual landing and qualification.
- WhatsApp's #2577 physical sitting, independent operator/customer checks and
  next-day continuity remain open. Mocked peers and named earlier automated
  receipts are not physical or fresh-master acceptance. Deployment-level HITL
  Inbox/cards over registered bots remain deferred to v0.8 (#2836).
- Back up deployment state and credentials and review source/config changes.
  Retained memory does not promise an old-store compatibility reader or a
  qualified binary-only migration.
- Planned assets are native-CGO Linux amd64 and macOS arm64 archives plus
  `SHA256SUMS`. Linux requires compatible glibc/libm/loader/libgcc_s.so.1, not
  musl/Alpine/static; macOS is built/smoked on macOS 15, not certified on older
  versions. Windows, signing/notarization and Homebrew are outside this workflow.
- The final-master artifact-only rehearsal, exact asset sizes/checksums, tag and
  publication remain pending under #2852. The October 31 rehearsal proves only
  its own source, not the final release. No rc.2 or early release is authorized.

## [1.6.0] - 2026-06-01

First public open-source release. Engine is Phase 11 (handler-first execution for
the proven-safe subset; full handler-first execution in progress). Conformance
suite covers 200+ contract bundles across 12 tiers (primitives, accumulation,
atomic event-loop semantics, composition, boot verification, runtime fork,
policy patterns).

### Added

- `swarm fork <source-run-id> --at-event <event-id>` CLI: re-execute a run from
  any point in its history.
- `swarm forkchat` CLI: fork one agent conversation into a sandbox, optionally at
  a turn or event with an injected message.
- `swarm agent diagnose <id>` CLI: inspect why an agent is stuck (its
  pending-delivery queue in detail).
- `swarm bundle` CLI family: list, view, register, and delete persisted contract
  bundles by canonical hash.
- GitHub Discussions enabled for questions, flow sharing, and feature requests.

### Changed

- Default runtime store for local/dev runs is now file-backed SQLite at
  `.swarm/dev.db`; Postgres is opt-in via `--store postgres` or `store.backend`.
- LLM runtime names: `anthropic` (was `api`), `claude_cli` (was `cli_test`).
  Legacy aliases retained.
- `swarm event publish` (was `swarm publish`); `swarm mailbox` (was
  `swarm control mailbox`). Old forms removed.
- README trimmed to front-door scope (identity, design positions, project
  status). Tutorial content now lives at [docs.division.sh](https://docs.division.sh).

### Fixed

- SQLite store now accepts relative-path DSNs (e.g. `.swarm/dev.db`) without
  failing to open; the file URL serializer was emitting an unparseable form
  with leading-dot paths. (#1222)
- `swarm run` now accepts the `--data` flag (previously only `swarm serve`
  did); the workspace `/data` mount auto-creates at `.swarm/data/` when
  unset, so the runtime no longer requires `SWARM_WORKSPACE_DATA_SOURCE`
  for agent flows that do not read shared reference data. (#1223)

### Retired

- `SWARM_LLM_BACKEND` environment variable: rejected at boot. Backend is now
  selected via `--backend` on `swarm serve` / `swarm run`, or `llm.backend`
  in `config.yaml`.
- `model_tier` agent field: rejected at boot. Authored agents declare `model`
  with an alias (`cheap`, `regular`, or `frontier`); `llm.models` maps each
  alias to a concrete model per backend.
- Docker Compose: the bundled `docker-compose.yml` is no longer supported; the
  zero-service SQLite default replaces the compose-based local-dev path.

[Unreleased]: https://github.com/division-sh/swarm/compare/v0.6.0...HEAD
[1.6.0]: https://github.com/division-sh/swarm/releases/tag/v1.6.0
