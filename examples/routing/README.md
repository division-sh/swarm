# Routing Examples

These directories are the positive authoring owners for supported routing patterns. Run commands from the repository root. Swarm uses the binary's embedded inventory by default; these examples do not require a pack-directory override.

For development packs, configure `platform.packs.platform_dirs` in one file: `.swarm/swarm.yaml`, or the whole file selected by `--config` or `SWARM_CONFIG`. The directory list is a complete replacement of the embedded pack inventory. Relative pack paths resolve relative to the selected config file, not the invocation or example directory.

| Need | Example | Decision |
|---|---|---|
| Deliver an external event to a root handler | `root-ingress` | Declare one external root input and a same-flow subscriber. |
| Route a machine validation result using scoped rules | `policy-rules` | Keep business values in policy.yaml, scoped criteria/equality sets in rules.yaml, and select accepted/rejected output through declared handler rules. |
| Deliver between static child flows | `parent-connect` | Declare output/input pins and one parent `connect`. |
| Require an existing keyed child | `template-select-existing` | Use receiver `resolution.mode: select`; a miss never creates. |
| Reuse or create one keyed child | `template-select-or-create` | Use receiver `resolution.mode: select-or-create`. |
| Collect arrivals into one receiver | `fan-in/stream` or `fan-in/barrier` | Use stream for immediate windowed processing; use barrier for finite member completion. |
| Return to the exact requester | `template-reply` | Pair request/reply pins; correlation defaults to request event identity. |
| Create a child with a platform-owned key | `template-create-minted-key` | Use receiver `resolution.mode: create` and source the carry named by `instance.by` from `generated.uuid` or `event.id`. |
| Notify every known child independently | `notify-all-children` | Expand the owner's persisted child-key collection, then route each item through receiver `resolution.mode: select`. |
| Scatter meaningful map values and gather ordered results | [`map-scatter-gather`](map-scatter-gather) | Use one `map[text][integer]` state field for lexical key fan-out and finite arrival membership; ordinary connects create keyed workers and return reports. |

Verify any example with:

```sh
swarm verify examples/routing/<example>
```

A successful command prints the verified bundle summary and exits zero. Find built-in providers with `swarm hive --category built-in`, see project providers with `swarm describe`, and use `swarm import <name>` for an editable project-owned copy. If verification reports routing invalidity, do not add producer `target` or `broadcast`; compare the bundle to the applicable directory above.
