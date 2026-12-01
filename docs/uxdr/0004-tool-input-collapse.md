# 0004 — Tool input collapses behind a click

* Status: accepted
* Deciders: drossos, Cursor Agent
* Date: 2026-11-29

## Context and Problem Statement

The transcript records every tool call's full input (the agent's raw
input values) and full output, but the display showed neither: a tool
entry rendered as one row — icon, title, status icon. Diagnosing a
wrong turn meant guessing what the agent actually read, edited, or
executed.

    10|
The obvious fix — listing every input value on the entry — fails its
own purpose. OpenCode's tools carry verbose values: an `edit` input
holds the old and new string in full, a `patch` the whole patch text,
an `execute` the command with its working directory. Listing them all
buries the transcript, the very problem UXDR 0002 removed for
thoughts. And the output is bulkier still: a file read's contents, a
command's scroll. Even the compact variant — every value named on the
header row — fails: a `grep` pattern or a long path pushes the header
    20|into a wrapped multi-row blob.

How does a tool entry show what happened, without dumping every input
value and every output line into the transcript?

## Decision Drivers

* The transcript must stay scannable: a tool call costs one short row
  plus, at most, one detail row — like a thought does.
* The values that identify the call must be visible without any
  interaction: which file was read, which file was edited, which
    30|command ran, which pattern was searched.
* The input in full stays reachable in place — not in a popup, not in
  a log file.
* What the collapsed view already shows must not repeat in the
  expanded view.
* The output does not belong in the display at all: it is the
  bulkiest part, and the header's facts (status, a read's line count)
  carry the summary a scan needs.
    40|
* The expansion must not fight the mouse: the viewer already captures
  the mouse for scrolling and tab clicks.

## Considered Options

* **List all input values on the entry** — complete but verbose; an
  edit's strings or a patch's text push the conversation off screen.
* **Hide input and output entirely** — the status quo; quiet but
  opaque, and a surprising call cannot be inspected at all.
* **Compact values in the header, input behind a click** — the first
    50|draft; a `grep` header still grew into a wrapped blob once the
  pattern got long.
* **Short header, detail row below the header, rest behind a click**
  (chosen): the header names the tool and nothing else; the one value
  that identifies the call hangs on its own row below it, open before
  any expansion; the rest of the input unfolds behind a click, without
  repeating the detail row.
    60|
## Decision Outcome

Chosen option: **Short header, detail row below the header, rest
behind a click.** A tool entry renders as the header row — icon, the
tool's name, the status icon — and, hanging under it, the call's
important detail on its own row, visible before the entry is expanded.
Expanded, the remaining input values join below; the detail row is not
repeated. Expansion is a per-entry toggle; the default is collapsed.

    70|Concretely:

- The header is short by construction: the title the agent announced
  the call under — for OpenCode's tools that is the tool's name — and
  for an `execute` the kind's name, because OpenCode's title there is
  the command, and a command must not read as the tool's name. A
  completed `read` appends its line count to the header (`· N lines`),
  so a file read stays a compact fact. The count lives in the display
  now; the adapter no longer shrinks a read's result — the record
    80|keeps the full text, as UXDR 0002 decided for thoughts.
- The detail rows carry the values that identify the call, open
  before any expansion, each named by its parameter: a `read`, `edit`
  or `write` its `filePath`, an `execute` its `command`, a `search`
  its `pattern` and its `path` (separate rows), a `fetch` its `url`, a
  `patch` its `patchText` (summarized to the files its text touches)
  — and, for every tool regardless of kind, the input's `path` and
  `cwd` values (in that order, after the kind's own values, skipped
  where an earlier row already shows them). An MCP call arrives under
  a generic title (`MCP: tool`) that names neither the server nor the
  tool: its envelope's `providerIdentifier` and `toolName` count as
  the kind's own identifying values, and the `path` and `cwd` values
  the envelope wraps inside its `args` object count as the input's
  own — a covered nested value is named by its path (`args.cwd`), so
  the expanded `args` listing does not repeat it. The
  adapter passes the call's kind through as part of its neutral
  vocabulary — the detail comes from the kind, not the name.
- Expanded, the details list one row per input value the detail rows
  do not already show (`key: value`, strings plain, the rest as
    90|  JSON): a read's offset and limit, an execute's working directory. A
  value that itself carries JSON — an object or array, or a string
  whose content parses as one — becomes its own listing: the row
  names the value's size (`key: N entries`), and the JSON's entries
  hang under it as rows of their own, one level deeper; scalars show
  inline, an array's items indexed. A `null` value says nothing and
  stays out: no detail row carries it, no expanded row lists it.
  The rows carry the first app's tree connectors: `├── ` while rows
  follow, `╰── ` on the last. A wrapped row keeps the `│   ` stem on
  its left while its branch continues below it; the last row's
  wrapped rows close the branch with a blank stem — under a corner no
  stem dangles.
- The output is not listed inline: the record keeps it, and it is
  reachable behind the status icon — a click on the icon opens the
  tool output popup, centered over the screen in the panel language
  (UXDR 0001). The popup names the tool in its title row, carries the
  full output uncapped, scrolls with the arrow, page, and wheel keys,
  swallows every other key, and closes with Esc. A call without
  output yet announces the absence.
  100|- The click is the toggle: clicking anywhere on a tool entry that
  has input flips it — except on the status icon, which opens the
  output popup. Clicks elsewhere change nothing; the tab bar's
  row keeps switching tabs. An entry without input does not expand.
- Expansion is view state per tab, like the scroll offset — the
  transcript's record stays append-only and keeps no rendering state.

### Positive Consequences

* A tool call identifies itself in two short rows: the tool, the file
  or command or pattern.
* Surprising calls are inspectable in place: what the agent fed the
  tool is one click away, without leaving the transcript.
  110|
* The adapter's vocabulary gains the tool kind, which later display
  decisions (icons, colors) can build on.

### Negative Consequences

* The status icon is a one-column click target; a click that misses
  it by one column toggles the input expansion instead.
* A long detail value wraps onto stem-carrying rows; a very long
  pattern still costs several rows, but they hang cleanly off the
  120|tree instead of bending the header.

## Validation

Render tests pin the shape per kind: the short header with the tool's
name (the kind's name for `execute`, no command row while the input
has not arrived), the detail rows below it (read/edit path, search
pattern with path, patch file count, fetch URL, an MCP call's
envelope with the `cwd` from inside its `args`, and every tool's
`path` and `cwd` — covered keys not repeated, the kind's value ahead
of them), the line count on a
completed read, and the expanded shape: the remaining input rows only,
the detail values not repeated, a JSON-carrying value — string, object
or array — as its own listing with the entries one level deeper, a
null value left out, tree
connectors on every row, the stem
on wrapping branches, the blank stem under the corner, and no rows at
  130|all without input. Layout tests pin that expanding grows the entry
and collapsing shrinks it back. Viewer tests pin the click mapping —
a click on a tool entry toggles, a click on a plain entry and on an
input-less tool entry does not, a click on the status icon opens the
output popup while a click next to it toggles instead — and the open
popup's behavior: keys swallowed, scroll keys and the wheel scroll it,
Esc closes it. Widget tests pin the popup's panel look, its title, and
its announcement when there is no output yet.

## Links

* MADR standard: <https://adr.github.io/madr/>
* Precedent: OpenCode's own TUI expands a tool entry on click and lists
  `key: value` rows (packages/tui/src/routes/session/index.tsx,
  `GenericTool`); it lists the output too, which this decision drops.
* The tree connectors come from the first app's tool cluster
  (deprecated/app1/cli/src/bubble_layout.rs): `├── ` per row while
  rows follow, `╰── ` on the last, wrapped rows on the stem — kept
  here with the branch closed cleanly under the corner.
