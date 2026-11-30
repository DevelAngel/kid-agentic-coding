# 0003 — Interrupting a running turn

* Status: accepted
* Deciders: drossos, Cursor Agent
* Date: 2026-11-27

## Context and Problem Statement

Once a turn starts, the viewer locks the input: the user can watch and
can open the log panel, but cannot do anything about the run. A turn
that goes the wrong way — a tool loop, a runaway edit, a prompt sent
by mistake — can only be waited out or ended by killing the whole
application with Ctrl+C, which tears down the connection, the
sessions, and the workflow with it.

The user must be able to interrupt a running turn — without losing
the session, the workflow, or the conversation.

## Decision Drivers

* The interrupt must be reachable exactly when it matters — while the
  input is locked because a turn is in flight. A key that only works
  when the input is unlocked is useless here.
* The interrupt must stop the turn, not the run: the session, the
  connection, and the workflow survive, and the conversation can
  continue.
* Several sessions can run at once (the main workflow and a delegated
  commit-fix); the interrupt must name which turn it stops.
* Ctrl+C keeps its meaning: quitting the application. The interrupt
  must not compete with it.
* The stop must surface in the transcript like any other turn end, so
  the user sees what happened.

## Considered Options

* **Live with it** — the status quo; a runaway turn is only stoppable
  by killing the application, losing everything around it.
* **Let the input stay unlocked during a turn** — the user could keep
  typing, but a queued prompt does not stop a running turn, and it
  invites input that silently piles up.
* **An explicit interrupt command** (chosen): a dedicated,
  always-reachable action that asks the running turn of a named
  session to stop.

## Decision Outcome

Chosen option: **An explicit interrupt command.** Interrupting is a
first-class action of the viewer, available whenever a turn is in
flight — exactly when the input is locked — and scoped to one
session's turn.

Concretely:

- The interrupt targets the **shown tab's** turn: with the main
  workflow and a commit-fix running side by side, each is
  interruptible on its own, by looking at it and interrupting. A tab
  without a turn in flight ignores the action.
- The interrupt travels as a new command on the session: the session
  layer gains a cancel request, the runner forwards it to the session
  of the shown tab, and the agent ends the turn. The runner does not
  invent a result — it observes the cancelled stop like any other.
- The turn ends like any other: the transcript records the cancelled
  stop through the existing abnormal-stop path (`Session
  cancelled.`), the input unlocks, and the conversation continues.
- A cancelled commit-fix turn ends the fix without a commit; the
  workflow's existing abort path resumes the programming workflow, and
  the user can retry.
- Ctrl+C keeps quitting the application; the interrupt never competes
  with it.

### Key binding (a detail of this decision)

The interrupt's key is Esc — the ubiquitous "stop generating" key of
chat interfaces, free while the input is locked. While an overlay is
open (the log panel), Esc closes the overlay first; a second Esc
interrupts. The overlay keeps its swallowing behavior, and the layering
must be obvious from the overlay's hint row.

### Positive Consequences

* A runaway turn is stoppable in the moment it goes wrong, without
  losing the session, the workflow, or the conversation.
* The interrupt reuses the transcript's existing end-of-turn display;
  no new presentation concept is needed.
* The interrupt and Ctrl+C form a clean ladder: stop the turn, or
  leave the application — no overloaded keys.

### Negative Consequences

* An agent may ignore or delay the cancel request; the interrupt is a
  request, not a kill switch. A turn that never stops still needs
  Ctrl+C as the last resort.
* A cancelled turn has still consumed the agent's work up to the
  interrupt; nothing is rolled back.

## Validation

When implemented, the interrupt path is tested against a session that
reports a cancelled stop, and the key routing is pinned by tests: the
interrupt works while the input is locked, is scoped to the shown tab,
and stays layered under the open-overlay case.

## Links

* MADR standard: <https://adr.github.io/madr/>
