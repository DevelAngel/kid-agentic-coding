# 0001 — Panels, not frames

- Status: accepted
- Date: 2026-11-27

## Context and Problem Statement

The TUI has a fixed visual language: the user panel and the
prompt speak with an accent bar on the left and a filled, dark panel
background. Overlays and popups did not follow this language: the log
viewer was first built as a framed window — corner marks and border
lines over the transcript — and looked foreign and dated next to it.

How do the TUI's panels and overlays present themselves as part of
the surface without breaking the visual language?

## Decision Drivers

- The visual language is a single one: everything the TUI shows
  belongs together, visibly.
- A framed window over the transcript looks heavy and breaks the
  panel language.
- Overlays still have to be clearly delimited and operable (title,
  close hint, scrolling).
- Panels and overlays must not corrupt the terminal surface; background
  areas have to sit cleanly over the transcript.

## Considered Options

- **Frames** — the classic window with corner marks and border lines;
  familiar from traditional terminal UIs, but dated next to the panels
  and a second frame stacked over the transcript.
- **Background only, no delimitation** — fleeting; an overlay without
  an edge and bar dissolves optically into the transcript.
- **Panel language** (chosen): accent bar on the left, filled panel
  background, title and hint rows — the same language as the user
  panel and the prompt, no frame.

## Decision Outcome

Chosen option: **Panel language.** Across the whole TUI, panels and
overlays speak with the accent bar and the filled panel background;
there are no frames.

Concretely:

- Every panel and overlay uses the same accent bar and the same panel
  background as the user panel and the prompt — no element defines
  its own tokens.
- Overlays sit cleanly over the transcript on an erasing surface and
  are centered; the transcript stays untouched behind them.
- Overlays carry a title row on top (accent color) and a hint row at
  the bottom (centered, muted) that names the close key.
- While an overlay is open, it swallows every key, and it may open
  while the input is locked when it shows diagnostic values that
  matter exactly then.

The log popup is the first application of this rule: it opens with
Ctrl+L over the screen and presents the log lines as a panel. The
shared look lives in one widget — the popup panel
(`app/tui/src/widgets/popup.rs`) — which every popup of the TUI is
built from: the log popup and the tool output popup (UXDR 0004) are
its two applications.

### Positive Consequences

- The visual language is a single one: transcript, input, and overlays
  share bar, background, and accent.
- New panels and overlays have a clear template; styling decisions are
  not made per element again and again.
- No frame competes with the content; overlays look light.

### Negative Consequences

- Without a full frame, the delimitation on the right and bottom is
  carried by background and padding alone — with a very light terminal
  theme, the contrast can suffer.
- Overlays that need strong delimitation (for example confirmation
  dialogs) need their own UXDR when the panel language does not
  suffice there.

## Validation

A render test on a test surface pins the look: the accent bar at the
overlay's left edge, the title row, and no frame corner anywhere on
the screen. Interaction tests cover toggling, closing, scrolling, and
the key swallowing.

When one of the style tokens changes, this UXDR is superseded and the
decision is made again in a new document (0002, …).

## Links

- MADR standard: <https://adr.github.io/madr/>
