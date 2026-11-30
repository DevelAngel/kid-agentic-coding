# 0002 — Thoughts collapse to a word count

* Status: accepted
* Deciders: drossos, Cursor Agent
* Date: 2026-11-27

## Context and Problem Statement

The agent streams its reasoning as thoughts into the transcript, and
the transcript displayed every thought in full — dimmed and italic,
but line for line. During a single turn this buries the parts a user
actually reads (the agent's text, the tool calls) under paragraphs of
internal reasoning. The reasoning is noise for most turns, yet it is
the first thing to check when a turn goes wrong.

How much of a thought does the transcript show, without losing the
ability to tell that thinking happened — and how much of it?

## Decision Drivers

* The transcript must stay scannable: agent text and tool calls are
  the content; thoughts are secondary.
* The reasoning text must not be lost: it stays recorded, and the
  display shrinks it only.
* The count must stay truthful while the thought streams in — the
  summary is rebuilt per frame, so the number ticks up live.
* The collapsed line must wrap like any other plain-text entry: on a
  narrow screen the count may move to its own continuation row, but
  the entry's pre-wrapped layout must not break.

## Considered Options

* **Show thoughts in full** — the status quo; readable when wanted,
  but buries the transcript during every turn with internal reasoning.
* **Hide thoughts entirely** — maximal quiet, but the user loses the
  sense that the agent is reasoning at all, and a run that hangs while
  thinking looks frozen.
* **Collapse to a word count** (chosen): one dimmed line that names
  the thought and its size, growing live while the thought streams.

## Decision Outcome

Chosen option: **Collapse to a word count.** A thought entry renders
as a single dimmed, italic summary line — `Thought · N words`, with
the singular form for one word and no count when there is nothing yet
— above it one blank padding row, as every entry carries. The full
thought text stays in the transcript's record; only the display
collapses it.

Concretely:

- The summary is `Thought · N words`; one word renders the singular
  `1 word`, an empty thought renders without a count.
- The summary wraps at the entry width like every other plain-text
  entry — subsequent rows indent — so a narrow screen can push the
  count onto its own row without breaking the pre-wrapped layout.
- Because chunks append to the recorded thought and the summary is
  rebuilt per frame, the count rises live while the agent thinks.

The plain-text debug render of the transcript is not bound by this
decision: it keeps showing the full thought text, because it is a
record, not a display.

### Positive Consequences

* The transcript stays scannable: agent text and tool calls dominate;
  thoughts cost one row each.
* The count still signals activity — a rising number is visible proof
  that the agent is thinking, even though the words are hidden.
* Nothing is lost for later inspection: the record keeps the full text.

### Negative Consequences

* The thought's content is not readable in the TUI anymore; diagnosing
  reasoning problems means leaving the transcript (the log popup does
  not carry thoughts).
* The word count is a rough size, not a meaning: two thoughts of the
  same count can differ wildly in what they settled.

## Validation

Render tests pin the collapse: a multi-line thought collapses to one
summary row with the right count, a single word uses the singular
form, and a summary on a narrow width wraps onto continuation rows
without any row exceeding the width.

## Links

* MADR standard: <https://adr.github.io/madr/>
