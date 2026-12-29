# Documentation Guide

Documentation in `.md` files is minimal and normative. It describes the current
status quo and must not encode what the code already documents implicitly.
Documentation drifts as implementation changes; do not document drift, past
decisions, amendments, or superseded decisions.

- Avoid walls of text. Prefer structured headings, lists, and technical ASCII
  diagrams.
- Do not use images, Mermaid, or other diagram formats.

## Architectural Decision Records (`docs/adrs/`)

- Reserve `docs/adrs/` for super-concise, Nygaard-style normative ADRs.
- Record only the decision and its justification.
- Edit ADRs in place when assumptions, decisions, or justifications change;
  Git history records changes for audit, so do not retain superseded or
  outdated text.
- Give each ADR a title that makes its subject and decision easy to infer.
- ADRs stand alone. Do not link to or mention other ADRs.
