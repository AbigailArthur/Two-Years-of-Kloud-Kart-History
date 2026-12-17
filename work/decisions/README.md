# Decision records

Each judgement call in this project is recorded as an Architecture Decision
Record (ADR): what was decided, why, what else was considered, and what it
would cost if the decision turned out to be wrong.

The brief refers to shared templates in `Resources/templates.md`; that file
was not among the resources provided (only `README.md`), so every record here
uses the template below.

## Index

| ADR | Title | Status |
|---|---|---|
| [0001](0001-promotion-measurement-rules.md) | How promotion performance is measured | Accepted |
| [0002](0002-curated-table-layout.md) | Layout of the curated tables | Accepted |
| [0003](0003-duplicates-and-corrections.md) | How duplicates and Finance's corrections are applied | Accepted |
| [0004](0004-distributed-or-not.md) | Does Kloud Kart need distributed processing? | Accepted |
| [0005](0005-uneven-work-across-tasks.md) | Dealing with uneven work across tasks | Accepted |
| [0006](0006-requirement-changes-without-rebuild.md) | Applying the mid-lab requirement changes without rebuilding history | Accepted |

## Template

```markdown
# ADR-NNNN: <decision in a few words>

- Status: Proposed | Accepted | Superseded by ADR-NNNN
- Date: YYYY-MM-DD
- Decided by: <who>

## Context
The problem, the facts that force a decision, and the evidence (link the
evidence files).

## Decision
What we will do, stated so that someone could check the code against it.

## Alternatives considered
Each real alternative, and why it was not chosen.

## Consequences
What becomes easier, what becomes harder, what must now be maintained.

## Cost if wrong
What happens to Nana's numbers, Adwoa's queries or the pipeline if this
decision is wrong, and how we would notice.
```
