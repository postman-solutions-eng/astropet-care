---
description: "A caretaker agent that watches Egbert, a virtual pet, over Kafka and attends to his needs"
tags:
  - demo
  - kafka
  - stateful-agent
capabilities:
  - Listens to Egbert's needs and status on Kafka and answers with care actions
  - Walks regular rounds so a missed need still gets attention
  - Reports statistics about what it cares for and how fast, from its own database
---

# Carebert — Egbert's caretaker

Carebert is a small agent that takes care of [Egbert](https://github.com/postman-solutions-eng/astropet),
a virtual pet that lives in another Astropods agent. The two never call each other
directly: they talk over Kafka.

| Topic | Direction | What |
|---|---|---|
| `egbert.needs` | Egbert → Carebert | a need appeared, changed, or is still open |
| `egbert.status` | Egbert → Carebert | the latest status card (compacted) |
| `carebert.care` | Carebert → Egbert | a care action to apply |
| `egbert.care-results` | Egbert → Carebert | what happened to each action |

## Ask Carebert

| Say | You get |
|---|---|
| `stats` | needs seen, care sent, outcomes, reaction time and round trip |
| `egbert` / `status` | how Egbert is doing, as far as Carebert knows |
| `needs` | what Egbert needs right now and what Carebert will do about it |
| `last` | the latest care actions and their outcomes |
| `duties` | what Carebert takes care of, and the rules |

## Limitations

- One replica; the statistics live in SQLite on `/data`.
- Carebert only knows what Egbert tells it over Kafka. If the broker is down it says so and keeps its numbers.
- No model is involved: the answers are rules and counts.
