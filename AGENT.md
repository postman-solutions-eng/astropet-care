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
| `fleet` | every pet Carebert looks after, on one board (add a pet's name to ask about just that pet) |
| `egbert` / `status` | how the pets are doing, as far as Carebert knows (one pet: his card; several: the board) |
| `needs` | what Egbert needs right now and what Carebert will do about it |
| `last` | the latest care actions and their outcomes |
| `mourning` / `lessons` | after Egbert has died: that Carebert has stopped caring, and what its own numbers say it should do differently |
| `duties` | what Carebert takes care of, and the rules |

## Sleep, emergencies and death

- A sleeping Egbert refuses all care except the lights. Carebert leaves him alone while he sleeps, dims a light he left on (`sleepy`), and in an emergency (sick, starving, very dirty) sends `lights_on` first. Egbert wakes for a while, and Carebert treats him as soon as the wake-up is confirmed.
- When Egbert dies (a `dead` need, or the end of his status record) Carebert stops all care, shows that it is mourning in `status`, and writes down lessons computed from its own records. After `MOURNING_HOURS` (default 2) Carebert sends a `hatch` care action to the dead pet's partition; Egbert starts the next generation (an egg), and that new pet in the same slot ends the mourning; the other pets are cared for as usual.
- **A fleet.** Egbert has brothers and sisters, each with a `slot` (0 to 15) that is also its partition on every topic. Carebert keeps one status and one mourning per pet, sends care to the pet's own partition (so only that pet reads it), and walks the rounds as triage: emergencies first, then the worst needs, at most `MAX_CARE_PER_ROUND` actions, and whatever the cap left waiting goes first next round.

## Voice

Decisions, numbers and lessons are rules and SQL; there is no model in the care loop. In chat, when the AI gateway is configured, Carebert adds a short in-character paragraph above the factual answer (status, stats, needs, last, mourning, and free talk). The model is only given the facts from the database and is told not to invent any. It is capped per hour (`VOICE_MAX_CALLS_PER_HOUR`), never retries a 429, and without it Carebert answers exactly as before.

## Limitations

- One replica; the statistics live in SQLite on `/data`.
- Carebert only knows what Egbert tells it over Kafka. If the broker is down it says so and keeps its numbers.
- No model is involved: the answers are rules and counts.
