# Carebert

Carebert is an agent that looks after a fleet of virtual pets (Tamagotchis). The pets live in another agent,
Egbert, and the two never call each other: they talk only over Kafka. This repo is Carebert, the Kafka contract
between the two, and a set of [Postman](https://www.postman.com) collections and AsyncAPI specs that test and
document that conversation.

It started as a joke and turned out to be a good small Kafka system: sixteen pets, one caretaker, four topics,
one partition per pet.

- **Postman workspace:** [Kafka Tamagotchi Example](https://go.postman.co/workspace/Kafka-Tamagotchi-Example~5c80659c-a605-4286-ab45-d9863345736b/overview) (collections, specs and environments you can fork and run)
- **The agent in detail:** [AGENT.md](AGENT.md) (chat commands, rules, limits)

## How it fits together

```
 Egbert x16 (one per slot)                                   Carebert
 ┌────────────────────┐   demo.egbert.needs                ┌──────────────────┐
 │ a pet in slot N    │ ─────────────────────────────────▶ │ one view per pet │
 │ (partition N)      │   demo.egbert.status (compacted)   │ rounds + triage  │
 │                    │ ─────────────────────────────────▶ │ mourning, hatch  │
 │                    │   demo.egbert.care-results         │                  │
 │                    │ ─────────────────────────────────▶ │                  │
 │                    │ ◀───────────────────────────────── │                  │
 └────────────────────┘   demo.carebert.care               └──────────────────┘
```

| Topic | Direction | What |
|---|---|---|
| `demo.egbert.needs` | pet to Carebert | a need appeared, changed, or is still open |
| `demo.egbert.status` | pet to Carebert | the latest status card per pet (compacted; a tombstone when the pet dies) |
| `demo.carebert.care` | Carebert to pet | a care action: `feed`, `snack`, `play`, `clean`, `medicine`, `praise`, `scold`, `lights_on`, `lights_off`, `hatch` |
| `demo.egbert.care-results` | pet to Carebert | what happened to each care action |

Every message is keyed by the pet's id, and every pet has a **slot** (0 to 15). A pet in slot N writes to partition N
of every topic, and Carebert sends its care to the same partition, so one partition is one pet's whole conversation.
Each pet reads with its own consumer group (`egbert-care-<slot>`). The topic prefix (`demo.`) is configurable.

## What Carebert does

- Keeps one view per pet (status, mourning) and answers the needs the pets publish.
- Walks **rounds** every two minutes (`ROUNDS_INTERVAL_MS`) so a need nobody answered still gets attention. A round is
  triage: emergencies first, then the worst needs, at most `MAX_CARE_PER_ROUND` (12) actions. What the cap left waits
  and goes first next time.
- Respects sleep: a sleeping pet refuses all care except the lights, so Carebert leaves it alone, dims a light it left
  on, and in an emergency (sick, starving, very dirty) sends `lights_on` first.
- When a pet dies, Carebert stops caring for it, mourns for `MOURNING_HOURS` (default 2), then sends a `hatch` care
  action to that pet's partition. The pet starts the next generation as an egg in the same slot.
- Decisions, numbers and lessons are rules and SQL. There is no model in the care loop. In chat, an optional model adds a
  short in-character paragraph above the factual answer, capped per hour.

## Run it

Tests need Node 24 (the version in the Dockerfile) and no broker:

```
npm install
npm test
npm run typecheck
```

To run the agent itself you need a Kafka broker and the [Astropods](https://docs.astropods.com) CLI (`ast`) with
Docker, because the agent's messaging comes from the Astropods runtime. The agent runs in a container, so the broker
has to advertise an address the container can reach. A single-node local broker:

```
docker run -d --name kafka -p 9092:9092 \
  -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller \
  -e KAFKA_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093 \
  -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://host.docker.internal:9092 \
  -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
  -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT \
  -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 \
  -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 \
  -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 \
  apache/kafka:3.9.0
```

Put the connection in a `.env` file next to `astropods.yml` and start the agent:

```
KAFKA_BROKERS=host.docker.internal:9092
KAFKA_SSL=false
KAFKA_TOPIC_PREFIX=demo.
```

```
ast project start
```

Carebert creates the four topics at startup and logs `carebert connected to kafka`.

Every input, with its default, is listed in [`astropods.yml`](astropods.yml): `KAFKA_BROKERS`, `KAFKA_USERNAME`,
`KAFKA_PASSWORD`, `KAFKA_SSL`, `KAFKA_TOPIC_PREFIX`, `KAFKA_PARTITIONS`, `MOURNING_HOURS`, `MAX_CARE_PER_ROUND` and
more. Carebert needs pets to look after. The Egbert agent is a separate project and its repo is not public yet; until
then you can play the pets yourself with the Postman collections below. To deploy, use `ast push`; chat works out of
the box (`fleet`, `stats`, `needs`, `last`, `mourning`, `duties`).

## Try it without installing anything

Open the [Postman workspace](https://go.postman.co/workspace/Kafka-Tamagotchi-Example~5c80659c-a605-4286-ab45-d9863345736b/overview) and select the environment **Egbert and Carebert (public demo)**. It already has the
address of a demo Kafka broker and a read-only login (`reader`), so you can run folder 1 (*Egbert publishes*) and folder 4
(*The fleet*) of the collection and watch the pets' real messages arrive. Folders 2 and 3 write to the topics and need
your own broker. The demo broker is best effort and may be reset or removed.

## The Postman workspace

The [`postman/`](postman) folder holds two collections (the same requests, one without and one with schema links),
four AsyncAPI 3 specs (one per topic) and an environment. They use Postman's Kafka support: producer and consumer
requests, SASL over TLS, test scripts, and specs linked to messages and topics. See
[`postman/README.md`](postman/README.md) for how to run them with the Postman CLI.

## What we learned

- One partition per pet gives each pet an ordered stream of its own, and lets a Postman consumer request read exactly
  one pet (set `partitions` on the topic).
- A compacted status topic keyed by pet id is a free fleet board: read it from the beginning and you have one live
  record per pet.
- A caretaker with a cap per round and a worst-need-first order stays calm when many needs show up at once.

## Post-mortems

- **The weekend everybody died.** All sixteen pets were dead by Monday. They shared one lifespan setting, and nobody
  was watching. Carebert had assumed a dead pet needs no care, and we had assumed a dead pet hatches again by itself.
  It does not. Now Carebert mourns for a while and asks for a new egg (`hatch`), and each pet gets its own lifespan.
- **The pet that cared in silence.** A pet applied care and logged nothing, so a quiet agent looked like a broken one.
  Now every care action logs one line.
- **Sleeping pets.** A sleeping pet refuses care, and its happiness keeps falling while it sleeps. Carebert now treats
  sleep as a state with its own rules, including the emergency wake-up.

## Limits

- One Carebert replica; its statistics live in SQLite.
- Carebert only knows what the pets tell it over Kafka. If the broker is down it says so and keeps its numbers.
- The demo broker, if one is running for this repo, is best effort and may be reset or removed.

## License

[MIT](LICENSE).
