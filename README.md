# Carebert

Carebert looks after [Egbert](https://github.com/postman-solutions-eng/astropet), a virtual pet that lives in
another Astropods agent. The two agents never call each other directly: they talk over Kafka.
See [AGENT.md](AGENT.md) for the topics, the chat commands and the limits.

```
npm install
npm test            # 11 tests, no broker needed
npm run typecheck
```

Run it against a broker with `KAFKA_BROKERS`, `KAFKA_USERNAME` and `KAFKA_PASSWORD` set (see `astropods.yml`
for every input), or just chat with it on Astropods.
