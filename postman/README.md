# Postman collections for Egbert and Carebert

Egbert (the pets) and Carebert talk to each other only over Kafka. These files test that conversation and show
off Postman's Kafka support: producer and consumer requests, SASL over TLS, scripts, and AsyncAPI specs.

| Path | What |
|---|---|
| `collections/Egbert and Carebert over Kafka` | The CLI-runnable collection: 12 requests, 35 assertions, about 3 minutes |
| `collections/Egbert and Carebert over Kafka - Schema Linked` | The same requests with every producer message and consumer topic linked to a spec, for the Postman app |
| `specs/` | Four AsyncAPI 3 specs, one per topic (`Egbert needs`, `Carebert care`, `Egbert care results`, `Egbert status`) |
| `environments/Egbert and Carebert (public demo).environment.yaml` | Broker, user and topic prefix; the password is empty on purpose |

## Run it

You need a Kafka broker with the four topics, its address and credentials in the environment, and the Postman CLI
1.93 or later.

```
postman collection run "postman/collections/Egbert and Carebert over Kafka" \
  -e "postman/environments/Egbert and Carebert (public demo).environment.yaml" \
  --env-var "kafka_bootstrap=$KAFKA_BOOTSTRAP" --env-var "kafka_password=$KAFKA_PASSWORD" --no-report-events
```

Run the whole collection, in order: folder 1 stores the pet id the other folders use. It takes about three minutes
because each consumer waits a few seconds for the topic to go quiet.

1. **Egbert publishes** reads the four topics and checks every record against the contract.
2. **Postman as the caretaker** sends a valid care action, the same action again, an unknown action and an action for
   another pet, and checks Egbert's answers (applied once, in his own voice, and rejected with a reason).
3. **Postman as Egbert** announces a hungry ghost pet, checks that Carebert sends `feed`, and that Egbert refuses it
   because the ghost is not his pet.
4. **The fleet** reads the board of all the pets and checks that each one lives on its own partition (read only).

## Things to know

- Folders 2 and 3 produce messages. A read-only user cannot run them; use a broker you control. Folder 3 adds a ghost
  pet to Carebert's statistics.
- Use `Egbert and Carebert over Kafka` with the CLI and in CI. `Egbert and Carebert over Kafka - Schema Linked` has every
  message and topic linked to a spec and is meant for the Postman app.
- Pass the password with `--env-var "kafka_password=..."`, or type it into the CURRENT value of the environment in the app,
  where it stays local.
- The requests set `strictSSL: false` because the demo broker uses a self-signed certificate.
