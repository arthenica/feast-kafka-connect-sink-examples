# feast-kafka-connect-sink-examples

Tests and examples for [`feast-kafka-connect-sink`](https://github.com/arthenica/feast-kafka-connect-sink).

Requires Bash, Docker Compose v2 or later, `unzip`, and the
[plugin ZIP](https://github.com/arthenica/feast-kafka-connect-sink/wiki/Installation).

Run the commands below from this repository with the path to your ZIP.

## 1. Run the JSON demo

You also need JDK 21 for the Kafka source ID transform, `curl`, Python 3,
and network access to download the taxi data.

```bash
unzip /path/to/feast-kafka-connect-sink-0.1.1.zip -d plugin/
./scripts/build-kafka-source-id-smt.sh
docker compose up --build --wait kafka feast connect
./scripts/register-connector.sh json
docker compose --profile replay run --build --rm producer
```

Once the sink has flushed the batch, check the first trip for a fare, distance,
pickup location, and a `kafka_source_id` such as `taxi-trips:0:0`.

```bash
./scripts/get-online-features_with_kafka_source_id.sh yellow_2024_01_000000
```

Stop the demo with `docker compose --profile replay down`.

## 2. Run the end-to-end tests

The five scenarios run in isolated containers and need no running demo or taxi data download.

```bash
./scripts/test-all.sh /path/to/feast-kafka-connect-sink-0.1.1.zip
```

Find logs and `summary.txt` under `test-results/`.
See [Testing](https://github.com/arthenica/feast-kafka-connect-sink/wiki/Testing)
for what each scenario checks, how to run one test, and how to diagnose failures.

## 3. License

[Apache License 2.0](LICENSE)
