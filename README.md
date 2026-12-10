# Kafka Aggregation with Redis

A Spring Boot application that combines flight events from Kafka into one record per flight leg. It publishes the combined record to Kafka and stores a JSON copy in Redis for lookup by flight leg ID (`legId`).

## Tech stack

- Java 17 and Maven
- Spring Boot and Kafka Streams
- Redis and Docker Compose

## Run locally

Install JDK 17, Maven, and Docker with Compose. The Compose file targets ARM64 containers and starts Kafka, ZooKeeper, ksqlDB, and Redis.

From the project root, create the Docker network if it does not already exist, then start the services.

```sh
docker network inspect kafka-net >/dev/null 2>&1 || docker network create kafka-net
docker compose up -d
```

Once Kafka and Redis are ready, start the Spring Boot application.

```sh
mvn spring-boot:run
```

The application connects to Kafka on `localhost:9092` and Redis on `localhost:6379`.

## How it works

1. Kafka Streams reads flight event topics such as `delayEvent`, `gateChange`, and `landingTime`.
2. The pipeline groups events by `legId` and updates the combined record in the `combined-store` state store.
3. It publishes updates to the `combinedAgg` Kafka topic and writes each combined record to Redis using its `legId` as the key.

### Architecture

```text
Kafka input topics
  Flight events such as delays, gate changes, and landings
        |
        v
Spring Boot / Kafka Streams
  Key each event by flightInfo.legId
  Merge the input streams and group events by legId
  Update one record per flight leg in combined-store
        |
        +--> Kafka (combinedAgg)
        |      Publish updated flight-leg records
        |
        +--> Redis
               Store each record as JSON with legId as the key
```

### Example flight leg

If a delay event and a gate change arrive with the same `legId`, both contribute to the same flight-leg record. A subsequent landing event for that leg adds landing details while preserving the delay and gate data. Events for a different `legId` update a separate record.

### Input topics

| Events | Kafka topics |
| --- | --- |
| Flight status | `delayEvent`, `diversionEvent`, `flightCancel`, `flightDelete`, `flightReturn` |
| Gate and ground operations | `gateChange`, `doorClose`, `inBlockTime`, `offBlockTime` |
| Takeoff and landing | `takeOffTime`, `landingTime` |
| Aircraft equipment | `equipment` |

## Check the local pipeline

Check the status of the Compose services with `docker compose ps`. After the application processes a flight event, inspect the output topic with the Kafka console consumer. The command prints each flight leg ID alongside its aggregate.

```sh
docker compose exec kafka kafka-console-consumer \
  --bootstrap-server kafka:9093 \
  --topic combinedAgg \
  --from-beginning \
  --property print.key=true
```

## Troubleshooting

| Symptom | What to check |
| --- | --- |
| Compose reports that `kafka-net` is missing | Create the external network using the command under [Run locally](#run-locally), then rerun `docker compose up -d`. |
| Kafka or Redis is unreachable | Run `docker compose ps` and `docker compose logs --tail=50 kafka redis`. The app uses host ports `9092` for Kafka and `6379` for Redis. |
| No records appear in `combinedAgg` | Confirm the event went to a listed input topic and has valid JSON for that event type, including `flightInfo.legId`. Check the application logs for deserialization or processing errors. |
| Kafka shows an aggregate but Redis has no record | Look up the exact `legId` from the Kafka record key. Check the application logs for Redis write errors and confirm that [RedisConfig.java](src/main/java/kafka_LegId/config/RedisConfig.java) matches the Redis service settings. |

## Source code

| File or directory | Role |
| --- | --- |
| [AggregationStream.java](src/main/java/kafka_LegId/broker/stream/AggregationStream.java) | Defines the Kafka Streams topology, updates the state store, and writes to Kafka and Redis. |
| [CountAggregation.java](src/main/java/kafka_LegId/broker/stream/CountAggregation.java) | Holds the combined flight-leg record. |
| [Event models](src/main/java/kafka_LegId/broker/event) | Define the input event payloads and shared flight information. |
| [Event processors](src/main/java/kafka_LegId/broker/stream/processor) | Apply event-specific updates to the aggregate. |
| [Docker Compose](docker-compose.yml) | Defines the services used for local development. |
