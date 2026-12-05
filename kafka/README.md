# Learning App Infrastructure — Kafka

Kafka provides asynchronous event-driven communication between Learning App microservices.
It comes with an official Docker image, so we don't need a Dockerfile.

## Topics

Topics are explicitly defined in `create_topics.sh`.

| Topic | Partitions | Replication factor | Purpose |
|---|---|---|---|
| user-events | 2 | 1 | User-related application events |

## Starting

Execute from the `kafka/` directory:

```bash
docker compose up -d
bash create_topics.sh
```
