# Learning App Infrastructure — Kafka

Kafka provides asynchronous event-driven communication between Learning App microservices.
It comes with an official Docker image, so we don't need a Dockerfile.

## Topics

Topics are explicitly defined in `create_topics.sh`.

| Topic | Partitions | Replication factor | Purpose |
|---|---|---|---|
| user-events | 2 | 1 | User-related application events |
| progress-events | 2 | 1 | Lesson completion events |

## Starting

Execute from the `kafka/` directory:

```bash
docker compose up -d --wait
bash create_topics.sh
```

### Then with KIND

```bash
helm upgrade --install strimzi-cluster-operator `
  oci://quay.io/strimzi-helm/strimzi-kafka-operator `
  --version 1.3.1 `
  --namespace strimzi `
  --create-namespace `
  -f kafka/kubernetes/operator-values.yaml `
  --wait

kubectl apply -n dev -f kafka/kubernetes/kafka-node-pool.yaml

kubectl apply -n dev -f kafka/kubernetes/kafka.yaml

kubectl wait kafka/learning-app-kafka -n dev --for=condition=Ready --timeout=300s

kubectl apply -n dev -f kafka/kubernetes/kafka-topic.yaml
```

## CI/CD

GitHub Actions runs the shell smoke test on Kafka pull requests and before deploying to AKS staging. The test checks both topic partition counts and sends and reads a `LessonCompleted` event on a fresh broker.

To run it locally, start a fresh broker, create the topics with `create_topics.sh` and run `bash tests/smoke_test.sh` from `kafka/`.
