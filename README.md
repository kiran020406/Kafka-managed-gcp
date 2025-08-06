# Kafka Managed GCP Example

This project demonstrates a Go-based Kafka consumer and producer using Google Cloud IAM for authentication.

## Prerequisites
- Docker
- Access to the target Kafka cluster and Google Cloud service account JSON

## Build and Run with Docker

1. Build the Docker image:

```sh
docker build -t kafka-app .
```

2. Run the container, exposing port 8080:

```sh
docker run -p 8080:8080 kafka-app
```

## API Usage

- Produce a dummy event:

```sh
curl -X POST http://localhost:8080/produce
```

## Notes
- Ensure your `service-account.json` is present in the project root.
- The app will attempt to connect to the Kafka cluster defined in `main.go`.
- Both consumer and producer use OAUTHBEARER authentication with Google Cloud IAM.
