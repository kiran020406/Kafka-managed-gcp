# syntax=docker/dockerfile:1
FROM golang:1.24 as builder
WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=1 GOOS=linux go build -o kafka-app main.go

FROM debian:bookworm-slim
WORKDIR /app
RUN apt-get update && apt-get install -y librdkafka1 ca-certificates && rm -rf /var/lib/apt/lists/*
COPY --from=builder /app/kafka-app ./
COPY service-account.json ./
EXPOSE 8080
CMD ["./kafka-app"]