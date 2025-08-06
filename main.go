package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io/ioutil"
	"log"
	"net/http"
	"time"

	credentials "cloud.google.com/go/iam/credentials/apiv1"
	credentialspb "cloud.google.com/go/iam/credentials/apiv1/credentialspb"
	"github.com/confluentinc/confluent-kafka-go/kafka"
	"golang.org/x/oauth2/google"
	"google.golang.org/api/option"
)

// startProducerAPI starts an HTTP server with an endpoint to produce a dummy event to Kafka

const (
	bootstrapServers = "bootstrap.gke-civvia-kafka-dev-cluster.us-central1.managedkafka.zion-dev-1-398816.cloud.goog:9092"
	groupID          = "myGroup"
	clientID         = "116762286881470896474"
	region           = "us-central1"
	audience         = "https://managedkafka.googleapis.com/"
	serviceAccount   = "kafka-serviceaccount@zion-dev-1-398816.iam.gserviceaccount.com"
	credsFile        = "service-account.json" // Path to your service account key file
)

var topic = "gke-civvia-kafka-dev-topic"

// getGoogleAccessToken fetches an OIDC token for the given service account and audience.

func getGoogleAccessToken(ctx context.Context) (string, int64, error) {
	credsData, err := ioutil.ReadFile(credsFile)
	if err != nil {

		return "", 0, fmt.Errorf("failed to read service account file: %w", err)
	}

	log.Println("Parsing service account credentials...")
	_, err = google.CredentialsFromJSON(ctx, credsData, "https://www.googleapis.com/auth/cloud-platform")
	if err != nil {
		return "", 0, fmt.Errorf("failed to parse credentials: %w", err)
	}

	log.Println("Creating IAM credentials client...")
	iamClient, err := credentials.NewIamCredentialsClient(ctx, option.WithCredentialsJSON(credsData))
	if err != nil {
		return "", 0, fmt.Errorf("failed to create IAM credentials client: %w", err)
	}
	defer iamClient.Close()

	log.Println("Generating access token...")
	req := &credentialspb.GenerateAccessTokenRequest{
		Name:  "projects/-/serviceAccounts/" + serviceAccount,
		Scope: []string{"https://www.googleapis.com/auth/cloud-platform"},
	}
	resp, err := iamClient.GenerateAccessToken(ctx, req)
	if err != nil {
		return "", 0, fmt.Errorf("failed to generate access token: %w", err)
	}
	expiry := resp.ExpireTime.AsTime()

	log.Printf("Access token generated successfully, expires at: %s\n", expiry)
	return resp.AccessToken, expiry.Unix(), nil
}

func main() {
	config := &kafka.ConfigMap{
		"bootstrap.servers": bootstrapServers,
		"group.id":          groupID,
		"auto.offset.reset": "earliest",
		"client.id":         clientID,
		"security.protocol": "SASL_SSL",
		"sasl.mechanisms":   "OAUTHBEARER",
	}

	c, err := kafka.NewConsumer(config)
	if err != nil {
		log.Fatalf("Failed to create consumer: %v", err)
	}

	// Set OAuthBearer token refresh handler
	log.Println("Fetching OAuthBearer token...")
	token, expiry, err := getGoogleAccessToken(context.Background())
	if err != nil {
		log.Fatalf("Failed to get OAuthBearer token: %v", err)
		c.SetOAuthBearerTokenFailure(err.Error())
		return
	}
	c.SetOAuthBearerToken(kafka.OAuthBearerToken{
		TokenValue: token,
		Expiration: time.Unix(expiry, 0),
	})

	go startProducerAPI()

	log.Println("Subscribing to topic...")
	err = c.SubscribeTopics([]string{topic}, nil)
	if err != nil {
		log.Fatalf("Failed to subscribe to topic: %v", err)
	}

	run := true
	for run {
		msg, err := c.ReadMessage(5 * time.Second)
		if err == nil {
			fmt.Printf("Message on %s: %s\n", msg.TopicPartition, string(msg.Value))
		} else if kafkaErr, ok := err.(kafka.Error); !ok || kafkaErr.Code() != kafka.ErrTimedOut {
			fmt.Printf("Consumer error: %v (%v)\n", err, msg)
		}
	}

	c.Close()
}

func startProducerAPI() {
	producer, err := kafka.NewProducer(&kafka.ConfigMap{
		"bootstrap.servers": bootstrapServers,
		"security.protocol": "SASL_SSL",
		"sasl.mechanisms":   "OAUTHBEARER",
		"client.id":         clientID + "-producer",
	})
	if err != nil {
		log.Fatalf("Failed to create producer: %v", err)
	}

	// Set OAuthBearer token for producer
	log.Println("Fetching OAuthBearer token for producer...")
	token, expiry, err := getGoogleAccessToken(context.Background())
	if err != nil {
		log.Fatalf("Failed to get OAuthBearer token for producer: %v", err)
	}
	producer.SetOAuthBearerToken(kafka.OAuthBearerToken{
		TokenValue: token,
		Expiration: time.Unix(expiry, 0),
	})

	http.HandleFunc("/produce", func(w http.ResponseWriter, r *http.Request) {
		// Generate a random ID
		b := make([]byte, 8)
		_, _ = rand.Read(b)
		randomID := hex.EncodeToString(b)
		dummyEvent := map[string]interface{}{
			"id":        randomID,
			"message":   "Hello from API!->" + randomID,
			"timestamp": time.Now().Format(time.RFC3339),
		}
		value, _ := json.Marshal(dummyEvent)
		msg := &kafka.Message{
			TopicPartition: kafka.TopicPartition{Topic: &topic, Partition: kafka.PartitionAny},
			Value:          value,
		}
		err := producer.Produce(msg, nil)
		if err != nil {
			log.Printf("Failed to produce message: %v", err)
			http.Error(w, "Failed to produce message", http.StatusInternalServerError)
			return
		}
		// Wait for delivery report
		e := <-producer.Events()
		m, ok := e.(*kafka.Message)
		if ok && m.TopicPartition.Error == nil {
			log.Printf("Produced message to %v [%d] at offset %v", *m.TopicPartition.Topic, m.TopicPartition.Partition, m.TopicPartition.Offset)
			w.WriteHeader(http.StatusOK)
			w.Write([]byte("Produced dummy event successfully"))
		} else {
			log.Printf("Delivery failed: %v", m.TopicPartition.Error)
			http.Error(w, "Delivery failed", http.StatusInternalServerError)
		}
	})

	log.Println("Producer API listening on :8080 (POST /produce)")
	if err := http.ListenAndServe(":8080", nil); err != nil {
		log.Fatalf("HTTP server error: %v", err)
	}
}
