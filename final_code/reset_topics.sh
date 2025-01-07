#!/bin/bash

# Kafka configuration
KAFKA_DIR="/opt/kafka/bin"  # Path to Kafka binaries
BROKER="localhost:9092"     # Kafka broker address
TOPICS=("station_information" "station_status" "weather_info" "shutdown")  # Topics to refresh
PARTITIONS=1                # Number of partitions (adjust as needed)
REPLICATION_FACTOR=1        # Replication factor (adjust as needed)

# Function to delete and recreate a topic
refresh_topic() {
    local topic=$1

    echo "Refreshing topic: $topic"

    # Step 1: Delete the topic
    echo "Deleting topic: $topic"
    $KAFKA_DIR/kafka-topics.sh --bootstrap-server $BROKER --delete --topic $topic
    sleep 2  # Allow some time for the topic to be deleted

    # Step 2: Recreate the topic
    echo "Recreating topic: $topic"
    $KAFKA_DIR/kafka-topics.sh --bootstrap-server $BROKER --create --topic $topic \
        --partitions $PARTITIONS --replication-factor $REPLICATION_FACTOR

    echo "Topic $topic refreshed successfully."
}

# Loop through all topics and refresh them
for topic in "${TOPICS[@]}"; do
    refresh_topic $topic
done

echo "All specified topics have been refreshed."

