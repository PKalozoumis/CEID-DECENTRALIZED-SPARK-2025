#!/bin/bash

source .env

BROKER="${DECENTRALIZED_KAFKA_HOST}:${DECENTRALIZED_KAFKA_PORT}"

echo "Deleting topics..."
docker exec kafka-dec-2025 /opt/kafka/bin/kafka-topics.sh --delete --topic station_information --bootstrap-server "$BROKER" 2>/dev/null || true
docker exec kafka-dec-2025 /opt/kafka/bin/kafka-topics.sh --delete --topic station_status --bootstrap-server "$BROKER" 2>/dev/null || true
docker exec kafka-dec-2025 /opt/kafka/bin/kafka-topics.sh --delete --topic weather_info --bootstrap-server "$BROKER" 2>/dev/null || true
docker exec kafka-dec-2025 /opt/kafka/bin/kafka-topics.sh --delete --topic shutdown --bootstrap-server "$BROKER" 2>/dev/null || true

sleep 5

echo "Recreating topics..."
docker exec kafka-dec-2025 /opt/kafka/bin/kafka-topics.sh  --create --topic station_information --bootstrap-server "$BROKER" --partitions 1 --replication-factor 1
docker exec kafka-dec-2025 /opt/kafka/bin/kafka-topics.sh  --create --topic station_status --bootstrap-server "$BROKER" --partitions 1 --replication-factor 1
docker exec kafka-dec-2025 /opt/kafka/bin/kafka-topics.sh --create --topic weather_info --bootstrap-server "$BROKER" --partitions 1 --replication-factor 1
docker exec kafka-dec-2025 /opt/kafka/bin/kafka-topics.sh --create --topic shutdown --bootstrap-server "$BROKER" --partitions 1 --replication-factor 1

echo "Done."