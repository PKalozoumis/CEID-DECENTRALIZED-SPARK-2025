#!/bin/bash

KAFKA_BIN="$KAFKA_HOME/bin"
BROKER="localhost:9092"

echo "Deleting topics..."
"$KAFKA_BIN/kafka-topics.sh" --delete --topic station_information --bootstrap-server "$BROKER"
"$KAFKA_BIN/kafka-topics.sh" --delete --topic station_status --bootstrap-server "$BROKER"
"$KAFKA_BIN/kafka-topics.sh" --delete --topic weather_info --bootstrap-server "$BROKER"
"$KAFKA_BIN/kafka-topics.sh" --delete --topic shutdown --bootstrap-server "$BROKER"

sleep 5

echo "Recreating topics..."
"$KAFKA_BIN/kafka-topics.sh" --create --topic station_information --bootstrap-server "$BROKER" --partitions 1 --replication-factor 1
"$KAFKA_BIN/kafka-topics.sh" --create --topic station_status --bootstrap-server "$BROKER" --partitions 1 --replication-factor 1
"$KAFKA_BIN/kafka-topics.sh" --create --topic weather_info --bootstrap-server "$BROKER" --partitions 1 --replication-factor 1
"$KAFKA_BIN/kafka-topics.sh" --create --topic shutdown --bootstrap-server "$BROKER" --partitions 1 --replication-factor 1

echo "Done."