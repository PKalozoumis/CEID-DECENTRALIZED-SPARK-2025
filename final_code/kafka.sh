# Start Zookeeper
#/opt/kafka/bin/zookeeper-server-start.sh -daemon /opt/kafka/config/zookeeper.properties 

#sleep 3
# Start Kafka Server
#/opt/kafka/bin/kafka-server-start.sh -daemon /opt/kafka/config/server.properties

#sleep 3

# Create the necessary Kafka topics
echo "Creating Kafka topics..."

/opt/kafka/bin/kafka-topics.sh --create --bootstrap-server localhost:9092 --replication-factor 1 --partitions 1 --topic station_information


/opt/kafka/bin/kafka-topics.sh --create --bootstrap-server localhost:9092 --replication-factor 1 --partitions 1 --topic station_status


/opt/kafka/bin/kafka-topics.sh --create --bootstrap-server localhost:9092 --replication-factor 1 --partitions 1 --topic weather_info


/opt/kafka/bin/kafka-topics.sh --create --bootstrap-server localhost:9092 --replication-factor 1 --partitions 1 --topic shutdown

echo "Kafka topics created."