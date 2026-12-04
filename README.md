# 🌐 CEID-DECENTRALIZED-SPARK-2025

This project was made for the **9th semester** undergraduate elective course **"Decentralized Data Technologies"** of the **Computer Engineering & Informatics Department (CEID), University of Patras**.

The purpose of this project is to develop a data streaming and processing pipeline using **Apache Kafka** and **Apache Spark** to analyze usage patterns of communal bikes in real time, by integrating data from various REST APIs. The system relies on the [GBFS (General Bikeshare Feed Specification)](https://github.com/MobilityData/gbfs) standard to gather bike-sharing data from [New York's CitiBike system](https://citibikenyc.com/system-data), then correlates it with weather data from [OpenWeatherMap's API](https://openweathermap.org/api/one-call-3). The processed data is stored in a **MongoDB** database and is later retrieved for offline training of predictive models with **SparkML**.




# Features
- A custom **Kafka producer** that uses a **multi-threaded scheduler** to periodically collect data from the following **REST APIs**:
  - `station_information`: General information about a station that is of static nature (i.e. it doesn't change too frequently). This includes location, name and capacity. Data is pulled and stored in memory every `3h`, but the Kafka stream gets refreshed every `1h` to ensure results get committed frequently.
  - `station_status`: Our primary data stream, which includes the current state of each station (e.g. how many bikes are available). Data is pulled dynamically based on the TTL returned by the API, usually every `1m`, but we also have a set minimum of `5m`
  - `weather_info`: Weather data for New York. Data is pulled every `20m`.

- Exhaustive **error-checking** and **recovery** to ensure the Kafka producer remains up as much as it can!

- **Logging** of every action and error, to effectively monitor the system's behavior remotely.

- **Spark consumer** that calculates the bike utilization percentage for the entire city per hour, based on each station's hourly utilization.

- Usage of **time conditions** and **watermarking** on the Data Frames to ensure that older state gets cleared from memory, results get committed to the database on time, and every row of the quicker stream properly joins on the slower stream without mistakes!

- Training of a **Random Forest** regression model on the correlated data, to later predict utilization percentage based on weather conditions of the next hour.

- **Performance listener** on Spark, which stores various metrics to the database for offline evaluation.

- **Debugging tools** through command-line arguments, to accurately study the monstrosity that is Structured Streaming...


<p align="center">
  <img src="README_ASSETS/kabuuris.png" alt="Spark processing pipeline" width="50%" />
</p>

# How to Run

First, clone this repository and enter the directory:
```bash
git clone git@github.com:PKalozoumis/CEID-DECENTRALIZED-SPARK-2025.git

cd CEID-DECENTRALIZED-SPARK-2025
```

## Installing Kafka and Spark
For this project, Kafka 3.9.0 (Scala 2.13) and Spark 3.5.3 (Scala 2.12.18) were used.

First, go to the [Kafka download page](https://kafka.apache.org/community/downloads/) and find the matching binary version. Get the URL and download like so:

```
wget https://archive.apache.org/dist/kafka/3.9.0/kafka_2.13-3.9.0.tgz
```
Unzip the file to the location where Kafka will be installed:
```
tar -xzf kafka_2.13-3.9.0.tgz
```
It is recommended that you export the installation location to the `KAFKA_HOME` environment variable:
```
echo "export KAFKA_HOME=<full_kafka_path>/kafka_2.13-3.9.0" >> ~/.bashrc
```

Now go to [Spark's download page](https://spark.apache.org/downloads.html) and find version `3.5.3`. Older versions can also be found in the [archive](https://archive.apache.org/dist/spark/). Like before:
```
wget https://archive.apache.org/dist/spark/spark-3.5.3/spark-3.5.3-bin-hadoop3.tgz
```
```
tar -xvzf kafka_2.13-3.9.0.tgz
```
Once again, it is recommended that you save Spark's installation location to the `SPARK_HOME` environment variable. We also add some directories to `PATH`, so that we can run commands like `spark-submit` from anywhere:
```
echo "export SPARK_HOME=<full_spark_path_here>/spark-3.5.3-bin-hadoop3" >> ~/.bashrc
echo "export PATH=$PATH:$SPARK_HOME/bin:$SPARK_HOME/sbin >> ~/.bashrc
```

Finally, for Spark to be able to communicate with Kafka and MongoDB, we need the following packages:
<table>
  <tr>
    <th>Package</th>
    <th>Description</th>
  </tr>
  <tr><td><a href="https://mvnrepository.com/artifact/org.apache.spark/spark-sql-kafka-0-10_2.12/3.5.3">org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3</a></td><td>Kafka support for Spark</td></tr>

  <tr><td><a href="https://mvnrepository.com/artifact/org.mongodb.spark/mongo-spark-connector_2.12/10.4.0">org.mongodb.spark:mongo-spark-connector_2.12:10.4.0</a></td><td>MongoDB connector for Spark</td></tr>
</table>

Installing the packages is as simple as editing the following file:
```
nano $SPARK_HOME/conf/spark-defaults.conf
```
Its contents should look something like this:
```
spark.jars.packages     org.mongodb.spark:mongo-spark-connector_2.12:10.4.0,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3
spark.driver.memory     2g
```

**💣 Important Notes**:
- You do not have to use the exact Kafka/ Spark versions as above. This is just to clarify which versions the project was tested on. And I am NOT touching something that works.
- Scala versions between Kafka and Spark do not have to match
- The Spark-Kafka connector does not care too much about the Kafka broker version, due to backwards compatibility. Just install a recent enough Kafka to be on the safer side.
- It is important that the Spark packages above match your Spark installation. For example, in ```org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3```, the Scala version is ```2.12``` and the Spark version is ```3.5.3```. Sometimes, even packages for older Spark versions may work, but **the Scala version must absolutely always match**!

## Installing MongoDB
Installing MongoDB for Ubuntu is very straightforward. Just follow the [official instructions](https://www.mongodb.com/docs/manual/administration/install-community-linux/?linux-distro=ubuntu&linux-method=pkg#install). Once you install it, start it with:
```
sudo systemctl start mongod
```

For displaying the stored data, it is highly recommended that you install **MongoDB Compass**. Once again, [follow the official instructions](https://www.mongodb.com/docs/compass/install/?operating-system=linux&package-type=.deb#download-and-install-compass-3).

## Installing Python dependencies
To install the necessary Python packages, first create a virtual environment:
```
python3 -m venv bike
```
Enter the environment. If all goes well, you should see the name of the environment next to your name:
```
source bike/bin/activate
```
Now, install the packages from the `requirements.txt` file in the repository's directory:
```
pip install -r requirements.txt
```

<sub><sub><sub>There is a chance we just double-installed Spark through Pyspark, but let's just ignore it for now...</sub></sub></sub>


## Running the pipeline
First of all, know that the Kafka producer uses the [One Call API 3.0](https://openweathermap.org/api/one-call-3) for weather data. To get an API key, you need a [subscription](https://openweathermap.org/api/bbox-groupby-transfer), which includes 1000 free calls per day. Once you obtain the key, rename `api_key.json.example` to `api_key.json` and replace the value inside. I assure you, the current "API key" will not work.

Then, open a terminal window and start the following process. This is needed by Kafka to function:
```
$KAFKA_HOME/bin/zookeeper-server-start.sh config/zookeeper.properties
```
On a second terminal window, run the Kafka broker:
```
$KAFKA_HOME/bin/kafka-server-start.sh config/server.properties
```
Then, on a third terminal window, run the `kafka.sh` script in the repository's directory, which will clear/ initialize the topics:
```
./kafka.sh
```
On the same window, you can start the Spark consumer like so:
```
spark-submit spark_consumer.py
```
Wait for it to stabilize and then, you guessed it, on a FOURTH window, we can finally start the producer:
```
python kafka_producer.py
```
If you open MongoDB compass, you should start seeing the raw joins immediately. The first actually meaningful statistics will show up 1-2 hours later (depending on when you started), once `station_information` refreshes and the hourly window closes (at the start of each hour). This is due to the time conditions/ watermarking.

# Team Members

This was a team project, so I also want to thank my partner for his immense help!


<table align="center">
  <tr>
    <td align="center">
      <a href="https://github.com/PKalozoumis">
        <img src="https://github.com/PKalozoumis.png" width="80" alt="PKalozoumis"/>
        <br/>
        <b>PKalozoumis</b>
      </a>
    </td>
    <td align="center">
      <a href="https://github.com/Nikolis2002">
        <img src="https://github.com/Nikolis2002.png" width="80" alt="Nikolis2002"/>
        <br/>
        <b>Nikolis2002</b>
      </a>
    </td>
  </tr>
</table>
