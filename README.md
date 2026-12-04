# 🌐 CEID-DECENTRALIZED-SPARK-2025

This project was made for the **9th semester** undergraduate elective course **"Decentralized Data Technologies"** of the **Computer Engineering & Informatics Department (CEID), University of Patras**.

The purpose of this project is to develop a data streaming and processing pipeline using **Apache Kafka** and **Apache Spark** to analyze usage patterns of communal bikes in real time, by integrating data from various **REST APIs**. The system relies on the [GBFS (General Bikeshare Feed Specification)](https://github.com/MobilityData/gbfs) standard to gather bike-sharing data from [New York's CitiBike system](https://citibikenyc.com/system-data), then correlates it with weather data from [OpenWeatherMap's API](https://openweathermap.org/api/one-call-3). The processed data is stored in a **MongoDB** database and is later retrieved for offline training of predictive models with **SparkML**.

# Features
- A custom **Kafka producer** that uses a **multi-threaded scheduler** to periodically collect data from the following **REST APIs**:

  - `station_information`: General information about a station that is of static nature (i.e. doesn't change too frequently). This includes location, name and capacity. Data is pulled and stored in memory every `3h`, but the Kafka stream gets refreshed every `1h` to ensure results get committed frequently.

  - `station_status`: Our primary data stream, which includes the current state of each station (e.g. how many bikes are available). Data is pulled dynamically based on the TTL returned by the API, usually every `1m`, but we also have a set minimum of `5m`
  - `weather_info`: Weather data for New York. Data is pulled every `20m`.

- Exhaustive **error-checking** and **recovery** to ensure the Kafka producer remains up as much as it can!

- **Logging** of every action and error, to effectively monitor the system's behavior remotely.

- **Spark consumer** that calculates the bike utilization percentage for the entire city per hour, based on each station's hourly utilization.

- Usage of **time conditions** and **watermarking** on the Data Frames to ensure that older state gets cleared from memory, results get committed to the database on time, and every row of the quicker stream properly joins on the slower stream without mistakes!

- Training of a **Random Forest** regression model on the correlated data, to later predict utilization percentage based on weather conditions of the next hour.

- **Performance listener** on Spark, which stores various metrics to the database for offline evaluation.

- **Debugging tools** through command-line arguments, to accurately study the beast that is Structured Streaming...

- The results from running the pipeline for a couple of days are available in `weather_corr.json`


<p align="center">
  <img src="README_ASSETS/kabuuris.png" alt="Spark processing pipeline" width="50%" />
</p>

# Setup

First, clone this repository and enter the directory:
```bash
git clone git@github.com:PKalozoumis/CEID-DECENTRALIZED-SPARK-2025.git

cd CEID-DECENTRALIZED-SPARK-2025
```

> [!NOTE]
> For this project, **Kafka 3.9.0 (Scala 2.13)** and **Spark 3.5.3 (Scala 2.12.18)** were used. You do not have to use the exact Kafka/Spark versions as seen here. This is just to clarify which versions the project was tested on.

> [!TIP]
> Scala versions between Kafka and Spark do not have to match

## Getting an API key
First of all, know that the Kafka producer uses the [One Call API 3.0](https://openweathermap.org/api/one-call-3) for weather data. To get an API key, you need a [subscription](https://openweathermap.org/api/bbox-groupby-transfer), which includes 1000 free calls per day. Once you obtain the key, rename `api_key.json.example` to `api_key.json` and replace the value inside. I assure you, the current "API key" will not work.

## Installing Python dependencies
This project uses uv for Python dependencies. Install it by following the [official instructions](https://docs.astral.sh/uv/getting-started/installation/#__tabbed_1_1).

Once installed, create the virtual environment. This will download Python 3.12, if you don't have it already, along with all the required packages:
```shell
uv sync
```

Remember to activate the environment:
```shell
source .venv/bin/activate
```

## Installing Kafka and MongoDB

The most convenient way to install these at the same time is through Docker. Make sure to look at the [official Docker installation instructions](https://docs.docker.com/engine/install/) if you don't have it already.

We provide a Docker Compose file for creating all the required containers. To set important parameters, such as ports, first rename `.env.example` to simply `.env` and then edit it to your liking.

For displaying the stored data, it is also highly recommended that you install [**MongoDB Compass**](https://www.mongodb.com/docs/compass/install/?operating-system=linux&package-type=.deb#download-and-install-compass-3).


## Installing Java
For Spark to work, Java is required. To check if Java is installed, run the following:
```shell
java -version
```
You should see something like the following:
```
openjdk version "17.0.17" 2025-10-21
OpenJDK Runtime Environment Temurin-17.0.17+10 (build 17.0.17+10)
OpenJDK 64-Bit Server VM Temurin-17.0.17+10 (build 17.0.17+10, mixed mode, sharing)
```

To install on Debian-based distributions (e.g. Ubuntu), run the following:
```bash
# Update package lists
sudo apt update

# Install OpenJDK 17 (any higher version should work)
sudo apt install openjdk-17-jdk
```

Spark also requires that the `JAVA_HOME` is set. You can add the following line to your `~/.bashrc`
```shell
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
```

Verify the installation with ```java -version```

> [!TIP]
> You can also look into [**SDKMAN**](https://sdkman.io/) if you're curious about a cooler approach to getting Java versions


## Installing Spark (manually)

> [!WARNING]
>A Spark distribution is already provided by one of our Python dependencies, Pyspark, so a separate install is generally unnecessary. Look at the "**Installing Spark (through Pyspark)**" section for further details

Go to [Spark's download page](https://spark.apache.org/downloads.html) and find version `3.5.3`. Older versions can also be found in the [archive](https://archive.apache.org/dist/spark/). Like before:
```shell
wget https://archive.apache.org/dist/spark/spark-3.5.3/spark-3.5.3-bin-hadoop3.tgz
```
```shell
tar -xzf spark-3.5.3-bin-hadoop3.tgz
```
You must put Spark's installation location in the `SPARK_HOME` environment variable, as this is where it will look for the package definitions we'll set up later. We also add some directories to `PATH`, so that we can run commands like `spark-submit` from anywhere. Add the following to `~/bashrc`:
```shell
# Replace with your actual Spark path
export SPARK_HOME=<full_spark_path_here>/spark-3.5.3-bin-hadoop3
export PATH=$PATH:$SPARK_HOME/bin:$SPARK_HOME/sbin
```

Open a new terminal window and verify your installation like so. If everything went smoothly, this should print a path:
```shell
which spark-submit
```

For Spark's **config directory**, simply follow this path:
```shell
cd $SPARK_HOME/conf
```

You should now continue the setup from the **Getting Spark packages** section

## Installing Spark (through Pyspark)

Good news, there is nothing to do here. Just locate your **config directory** for the next steps. To go to the location of your Pyspark Spark installation, run the following script: 
```shell
cd $(find_spark_home.py)
```

Then, create the configuration folder yourself:
```shell
mkdir conf
```

You should now continue the setup from the **Getting Spark packages** section

## Getting Spark packages
> [!NOTE]
> This needs to be done regardless of the installation method you chose before

For Spark to be able to communicate with Kafka and MongoDB, we need the following packages:
<table>
  <tr>
    <th>Package</th>
    <th>Description</th>
  </tr>
  <tr><td><a href="https://mvnrepository.com/artifact/org.apache.spark/spark-sql-kafka-0-10_2.12/3.5.3">org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3</a></td><td>Kafka support for Spark</td></tr>

  <tr><td><a href="https://mvnrepository.com/artifact/org.mongodb.spark/mongo-spark-connector_2.12/10.4.0">org.mongodb.spark:mongo-spark-connector_2.12:10.4.0</a></td><td>MongoDB connector for Spark</td></tr>
</table>

Installing the packages is as simple as going into the `conf` directory and creating the following file:
```shell
nano spark-defaults.conf
```
Put this inside:
```
spark.jars.packages     org.mongodb.spark:mongo-spark-connector_2.12:10.4.0,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3
spark.driver.memory     2g
```

> [!WARNING]
> It is important that the Spark packages above match your Spark installation. For example, in ```org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3```, the Scala version is ```2.12``` and the Spark version is ```3.5.3```. Sometimes, even packages for older Spark versions may work, but **the Scala version must absolutely always match**!

> [!TIP]
> The Spark-Kafka connector does not care too much about the Kafka broker version, due to backwards compatibility (it will work with older Kafka versions). Just install a recent enough Kafka to be on the safer side.




# How to Run

First, start the Docker containers:
```shell
docker-compose up -d
```

Then, initialize Kafka, otherwise Spark will complain about non-existent topics. The errors/warning you'll see are harmless:

```shell
./kafka.sh
```


On the same window, you can start the Spark consumer like so:
```shell
spark-submit spark_consumer.py
```
Wait for it to stabilize and then start the producer on a new window:
```shell
python kafka_producer.py
```
If you open MongoDB compass, you should start seeing the raw joins immediately. The first actually meaningful statistics will show up 1-2 hours later (depending on when you started), once `station_information` refreshes and the hourly window closes (at the start of each hour). This is due to the time conditions/ watermarking.

For the machine learning part, instead of waiting for training data to accumulate, you can load `weather_corr.json` into a MongoDB collection with the same name. This file includes our results from a couple of days of running this pipeline.

To create the model, run:
```shell
# You can optionally name the model.
# Default name is "random_forest_predictor"
spark-submit weather_train.py --name <model_name>
```

To use the model for inference, run the following. This calls the weather API to get the weather conditions of the next hour, which we then pass as input to our model to predict bike utilization:
```shell
# Optionally specify the model to load. 
# Default model is "random_forest_predictor"
spark-submit weather_predictor.py <model_name>
```

# Team Members

This was a team project, so I also want to thank my colleague for his immense help!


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
