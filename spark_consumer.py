from kafka import KafkaConsumer
from pyspark.sql import SparkSession
from pyspark.sql.window import Window
from pyspark.sql import functions as F
from pyspark.sql.functions import from_json, col, count, avg, to_timestamp,first,lit,window,stddev_samp
from pyspark.sql.types import StructType, StructField, StringType, FloatType, TimestampType, IntegerType,LongType, DecimalType

weather_schema = StructType([
    StructField("time", LongType()),
    StructField("temp", FloatType()),
    StructField("clouds", IntegerType()),
    StructField("wind_speed", FloatType())
])

station_information_schema = StructType([
    StructField("station_id", IntegerType()),
    StructField("capacity", FloatType()),
    StructField("lat", DecimalType(8,6)),
    StructField("lng", DecimalType(8,6))
])

station_status_schema = StructType([
    StructField("station_id", IntegerType()),
    StructField("num_bikes_available", IntegerType()),
    StructField("num_docks_available", IntegerType())
])

def spark_session():
    return SparkSession.builder.appName("Bike Data").master("local[*]") .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,""org.mongodb.spark:mongo-spark-connector_2.12:3.0.2") \
        .config("spark.mongodb.input.uri", "mongodb://localhost:27017/bike_sharing_data") \
        .config("spark.mongodb.output.uri", "mongodb://localhost:27017/bike_sharing_data") \
        .getOrCreate() #create a spark seesion in order to store data in the simulation database and its collections

def kafka_session(spark, topic): #create a kafka session, on the localhost ,and start to read from the start
    return spark.readStream.format("kafka").option("kafka.bootstrap.servers","localhost:9092").option("subscribe", topic).option("startingOffsets", "earliest").load()


def read_kafka_message(dataframe,message):

    data = message.select(from_json(col("value").cast("string"),dataframe).alias("data")).select("data.*")
    
    return data

def data_processing(status_df,info_df,weather_df):
    sum_capacity=info_df.select(sum("capacity")).first()[0]
    station_joined= status_df.join(info_df,on="station_id",how="inner")

    station_util = station_joined.withColumn("utilization", (col("capacity") - col("num_docks_available"))/col("capacity"))

    station_util=station_util.withColumn("bike_usage",(col("capacity")-col("num_bikes_available"))/col("capacity"))

    weather_cor_bikes=station_util.groupby(window(col("timestamp"),"10 minutes")).agg(
        avg("bike_usage").alias("bike_util"),
    ).join(weather_df,on="timestamp",how="inner")

    city_util = status_df.select((sum("num_docks_available")/sum_capacity).alias("utilization across the city"),
    col("time"))



    hourly_station_util = station_util.groupBy(window(col("timestamp"),"1 hour"),col("station_id")).agg(
        avg("utilization").alias("average_docking_station_utilisation"),
        max("utilization").alias("max_docking_station_utilisation"),
        min("utilization").alias("min_docking_station_utilisation"),
        stddev_samp("utilization").alias("std_dev_docking_station_utilisation")       
        )



 


#==========================================================================================================

spark = spark_session()

weather_df = kafka_session(spark, "weather_info")
info_df = kafka_session(spark, "station_information")
status_df = kafka_session(spark, "station_status")