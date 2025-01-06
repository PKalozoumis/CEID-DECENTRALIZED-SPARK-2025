from kafka import KafkaConsumer
from pyspark import SparkConf
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.streaming.query import StreamingQuery
from pyspark.sql.streaming import StreamingQueryListener
from pyspark.sql.window import Window
from pyspark.sql import functions as F
from pyspark.sql.functions import from_json, col, count, avg, to_timestamp,first,lit,window,stddev_samp, expr,min , max, sum
from pyspark.sql.types import StructType, StructField, StringType, FloatType, TimestampType, IntegerType,LongType, DecimalType
import shutil
import os
import json
import time
import random
import string

class WatermarkListener(StreamingQueryListener):
    def onQueryProgress(self, event):
        watermark = event.progress.eventTime
        print(watermark)
        #if watermark:
            #print(f"Current Watermark: {watermark}")

    def onQueryStarted(self, event):
        return super().onQueryStarted(event)
    
    def onQueryTerminated(self, event):
        return super().onQueryTerminated(event)

weather_schema = StructType([
    StructField("timestamp", TimestampType()),
    StructField("temp", FloatType()),
    StructField("clouds", IntegerType()),
    StructField("wind_speed", FloatType())
])

station_information_schema = StructType([
    StructField("timestamp", TimestampType()),
    StructField("station_id", StringType()),
    StructField("station_name", StringType()),
    StructField("capacity", IntegerType()),
    StructField("lat", DecimalType(8,6)),
    StructField("lng", DecimalType(8,6))
])


station_status_schema = StructType([
    StructField("timestamp", TimestampType()),
    StructField("station_id", StringType()),
    StructField("num_bikes_available", IntegerType()),
    StructField("num_docks_available", IntegerType())
])

#=================================================================================================

def write_to_collection(df: DataFrame, collection: str, query_name: str = None) -> StreamingQuery:

    if query_name is None:
        query_name = collection
        #query_name = ''.join(random.choices(string.ascii_letters + string.digits, k=10))

    def mdb_write(batch, batch_id):
        batch.write\
            .format("mongodb")\
            .mode("append")\
            .option("spark.mongodb.connection.uri", "mongodb://localhost:27017/")\
            .option("database", "stupid_test")\
            .option("collection", collection)\
            .save()
        
    query = df.writeStream.outputMode("append").foreachBatch(mdb_write).queryName(query_name).start()
    
    return query

#=================================================================================================

def write_to_console(df: DataFrame, mode: str) -> StreamingQuery:
    query = df.writeStream\
    .outputMode(mode)\
    .format("console")\
    .trigger(processingTime="30 seconds") \
    .start()

    #.trigger(processingTime="30 seconds") \

    return query

#=================================================================================================

def spark_session() -> SparkSession:

    spark_conf = SparkConf()
    spark_conf.set('spark.sql.adaptive.coalescePartitions.parallelismFirst', 'true')
    spark_conf.set("spark.sql.streaming.multipleWatermarkPolicy", "max")
    #spark_conf.set('spark.executor.instances', '2')
    #spark_conf.set('spark.sql.adaptive.coalescePartitions.initialPartitionNum', 36) #Prevent too many small partitions to avoid overhead

    return SparkSession.builder.config(conf=spark_conf).config('spark.executor.cores', 10).config("spark.executor.memory", "7g").appName("Bike Data").master("local[*]").getOrCreate() #create a spark seesion in order to store data in the simulation database and its collections

#=================================================================================================

def kafka_session(spark: SparkSession, topic: str) -> DataFrame:
    schema = None

    if topic == "weather_info": schema = weather_schema
    elif topic == "station_status": schema = station_status_schema
    elif topic == "station_information": schema = station_information_schema

    streaming_df = spark.readStream.format("kafka").option("kafka.bootstrap.servers","localhost:9092").option("subscribe", topic).load()
    return streaming_df.select(from_json(col("value").cast("string"), schema).alias("data")).select("data.*")

#=================================================================================================

info_ttl_sec = 480
weather_window_min = 4

def data_processing(status_df: DataFrame, info_df: DataFrame, weather_df: DataFrame) -> None:

    queries: list[StreamingQuery] = []

    weather_df = weather_df.withWatermark("timestamp", "1 millisecond")

    status_df = status_df.withColumnRenamed("timestamp", "status_time").withWatermark("status_time", "1 millisecond")

    #As soon as we get new information about the stations, we don't need any potentially outdated info that may come later
    #No tolerance for late data
    #Watermarking is REQUIRED BY SPARK (!!!!) when performing aggregations and joins
    info_df = info_df.withColumnRenamed("timestamp", "info_time").withWatermark("info_time", "1 millisecond")

    #Assuming that the station_information windows aren't overlapping...
    # ...this ensures that each status row matches with ONLY THE MOST RECENT information row
     #-----------------------------------------------------------------------------------------------------------
    station_joined = status_df.join(info_df, #first_check
        (status_df["station_id"] == info_df["station_id"]) &
        (status_df["status_time"] >= info_df["info_time"]) &
        (status_df["status_time"] < info_df["info_time"] + F.expr(f"INTERVAL {info_ttl_sec} SECONDS")) #Example ttl for station_information (1 day)
    )

    queries.append(write_to_collection(station_joined, "joined"))
    #queries.append(write_to_console(station_joined, "append"))

    #new utilization = num_docks_avail/capacity first check,
    #new city_util= Σnum_docks_avail/Σcapacity
    #new join = join(weather,utilization)
    #weather_cor= avg(util),weather
    #-> status 1 lepto
    #-> weather 15 lepta 

    util = station_joined.withColumn("utilization", (col("num_docks_available"))/col("capacity"))

    util_windowed= util.groupBy(window("status_time", f"{weather_window_min} minutes")).agg(F.avg("utilization"), F.count("*").alias("num_status_samples"))
    weather_windowed = weather_df.groupBy(F.window("timestamp", f"{weather_window_min} minutes")).agg(F.avg("temp"), F.avg("clouds"), F.avg("wind_speed"), F.count("*").alias("num_weather_samples"))
    weather_corr = util_windowed.join(weather_windowed,"window").withColumn("start", F.col("window.start")).withColumn("end", F.col("window.end"))
    
    queries.append(write_to_collection(weather_corr, "weather_corr"))
    #queries.append(write_to_console(weather_corr, "append"))

    '''
    weather_corr = util_windowed.join(weather_df, 
        (weather_df["timestamp"] >= util_windowed["window.start"]) & 
        (weather_df["timestamp"] < util_windowed["window.end"]))
    '''
    
    #queries.append(write_to_console(weather_corr, "append"))

    #weather_corr = util_windowed.join(weather_windowed, "window")

    #queries.append(query)

    spark.streams.awaitAnyTermination()

    '''
    for q in queries:
        q.awaitTermination()
    '''
        
    
#==========================================================================================================

def write_file(streaming_df):

    if os.path.exists("latest_station_info.json"):
        shutil.rmtree('latest_station_info.json')
    '''
    def func(batch: DataFrame, id: int):
        new_version = batch.select("timestamp").distinct().collect()

        if len(new_version) > 0:
            print(new_version[0])
            info_df.write.format("delta").mode("overwrite").save("latest_station_info.json")

    return streaming_df.writeStream.trigger(processingTime="30 seconds").foreachBatch(func).start()
    '''
    return info_df.writeStream.format("json").trigger(processingTime="30 seconds").outputMode("append").option("checkpointLocation", "checkpoint").start("latest_station_info.json")

#=================================================================================================
def check_info_version(info_df):
    global last_updated

    new_version=info_df.select("timestamp").distinct().collect()

    if new_version != last_updated:
        info_df.writeStream.format("delta").mode("overwrite").save("latest_station_info.json")
    else :
        print("no new status_info!")

#=================================================================================================

def read_static_info(spark: SparkSession) -> DataFrame:
    with open("station_information.json", "r") as f:
        jdata = json.load(f)
        timestamp = jdata["last_updated"]
        jstring = json.dumps(jdata["data"]["stations"])

    rdd = spark.sparkContext.parallelize([jstring])
    info_df = spark.read.json(rdd).select("station_id", col("name").alias("station_name"), "capacity", "lat", col("lon").alias("lng")).withColumn("info_time", F.lit(time.time()).cast("timestamp"))


#=================================================================================================

spark = spark_session()

spark.sparkContext.setLogLevel("ERROR")
spark.streams.addListener(WatermarkListener())

weather_df = kafka_session(spark, "weather_info")
info_df = kafka_session(spark, "station_information")
status_df = kafka_session(spark, "station_status")

data_processing(status_df, info_df, weather_df)