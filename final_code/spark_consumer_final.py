from pyspark import SparkConf
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.streaming.query import StreamingQuery
from pyspark.sql.streaming import StreamingQueryListener
from pyspark.sql import functions as F
from pyspark.sql.functions import from_json, col, window
from pyspark.sql.types import StructType, StructField, StringType, FloatType, TimestampType, IntegerType
import time


spark = None



class WatermarkListener(StreamingQueryListener): #We added a watermark listener, in order to see the current watermarks 
    def onQueryProgress(self, event):
        watermark = event.progress.eventTime
        print(watermark)


    def onQueryStarted(self, event):
        return super().onQueryStarted(event)
    
    def onQueryTerminated(self, event):
        return super().onQueryTerminated(event)

#the schemas for the data recieved from the kafka source 
weather_schema = StructType([ 
    StructField("timestamp", TimestampType()),
    StructField("temp", FloatType()),
    StructField("clouds", IntegerType()),
    StructField("wind_speed", FloatType()),
    StructField("precipitation", IntegerType()),
])

station_information_schema = StructType([
    StructField("timestamp", TimestampType()),
    StructField("station_id", StringType()),
    StructField("station_name", StringType()),
    StructField("capacity", IntegerType())
])


station_status_schema = StructType([
    StructField("timestamp", TimestampType()),
    StructField("station_id", StringType()),
    StructField("num_bikes_available", IntegerType()),
    StructField("num_docks_available", IntegerType())
])

#a simple schema for the shutdown message
shutdown_schema = StructType().add("message", StringType())

#=================================================================================================
#a general purpose function that is being used to store processed batches 
def write_to_collection(df: DataFrame, collection: str, query_name: str = None) -> StreamingQuery:

    if query_name is None:
        query_name = collection

    def mdb_write(batch, batch_id):
        batch.write\
            .format("mongodb")\
            .mode("append")\
            .option("spark.mongodb.connection.uri", "mongodb://localhost:27017/")\
            .option("database", "decentralized_project_2025")\
            .option("collection", collection)\
            .save()
        
    query = df.writeStream.outputMode("append").foreachBatch(mdb_write).queryName(query_name).start()
    
    return query

#=================================================================================================
#write the batches to console,generally for testing purposes
def write_to_console(df: DataFrame, mode: str) -> StreamingQuery:
    query = df.writeStream\
    .outputMode(mode)\
    .format("console")\
    .trigger(processingTime="30 seconds") \
    .start()

    return query

#=================================================================================================

#the spark session
def spark_session() -> SparkSession:

    spark_conf = SparkConf()
    spark_conf.set('spark.sql.adaptive.coalescePartitions.parallelismFirst', 'true')
    spark_conf.set("spark.sql.streaming.multipleWatermarkPolicy", "max")

    return SparkSession.builder.config(conf=spark_conf).config('spark.executor.cores', 10).config("spark.executor.memory", "7g").appName("Bike Data").master("local[*]").getOrCreate() #create a spark seesion in order to store data in the simulation database and its collections

#=================================================================================================

#the kafka session
def kafka_session(spark: SparkSession, topic: str) -> DataFrame:
    schema = None

    if topic == "weather_info": schema = weather_schema
    elif topic == "station_status": schema = station_status_schema
    elif topic == "station_information": schema = station_information_schema

    streaming_df = spark.readStream.format("kafka").option("kafka.bootstrap.servers","localhost:9092").option("subscribe", topic).load()
    return streaming_df.select(from_json(col("value").cast("string"), schema).alias("data")).select("data.*")

#=================================================================================================

#subscribe to the special kafka topic for he shutdown
def read_shutdown_kafka(spark: SparkSession,topic="shutdown"):
    shutdown_df = spark.readStream.format("kafka").option("kafka.bootstrap.servers","localhost:9092").option("subscribe", topic).load()

    return shutdown_df.select(from_json(col("value").cast("string"), shutdown_schema).alias("data")).select("data.*").filter(col("message")=="shutdown")

#=================================================================================================

#if the message containing shutdown appears, we tell the spark to stop
def check_for_shutdown(batch_df,_):
    if not batch_df.isEmpty():
        print("Shutting down spark with message that came from the producer!!!")
        
        spark.stop()

        while spark.streams.active:
            print("Waiting for queries to stop...")
            time.sleep(1)


def stop_spark(shutdown_df):
    shutdown_df.writeStream.foreachBatch(check_for_shutdown).start()
#=================================================================================================

info_ttl_sec = 7200 #2 hours
weather_window_min = 60 #1 hour

def data_processing(status_df: DataFrame, info_df: DataFrame, weather_df: DataFrame) -> None:

    weather_df = weather_df.withWatermark("timestamp", "1 millisecond")
    status_df = status_df.withColumnRenamed("timestamp", "status_time").withWatermark("status_time", "1 millisecond")
    info_df = info_df.withColumnRenamed("timestamp", "info_time").withWatermark("info_time", "1 millisecond")

    #Assuming that the station_information windows aren't overlapping...
    # ...this ensures that each status row matches with ONLY THE MOST RECENT information row
     #-----------------------------------------------------------------------------------------------------------
    station_joined = status_df.join(info_df,
        (status_df["station_id"] == info_df["station_id"]) &
        (status_df["status_time"] >= info_df["info_time"]) &
        (status_df["status_time"] < info_df["info_time"] + F.expr(f"INTERVAL {info_ttl_sec} SECONDS"))
    )

    write_to_collection(station_joined, "joined")

    util = station_joined.withColumn("utilization", (col("num_docks_available"))/col("capacity"))

    util_windowed= util.groupBy(window("status_time", f"{weather_window_min} minutes"), status_df["station_id"]).agg(
        F.avg("utilization").alias("avg_util"),
        F.max("utilization").alias("max_util"),
        F.min("utilization").alias("min_util")
    )

    weather_windowed = weather_df.groupBy(F.window("timestamp", f"{weather_window_min} minutes")).agg(
        F.avg("temp").alias("temperature"),
        F.avg("wind_speed").alias("wind_speed"),
        F.avg("clouds").alias("cloudiness"),
        F.avg("precipitation").alias("precipitation")
    )

    weather_corr = util_windowed.join(weather_windowed,"window").groupBy("window").agg(
        F.avg("avg_util").alias("avg_util"),
        F.min("min_util").alias("min_util"),
        F.max("max_util").alias("max_util"),
        F.stddev("avg_util").alias("stddev_util"),

        #To keep them in the groupby query
        F.avg("temperature").alias("temperature"),
        F.avg("wind_speed").alias("wind_speed"),
        F.avg("cloudiness").alias("cloudiness"),
        F.avg("precipitation").alias("precipitation")
    ).\
    withColumn("city_name", F.lit("New York")).withColumn("timestamp", col("window.start")).drop("window").\
    select("timestamp", "city_name", "temperature", "wind_speed", "precipitation", "cloudiness", "avg_util", "max_util", "min_util", "stddev_util")
    
    write_to_collection(weather_corr, "weather_corr")
        
#=================================================================================================
spark = spark_session()

spark.sparkContext.setLogLevel("ERROR")
spark.streams.addListener(WatermarkListener())

weather_df = kafka_session(spark, "weather_info")
info_df = kafka_session(spark, "station_information")
status_df = kafka_session(spark, "station_status")
shutdown_df=read_shutdown_kafka(spark)

stop_spark(shutdown_df)
data_processing(status_df, info_df, weather_df)

spark.streams.awaitAnyTermination()

