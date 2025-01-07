from kafka import KafkaConsumer
from pyspark import SparkConf
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.streaming.query import StreamingQuery
from pyspark.sql.streaming import StreamingQueryListener
from pyspark.sql.window import Window
from pyspark.sql import functions as F
from pyspark.sql.functions import from_json, col, count, avg, to_timestamp,first,lit,window,stddev_samp, expr,min , max, sum
from pyspark.sql.types import StructType, StructField, StringType, FloatType, TimestampType, IntegerType,LongType, DecimalType

class WatermarkListener(StreamingQueryListener): #We added a watermark listener, in order to see the current watermarks 
    def onQueryProgress(self, event):
        watermark = event.progress.eventTime
        print(watermark)


    def onQueryStarted(self, event):
        return super().onQueryStarted(event)
    
    def onQueryTerminated(self, event):
        return super().onQueryTerminated(event)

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

def write_to_console(df: DataFrame, mode: str) -> StreamingQuery:
    query = df.writeStream\
    .outputMode(mode)\
    .format("console")\
    .trigger(processingTime="30 seconds") \
    .start()

    return query

#=================================================================================================

def spark_session() -> SparkSession:

    spark_conf = SparkConf()
    spark_conf.set('spark.sql.adaptive.coalescePartitions.parallelismFirst', 'true')
    spark_conf.set("spark.sql.streaming.multipleWatermarkPolicy", "max")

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

info_ttl_sec = 240
weather_window_min = 2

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
        F.count("*").alias("num_status_samples"),
        F.avg("utilization").alias("avg_util"),
        F.max("utilization").alias("max_util"),
        F.min("utilization").alias("min_util")
    )

    weather_windowed = weather_df.groupBy(F.window("timestamp", f"{weather_window_min} minutes")).agg(
        F.count("*").alias("num_weather_samples"),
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
    withColumn("city_name", F.lit("New York")).withColumn("timestamp", "window.start").drop("window")
    
    write_to_collection(weather_corr, "weather_corr")

    spark.streams.awaitAnyTermination()
        
#=================================================================================================

spark = spark_session()

spark.sparkContext.setLogLevel("ERROR")
spark.streams.addListener(WatermarkListener())

weather_df = kafka_session(spark, "weather_info")
info_df = kafka_session(spark, "station_information")
status_df = kafka_session(spark, "station_status")

data_processing(status_df, info_df, weather_df)