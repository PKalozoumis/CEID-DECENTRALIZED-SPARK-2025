from kafka import KafkaConsumer
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.streaming.query import StreamingQuery
from pyspark.sql.window import Window
from pyspark.sql import functions as F
from pyspark.sql.functions import from_json, col, count, avg, to_timestamp,first,lit,window,stddev_samp, expr
from pyspark.sql.types import StructType, StructField, StringType, FloatType, TimestampType, IntegerType,LongType, DecimalType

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

def write_to_collection(df: DataFrame, collection: str) -> StreamingQuery:

    def mdb_write(batch, batch_id):
        batch.write\
            .format("mongodb")\
            .mode("append")\
            .option("spark.mongodb.connection.uri", "mongodb://localhost:27017/")\
            .option("database", "stupid_test")\
            .option("collection", collection)\
            .save()
        
    query = df.writeStream.outputMode("append").foreachBatch(mdb_write).start()
    
    return query

#=================================================================================================

def write_to_console(df: DataFrame, mode: str) -> StreamingQuery:
    query = df.writeStream\
    .outputMode(mode)\
    .format("console")\
    .start()

    return query

#=================================================================================================

def spark_session() -> SparkSession:
    return SparkSession.builder.appName("Bike Data").master("local[*]").getOrCreate() #create a spark seesion in order to store data in the simulation database and its collections

#=================================================================================================

def kafka_session(spark: SparkSession, topic: str) -> DataFrame:
    schema = None

    if topic == "weather_info": schema = weather_schema
    elif topic == "station_status": schema = station_status_schema
    elif topic == "station_information": schema = station_information_schema

    streaming_df = spark.readStream.format("kafka").option("kafka.bootstrap.servers","localhost:9092").option("subscribe", topic).load()
    return streaming_df.select(from_json(col("value").cast("string"), schema).alias("data")).select("data.*")

#=================================================================================================

def data_processing(status_df: DataFrame, info_df: DataFrame, weather_df: DataFrame) -> None:

    queries: list[StreamingQuery] = []

    status_df = status_df.withColumnRenamed("timestamp", "status_time").withWatermark("status_time", "0 seconds")
    info_df = info_df.withColumnRenamed("timestamp", "info_time")

    #Should this be done in the Kafka producer instead?
    status_df = status_df.drop_duplicates(["station_id", "status_time"])

    queries.append(write_to_console(status_df, "append"))

    #As soon as we get new information about the stations, we don't need any potentially outdated info that may come later
    #No tolerance for late data
    #NOTE THAT OLD DATA THAT'S ALREADY IN THE DATAFRAME DOES NOT GET CLEANED UP 
    #Watermarking is REQUIRED BY SPARK (!!!!) when performing aggregations and joins
    info_df = info_df.withWatermark("info_time", "0 seconds")

    #Add information about the total capacity of all stations to the info df
    sum_capacity = info_df.groupBy("info_time").agg(F.sum("capacity").alias("total_capacity"))
    info_df = info_df.join(sum_capacity, "info_time")

    #Assuming that the station_information windows aren't overlapping...
    # ...this ensures that each status row matches with ONLY THE MOST RECENT information row
    station_joined = status_df.join(info_df,
        (status_df["station_id"] == info_df["station_id"]) &
        (status_df["status_time"] >= info_df["info_time"]) &
        (status_df["status_time"] < info_df["info_time"] + F.expr("INTERVAL 86400 SECONDS")) #Example ttl for station_information (1 day)
    )
    
    queries.append(write_to_collection(station_joined, "joined"))
    #queries.append(write_to_console(station_joined, "append"))
    
    for q in queries:
        q.awaitTermination()
        
#==========================================================================================================

spark = spark_session()

spark.sparkContext.setLogLevel("ERROR")

weather_df = kafka_session(spark, "weather_info")
info_df = kafka_session(spark, "station_information")
status_df = kafka_session(spark, "station_status")

data_processing(status_df, info_df, weather_df)