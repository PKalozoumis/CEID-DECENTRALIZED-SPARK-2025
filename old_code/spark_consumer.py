from kafka import KafkaConsumer
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.streaming.query import StreamingQuery
from pyspark.sql.window import Window
from pyspark.sql import functions as F
from pyspark.sql.functions import from_json, col, count, avg, to_timestamp,first,lit,window,stddev_samp, expr,min , max, sum
from pyspark.sql.types import StructType, StructField, StringType, FloatType, TimestampType, IntegerType,LongType, DecimalType

weather_schema = StructType([
    StructField("timestamp", TimestampType()),
    StructField("temp", FloatType()),
    StructField("clouds", IntegerType()),
    StructField("wind_speed", FloatType())
])

station_information_schema = StructType([
    StructField("timestamp", TimestampType()),
    StructField("last_updated", TimestampType()),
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

    #queries.append(write_to_console(status_df, "append"))

    #As soon as we get new information about the stations, we don't need any potentially outdated info that may come later
    #No tolerance for late data
    #NOTE THAT OLD DATA THAT'S ALREADY IN THE DATAFRAME DOES NOT GET CLEANED UP 
    #Watermarking is REQUIRED BY SPARK (!!!!) when performing aggregations and joins
    # info_df = info_df.withWatermark("info_time", "0 seconds")

    #Add information about the total capacity of all stations to the info df
    sum_capacity = info_df.groupBy("info_time").agg(F.sum("capacity").alias("sum_capacity"))
    info_df = info_df.join(sum_capacity, "info_time")
    #queries.append(write_to_console(info_df, "append"))

    #Assuming that the station_information windows aren't overlapping...
    # ...this ensures that each status row matches with ONLY THE MOST RECENT information row
    station_joined = status_df.join(info_df, #first_check
        (status_df["station_id"] == info_df["station_id"]) &
        (status_df["status_time"] >= info_df["info_time"]) &
        (status_df["status_time"] < info_df["info_time"] + F.expr("INTERVAL 86400 SECONDS")) #Example ttl for station_information (1 day)
    )


    station_util = station_joined.withColumn("utilization", (col("capacity") - col("num_docks_available"))/col("capacity")) #first_check
    queries.append(write_to_collection(station_util, "util_tester"))
    
    #sum_capacity=station_joined.groupBy
    #queries.append(write_to_console(station_util, "append"))
    
    city_util = station_joined.groupby("info_time").agg(sum("num_docks_available").alias("sum_docks"), max("sum_capacity").alias("sum_capacity"))
    query=write_to_collection(city_util,"tester")
    #queries.append(write_to_console(city_util, "append"))
    
    city_util = city_util.withColumn("city_utilization",(col("sum_capacity") - col("sum_docks"))/col("sum_capacity"))
    #query2=write_to_collection(city_util,"tester2")
    bike_util=station_util.withColumn("bike_usage",(col("capacity")-col("num_bikes_available"))/col("capacity"))

    weather_cor_bikes=bike_util.join(weather_df,
                                        (station_util.status_time>=weather_df.timestamp) &
                                        (station_util.status_time< weather_df.timestamp + F.expr("INTERVAL 600 SECONDS")))
    
    weather_cor_docks = weather_cor_bikes.groupBy(col("timestamp")).agg(
        avg("temp").alias("avg_temp"),
        avg("clouds").alias("avg_clouds"),
        avg("wind_speed").alias("avg_wind_speed"),
        avg("utilization").alias("average_docking_station_utilisation"),
        min("utilization").alias("max_docking_station_utilisation"),
        max("utilization").alias("min_docking_station_utilisation"),
        stddev_samp("utilization").alias("std_dev_docking_station_utilisation")
    )
    
    station_util_hourly = station_util.groupby(window(col("status_time"),"2 minutes")).agg(
        avg("utilization").alias("station_util"),
        min("utilization").alias("min_station_util"),
        max("utilization").alias("max_station_util"),
        stddev_samp("utilization").alias("std_station_util")
    )
    queries.append(write_to_console(station_util_hourly , "append"))
    #queries.append(write_to_collection(station_joined, "joined"))
    queries.append(write_to_collection(station_util_hourly,"aggs"))
    queries.append(query)
    #queries.append(query2)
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