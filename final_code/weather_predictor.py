import requests
import json
from pyspark.sql import SparkSession
from pyspark.ml.regression import RandomForestRegressionModel
from pyspark.ml.feature import VectorAssembler
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, FloatType, TimestampType, IntegerType
import configparser

config = configparser.ConfigParser()
config.read("config.ini")

schema = StructType([
    StructField("dt", IntegerType(), True),          # Date field
    StructField("temp", FloatType(), True),         # Temperature field
    StructField("clouds", FloatType(), True),       # Cloudiness field
    StructField("wind_speed", FloatType(), True),   # Wind speed field
    StructField("precipitation", IntegerType(), True) # Precipitation field
])


API_KEY = None

with open(config["Files"]["api_key_location"], "r") as f:
    API_KEY = json.load(f)["key"]

WEATHER_URL = f"https://api.openweathermap.org/data/3.0/onecall?lat=40.730610&lon=-73.935242&exclude=daily&appid={API_KEY}"

spark =SparkSession.builder.appName("LoadForest").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

model=RandomForestRegressionModel.load("random_forest_predictor")

def create_assembler():
    columns= ["seconds", "temperature", "wind_speed", "cloudiness", "precipitation"]
    return  VectorAssembler(inputCols=columns, outputCol="features")

def weather_data():
    print("Requesting weather data for 1h from now")
    data = requests.get(WEATHER_URL)

    if data is not None:

        data = data.json()

        json_data = data["hourly"][1]
        json_data["precipitation"] = data["minutely"][-1]["precipitation"]
        del json_data["weather"]

        print(json_data)

        res = spark.createDataFrame([json_data]).select(F.col("dt").cast("timestamp"), F.col("temp").alias("temperature"), F.col("clouds").alias("cloudiness"), "wind_speed", "precipitation")
        res = res.withColumn("start_of_day", F.date_trunc("day", F.col("dt"))).withColumn("seconds", F.unix_timestamp("dt") - F.unix_timestamp("start_of_day"))

    res.show()
        
    return res


def predict_bike_usage():
    
    data = weather_data()

    data_transformed=create_assembler().transform(data)

    prediction=model.transform(data_transformed)

    prediction.select("features","prediction").show()


if __name__ == "__main__":
    predict_bike_usage()