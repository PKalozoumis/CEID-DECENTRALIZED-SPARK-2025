from pyspark.ml.regression import RandomForestRegressor
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import unix_timestamp, col, date_trunc
from pyspark.ml.feature import VectorAssembler
import argparse
import os
import sys
import shutil
import requests
import json
from datetime import datetime
from pyspark.sql import functions as F
from dotenv import load_dotenv

load_dotenv()

#===================================================================================================

mongo_uri = (
    f"mongodb://{os.getenv('DECENTRALIZED_MONGO_HOST')}:"
    f"{os.getenv('DECENTRALIZED_MONGO_PORT')}/"
    f"{os.getenv('DECENTRALIZED_MONGO_DBNAME')}."
    f"{os.getenv('DECENTRALIZED_MONGO_FINAL_COLLECTION')}"
)

spark = SparkSession.builder.appName("Training")\
    .config('spark.mongodb.read.connection.uri', mongo_uri)\
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

#===================================================================================================

#Adds NEW AND EXCITING features to the dataset (only one)
#Transforms input features into a vector, to be compatible with the random forest regressor
def vector_assembler(data: DataFrame):

    #Get seconds from the start of they day
    data = data.withColumn("start_of_day", date_trunc("day", col("timestamp")))
    data = data.withColumn("seconds", unix_timestamp("timestamp") - unix_timestamp("start_of_day"))
   
    columns= ["seconds", "temperature", "wind_speed", "cloudiness", "precipitation"]

    assembler = VectorAssembler(inputCols=columns, outputCol="features")
    data = assembler.transform(data)

    train_data = data.select("features", col("avg_util").alias("util"))

    train_data.show()

    return train_data

#===================================================================================================

if __name__ == "__main__":

    print("===========================================================================================")

    parser = argparse.ArgumentParser(description="Model training and evaluation for the bike sharing analytics system", allow_abbrev=False)
    parser.add_argument("--name", type=str, action="store", default="random_forest_predictor", help="Name of the trained model")
    parser.add_argument("--remote", action="store_true", default=False, help="Train on a remote dataset")
    args = parser.parse_args()

    model_dir = os.path.join("models", args.name)

    #Create models directory
    os.makedirs("models", exist_ok=True)

    if os.path.isdir(model_dir):
        shutil.rmtree(model_dir)

    model = None

    #Select dataset
    #-----------------------------------------------------------------------------------------------
    data: DataFrame = None

    if not args.remote: #Use local data

        print(f"Loading data from MongoDB database at {os.getenv('DECENTRALIZED_MONGO_HOST')}:{os.getenv('DECENTRALIZED_MONGO_PORT')}")

        # Load data from the database and transform it
        data = spark.read.format("mongodb").load()

        if data.count() == 0:
            print("But, there was nothing to load...")
            sys.exit()

    else: # Use CEID dataset

        from_timestamp = "2024-10-01 11:30:00"
        to_timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

        max_attempts = 5

        for i in range(max_attempts):
            try:
                r  = requests.get("http://usidas.ceid.upatras.gr/bikes/get_data.php", params={"from": from_timestamp, "to": to_timestamp})
                r.raise_for_status()

                #Extract json data from the response

                json_data = r.json()
                print(f"SERVER MESSAGE: {json_data['message']}")

                #Check response validity
                if json_data["code"] == 0:
                    sys.exit()                

                data = spark.read.json(spark.sparkContext.parallelize([json.dumps(json_data["data"]["records"])]))
                break

            except requests.exceptions.ConnectionError:
                if i < max_attempts - 1:
                    print("Could not connect to remote server. Retrying...")
                else:
                    print("Reached max number of attempts. Exiting...")
                    sys.exit()
            except requests.exceptions.HTTPError:
                if 500 <= r.status_code < 600:
                    print("Internal server error. Retrying...")
                else:
                    print("Client error. Exiting...")
                    sys.exit()
            except requests.exceptions.RequestException:
                print("An unknown error occurred. Exiting...")
                sys.exit()

        #After successfully getting the data...
        #Check which cities the dataset has

        city_list = data.groupBy("city_name").agg(F.count("*").alias("count")).orderBy(col("count").desc()).collect()
        print("\nThe remote dataset has the following cities:")

        for city in city_list:
            print(f"\t{city['city_name']} ({city['count']} records)")

        print("\nAutomatically selecting test_city")

        data = data.filter(col("city_name") == "test_city").select(
            "timestamp",
            col("temperature").cast("float"),
            col("wind_speed").cast("float"),
            col("precipitation").cast("float"),
            col("cloudiness").cast("float"),
            col("average_docking_station_utilisation").cast("float").alias("avg_util")
        )

    #Begin training
    #-----------------------------------------------------------------------------------------------

    train_data, test_data = vector_assembler(data).randomSplit([0.8, 0.2], seed=42)

    print(f"Training model {args.name}...")

    #Train model
    random_forest=RandomForestRegressor(featuresCol="features",labelCol="util",numTrees=20,maxDepth=5)
    model=random_forest.fit(train_data)

    #Save model to disk
    model.write().overwrite().save(os.path.join("models", args.name))

    print(f"Evaluating model {args.name}...")

    predictions = model.transform(test_data)
    evaluator = RegressionEvaluator(labelCol="util",predictionCol="prediction",metricName="rmse")
    rmse = evaluator.evaluate(predictions)

    print(f"RMSE: {rmse}")

