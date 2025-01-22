from pyspark.ml.regression import RandomForestRegressor
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import unix_timestamp, col, date_trunc
from pyspark.ml.feature import VectorAssembler
import configparser

config = configparser.ConfigParser()
config.read("config.ini")

spark = SparkSession.builder.appName("Training")\
    .config('spark.mongodb.input.uri', f"mongodb://{config['Database']['host']}:{config['Database']['port']}/{config['Database']['db']}.{config['Database']['final_collection']}")\
    .config('spark.mongodb.collection', config['Database']['final_collection'])\
    .config('spark.mongodb.database', config['Database']['db'])\
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")


def vector_assembler(data: DataFrame):
    data = data.withColumn("start_of_day", date_trunc("day", col("timestamp")))
    data = data.withColumn("seconds", unix_timestamp("timestamp") - unix_timestamp("start_of_day"))

    data.show()
   
    columns= ["seconds", "temperature", "wind_speed", "cloudiness", "precipitation"]


    assembler = VectorAssembler(inputCols=columns, outputCol="features")
    data = assembler.transform(data)

    train_data = data.select("features", col("avg_util").alias("util"))

    train_data.show()

    return train_data



if __name__ == "__main__":

    data = spark.read.format("mongodb").load()
    data.show()
    train_data = vector_assembler(data)

    train_data, test_data = train_data.randomSplit([0.8, 0.2], seed=42)

    random_forest=RandomForestRegressor(featuresCol="features",labelCol="util",numTrees=20,maxDepth=5)


    random_forest_model=random_forest.fit(train_data)

    random_forest_model.write().overwrite().save("random_forest_predictor")

    predictions = random_forest_model.transform(test_data)

    evaluator = RegressionEvaluator(labelCol="util",predictionCol="prediction",metricName="rmse")
    mse = evaluator.evaluate(predictions)
    print(f"this is the mse: {mse}")


