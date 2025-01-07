from pyspark.ml.regression import RandomForestRegressor
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import unix_timestamp, hour, minute, second, date_format, col
from pyspark.ml.feature import VectorAssembler


spark = SparkSession.builder.appName("Training")\
    .config('spark.mongodb.input.uri', 'mongodb://localhost:27017/newDatabase.collectionName')\
    .config('spark.mongodb.collection', 'collectionName')\
    .config('spark.mongodb.database', 'newDatabase')\
    .getOrCreate()



def vector_assembler(data: DataFrame):
    data = data.withColumn("seconds", unix_timestamp(data["timestamp"]) - unix_timestamp(date_format(data["timestamp"], "yyyy-MM-dd")))
   
    columns= ["seconds", "temperature", "wind_speed", "precipitation"]

    assembler = VectorAssembler(inputCols=columns, outputCol="features")
    data = assembler.transform(data)

    train_data = data.select("features", col("average_docking_station_utilisation").alias("util"))

    return train_data



if __name__ == "__main__":

    data = spark.read.format("mongo").load()
    train_data = vector_assembler(data)

    train_data, test_data = train_data.randomSplit([0.8, 0.2], seed=42)

    random_forest=RandomForestRegressor(featuresCol="features",labelCol="util",numTrees=20,maxDepth=5)


    random_forest_model=random_forest.fit(train_data)

    random_forest_model.write().overwrite().save("random_forest_predictor")

    predictions = random_forest_model.transform(test_data)

    evaluator = RegressionEvaluator(labelCol="util",predictionCol="prediction",metricName="rmse")
    mse = evaluator.evaluate(predictions)


