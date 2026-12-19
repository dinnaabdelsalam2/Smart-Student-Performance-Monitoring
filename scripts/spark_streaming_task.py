
import json
import os
import uuid
from pyspark.sql import SparkSession
from pyspark.ml import PipelineModel
from pyspark.ml.feature import IndexToString
from pyspark.sql.functions import current_timestamp

spark = (
    SparkSession.builder
    .appName("StudentStreamingIntegration")
    .master("local[2]")
    .getOrCreate()
)

BASE_DIR = "/content/Smart_Student_Performance"

STREAM_DIR = f"{BASE_DIR}/data/streaming"
OUTPUT_DIR = f"{BASE_DIR}/results/integrated/streaming"

run_id = uuid.uuid4().hex

CHECKPOINT_DIR = (
    f"{BASE_DIR}/checkpoints/integrated/{run_id}"
)

model = PipelineModel.load(
    f"{BASE_DIR}/models/random_forest_pipeline"
)

with open(f"{BASE_DIR}/models/risk_label_mapping.json") as f:
    mapping = json.load(f)

labels = [mapping[str(i)] for i in range(len(mapping))]

schema = spark.read.json(STREAM_DIR).schema

stream_df = (
    spark.readStream
    .schema(schema)
    .option("maxFilesPerTrigger", 1)
    .json(STREAM_DIR)
)

predictions = model.transform(stream_df)

converter = IndexToString(
    inputCol="prediction",
    outputCol="predicted_risk",
    labels=labels
)

results = converter.transform(predictions).select(
    "school",
    "age",
    "studytime",
    "absences",
    "prediction",
    "predicted_risk"
).withColumn("prediction_time", current_timestamp())

query = (
    results.writeStream
    .format("parquet")
    .outputMode("append")
    .option("checkpointLocation", CHECKPOINT_DIR)
    .trigger(availableNow=True)
    .start(f"{OUTPUT_DIR}/{run_id}")
)

query.awaitTermination()

saved = spark.read.parquet(f"{OUTPUT_DIR}/{run_id}")

saved.show(10)

print("Total Predictions:", saved.count())
print("Streaming task completed successfully!")

spark.stop()
