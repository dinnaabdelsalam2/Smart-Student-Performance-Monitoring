
import json
from pyspark.sql import SparkSession
from pyspark.ml import PipelineModel
from pyspark.ml.feature import IndexToString

spark = (
    SparkSession.builder
    .appName("StudentMLPrediction")
    .master("local[2]")
    .getOrCreate()
)

BASE_DIR = "/content/Smart_Student_Performance"

df = spark.read.csv(
    f"{BASE_DIR}/results/cleaned_students",
    header=True,
    inferSchema=True
)

model = PipelineModel.load(
    f"{BASE_DIR}/models/random_forest_pipeline"
)

with open(f"{BASE_DIR}/models/risk_label_mapping.json") as f:
    mapping = json.load(f)

labels = [mapping[str(i)] for i in range(len(mapping))]

predictions = model.transform(
    df.drop("risk_level", "label", "G3")
)

converter = IndexToString(
    inputCol="prediction",
    outputCol="predicted_risk",
    labels=labels
)

predictions = converter.transform(predictions)

results = predictions.select(
    "student_id",
    "prediction",
    "predicted_risk"
)

results.show(10)

results.write.mode("overwrite").csv(
    f"{BASE_DIR}/results/integrated/ml_predictions",
    header=True
)

print("Machine Learning task completed successfully!")

spark.stop()
