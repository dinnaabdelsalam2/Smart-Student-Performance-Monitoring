
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("StudentSQLAnalysis")
    .master("local[2]")
    .getOrCreate()
)

BASE_DIR = "/content/Smart_Student_Performance"

df = spark.read.csv(
    f"{BASE_DIR}/results/cleaned_students",
    header=True,
    inferSchema=True
)

df.createOrReplaceTempView("students")

risk_analysis = spark.sql("""
    SELECT risk_level, COUNT(*) AS total_students
    FROM students
    GROUP BY risk_level
""")

risk_analysis.show()

risk_analysis.write.mode("overwrite").csv(
    f"{BASE_DIR}/results/integrated/risk_analysis",
    header=True
)

print("Spark SQL task completed successfully!")

spark.stop()
