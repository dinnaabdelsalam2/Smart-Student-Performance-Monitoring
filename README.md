
# Smart Student Performance Monitoring

## Project Overview
A Big Data project for monitoring student performance
and predicting academic risk levels.

## Dataset
UCI Student Performance Dataset.
- Total students: 395
- Risk levels: High, Medium, Low

## Technologies
- Python
- Apache Spark
- Spark SQL
- Spark MLlib
- Structured Streaming
- Apache Airflow
- Google Colab
- GitHub

## Project Components

### Task 1: Data Processing and Spark SQL
Data cleaning and student performance analysis.

### Task 2: Machine Learning
Random Forest model for student risk prediction.

### Task 3: Structured Streaming
Simulated incoming student data and risk prediction.

### Task 4: Apache Airflow
Workflow validation and execution monitoring.

### Task 5: Project Integration
Automated execution of Spark SQL, Machine Learning
and Structured Streaming through Apache Airflow.

## Pipeline Architecture

Cleaned Student Data
    -> Spark SQL Analysis
    -> Random Forest Predictions
    -> Structured Streaming
    -> Integrated Results

## Execution Results
- Airflow DAG: Success
- Streaming predictions: 15
- Exit code: 0

## Execution Instructions
Restore the project files in Google Colab.
Install Java, PySpark and Apache Airflow.
Place the DAG files in the Airflow dags directory.
Run the integrated_student_pipeline DAG.

## Limitations
The integrated pipeline uses previously cleaned data
and a trained model. Streaming uses simulated data.

## Conclusion
The project successfully integrates Big Data
processing, machine learning, streaming analytics,
and workflow orchestration.
