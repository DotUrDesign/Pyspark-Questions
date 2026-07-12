from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("TasksData").getOrCreate()

# Data
tasks_data = [
    ("2019-01-01", "success"),
    ("2019-01-02", "success"),
    ("2019-01-03", "success"),
    ("2019-01-04", "fail"),
    ("2019-01-05", "fail"),
    ("2019-01-06", "success")
]

# Columns
tasks_columns = ["date_value", "state"]

# Create DataFrame
tasks_df = spark.createDataFrame(tasks_data, tasks_columns)

# Convert string to DateType (optional but recommended)
from pyspark.sql.functions import col
from pyspark.sql.types import DateType

tasks_df = tasks_df.withColumn(
    "date_value",
    col("date_value").cast(DateType())
)

# Display
tasks_df.show()
tasks_df.printSchema()


# --------------------------SOLUTION--------------------------


from pyspark.sql.functions import *
from pyspark.sql.types import * 
from pyspark.sql.window import Window

windowSpec = Window.partitionBy("state").orderBy("date_value")

task_numbering_df = tasks_df.withColumn(
                        "rn",
                        row_number().over(windowSpec)   
                    )

date_window_df = task_numbering_df.withColumn(
                        "date_window",
                        date_add(col("date_value"), -col("rn"))
                    )

# date_window_df.show()

output_df = date_window_df.groupBy("date_window")\
                        .agg(
                            min("date_value").alias("start_date"),
                            max("date_value").alias("end_date"),
                            max("state").alias("state")
                        )\
                        .select(
                            "start_date",
                            "end_date",
                            "state"
                        )\
                        .orderBy("start_date")

output_df.show()

