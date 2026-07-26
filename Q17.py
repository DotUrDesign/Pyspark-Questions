from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("UserActivities").getOrCreate()

data = [
    ("Alice", "Travel",  "2020-02-12", "2020-02-20"),
    ("Alice", "Dancing", "2020-02-21", "2020-02-23"),
    ("Alice", "Travel",  "2020-02-24", "2020-02-28"),
    ("Bob",   "Travel",  "2020-02-11", "2020-02-18")
]

columns = [
    "username",
    "activity",
    "startDate",
    "endDate"
]

df = spark.createDataFrame(data, columns)

df.show(truncate=False)


################# SOLUTION ##############################


from pyspark.sql.functions import *
from pyspark.sql.types import * 
from pyspark.sql.window import Window

windowRn = Window.partitionBy("username").orderBy(col("startDate").desc())
windowCnt = Window.partitionBy("username")
res = df.withColumn("rn", row_number().over(windowRn))\
        .withColumn("count", count("*").over(windowCnt))\
        .filter((col("rn") == 2) | (col("count") == 1))\
        .select(
            "username", "activity", "startDate", "endDate"
        )

display(res)

