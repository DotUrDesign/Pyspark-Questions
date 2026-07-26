from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("ProductSales").getOrCreate()

data = [
    (1, "2019-01-25", "2019-02-28", 100),
    (2, "2018-12-01", "2020-01-01", 10),
    (3, "2019-12-01", "2020-01-31", 1)
]

columns = [
    "product_id",
    "period_start",
    "period_end",
    "average_daily_sales"
]

df = spark.createDataFrame(data, columns)

df.show(truncate=False)


################ SOLUTION ##############################

from pyspark.sql.functions import *
from pyspark.sql.types import *

results = df.withColumn(
                "year",
                explode(sequence(year("period_start"), year("period_end")))
            )\
            .withColumn(
                "start_date",
                greatest(
                    col("period_start"),
                    to_date(concat(col("year"), lit("-01-01")))
                )
            )\
            .withColumn(
                "end_date",
                least(
                    col("period_end"),
                    to_date(concat(col("year"), lit("-12-31")))
                )
            )\
            .withColumn(
                "days",
                datediff("end_date", "start_date") + 1
            )\
            .withColumn(
                "total_amount",
                col("days") * col("average_daily_sales")
            )\
            .select(
                "product_id",
                col("year").alias("report_year"),
                "total_amount"
            )\

display(results)