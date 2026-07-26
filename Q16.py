from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("Orders").getOrCreate()

orders_data = [
    (1, 1, "2020-01-15", 150),
    (2, 1, "2020-02-10", 150),
    (3, 2, "2020-01-16", 150),
    (4, 2, "2020-02-25", 150),
    (5, 3, "2020-01-10", 150),
    (6, 3, "2020-02-20", 150),
    (7, 4, "2020-01-20", 150),
    (8, 5, "2020-02-20", 150)
]

columns = [
    "order_id",
    "cust_id",
    "order_date",
    "amount"
]

orders_df = spark.createDataFrame(orders_data, columns)

orders_df.show()



########################## SOLUTION ##############################


from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.sql.window import Window

df = orders_df.withColumn("year", year("order_date"))\
            .withColumn("month", month("order_date"))\
            .filter(col("year") == 2020)

months_df = df.select("month").distinct()

windowFunc = Window.partitionBy("cust_id").orderBy("month")
output = df.withColumn("next_month", lead("month",1).over(windowFunc))\
            .withColumn("diff", col("next_month")-col("month"))\
            .filter((col("diff") != 1) | (col("next_month").isNull()))\
            .groupBy(col("month"))\
            .agg(count("*").alias("cnt"))

m = months_df.alias("m")
o = output.alias("o")
results = m.join(o, m.month == o.month, "left")\
            .select(
                col("m.month"),
                col("o.cnt").alias("customer_chunk")
            )

display(results)