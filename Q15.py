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


######################### SOLUTION ##############################


from pyspark.sql.functions import * 
from pyspark.sql.types import * 
from pyspark.sql.window import Window

df = orders_df.withColumn("year", year("order_date"))\
            .withColumn("month", month("order_date"))\
            .filter(col("year") == '2020')

windowFunc = Window.partitionBy("cust_id").orderBy("month")

output = df.withColumn(
                "next_month",
                lead("month", 1).over(windowFunc)
            )\
            .withColumn(
                "diff",
                col("next_month")-col("month")
            )\
            .filter(col("diff") == 1)\
            .groupBy(col("next_month").alias("month"))\
            .agg(count("*").alias("customers_retained"))

months_df = df.select("month").distinct()

df1 = months_df.alias("m")
df2 = output.alias("o")
results = df1.join(df2, df1.month == df2.month, "left")\
            .select(
                col("m.month"),
                coalesce(col("o.customers_retained"), lit(0)).alias("customers_retained")
            )

display(results)