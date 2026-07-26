from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("OrdersProducts").getOrCreate()

orders_data = [
    (1, 1, 1),
    (1, 1, 2),
    (1, 1, 3),
    (2, 2, 1),
    (2, 2, 2),
    (2, 2, 4),
    (3, 1, 5)
]

orders_columns = [
    "order_id",
    "customer_id",
    "product_id"
]

orders_df = spark.createDataFrame(orders_data, orders_columns)

orders_df.show()



products_data = [
    (1, "A"),
    (2, "B"),
    (3, "C"),
    (4, "D"),
    (5, "E")
]

products_columns = [
    "id",
    "name"
]

products_df = spark.createDataFrame(products_data, products_columns)

products_df.show()


######################## SOLUTION ##############################

from pyspark.sql.functions import *
from pyspark.sql.types import *

df1 = orders_df.alias("o")
df2 = products_df.alias("p")

products = df1.join(df2, df1.product_id == df2.id, "inner")\
            .select(
                "o.order_id",
                "p.name"
            )

# products.display()

df3 = products.alias("p1")
df4 = products.alias("p2")
results = df3.join(df4, ((df3.order_id == df4.order_id) & (df3.name < df4.name)), "inner")\
            .select(
                concat(col("p1.name"), lit(" "), col("p2.name")).alias("pair")
            )\
            .groupBy("pair")\
            .agg(
                count("*").alias("purchase_freq")
            )\
            .orderBy("pair")

results.display()
