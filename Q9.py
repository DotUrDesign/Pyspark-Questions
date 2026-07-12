from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("LeetCodeData").getOrCreate()

# -------------------------
# Orders DataFrame
# -------------------------
orders_data = [
    (1, "2019-08-01", 1, 1, 2),
    (2, "2019-08-02", 2, 1, 3),
    (3, "2019-08-03", 3, 2, 3),
    (4, "2019-08-04", 1, 4, 2),
    (5, "2019-08-04", 1, 3, 4),
    (6, "2019-08-05", 2, 2, 4)
]

orders_columns = [
    "order_id",
    "order_date",
    "item_id",
    "buyer_id",
    "seller_id"
]

orders_df = spark.createDataFrame(orders_data, orders_columns)

# -------------------------
# Users DataFrame
# -------------------------
users_data = [
    (1, "2019-01-01", "Lenovo"),
    (2, "2019-02-09", "Samsung"),
    (3, "2019-01-19", "LG"),
    (4, "2019-05-21", "HP")
]

users_columns = [
    "user_id",
    "join_date",
    "favorite_brand"
]

users_df = spark.createDataFrame(users_data, users_columns)

# -------------------------
# Items DataFrame
# -------------------------
items_data = [
    (1, "Samsung"),
    (2, "Lenovo"),
    (3, "LG"),
    (4, "HP")
]

items_columns = [
    "item_id",
    "item_brand"
]

items_df = spark.createDataFrame(items_data, items_columns)

# -------------------------
# Display DataFrames
# -------------------------
orders_df.display()
users_df.display()
items_df.display()



# ---------------------- SOLUTION ------------------------------

from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.sql.window import Window

windowSpec = Window.partitionBy("seller_id").orderBy(col("order_date").asc())

filtered_orders = orders_df.withColumn(
                        "rn",
                        row_number().over(windowSpec)
                    )\
                    .filter(col("rn") == 2)\
                    .select(
                        "item_id",
                        "seller_id"
                    )

# filtered_orders.display()

df1 = users_df.alias("u")
df2 = filtered_orders.alias("fo")
df3 = items_df.alias("i")
user_order_df = df1.join(df2, df1.user_id == df2.seller_id, "left")\
                    .join(df3, df2.item_id == df3.item_id, "left")\
                    .select(
                        "u.user_id",
                        "u.favorite_brand",
                        coalesce(col("i.item_brand"), lit("No brand")).alias("item_brand")
                    )

# user_order_df.display()

output_df = user_order_df.withColumn(
                        "item_fav_brand",
                        when(col("favorite_brand") == col("item_brand"), "Yes")\
                            .otherwise("No")
                    )

output_df.show()

