from pyspark.sql import SparkSession
from pyspark.sql.functions import col
from pyspark.sql.types import DateType

spark = SparkSession.builder.appName("Spendings").getOrCreate()

# Data
spendings_data = [
    (1, "2019-07-01", "mobile", 100),
    (1, "2019-07-01", "desktop", 100),
    (2, "2019-07-01", "mobile", 100),
    (2, "2019-07-02", "mobile", 100),
    (3, "2019-07-01", "desktop", 100),
    (3, "2019-07-02", "desktop", 100)
]

# Columns
spendings_columns = [
    "user_id",
    "spend_date",
    "platform",
    "amount"
]

# Create DataFrame
spendings = spark.createDataFrame(spendings_data, spendings_columns)

# Convert spend_date to DateType
spendings = spendings.withColumn(
    "spend_date",
    col("spend_date").cast(DateType())
)

# Display
spendings.show()
spendings.printSchema()


# ---------------------------SOLUTION--------------------------


from pyspark.sql.functions import *
from pyspark.sql.types import *

df1 = spark.range(1).select(lit("mobile").alias("platform"))
df2 = spark.range(1).select(lit("desktop").alias("platform"))
df3 = spark.range(1).select(lit("both").alias("platform"))

platforms_df = df1.union(df2).union(df3)

spends_df = spendings.groupBy("user_id","spend_date","platform")\
                    .agg(sum("amount").alias("amount"))

both_users = spends_df.groupBy("spend_date","user_id")\
                    .agg(
                        count("*").alias("cnt"),
                        sum("amount").alias("amount")
                    )\
                    .filter(col("cnt") > 1)\
                    .select(
                        "spend_date",
                        lit("both").alias("platform"),
                        "user_id",
                        "amount"
                    )
                    
# both_users.show()

single_platform_users = spends_df.alias("s").join(both_users.alias("bu"), 
                                                (col("s.user_id") == col("bu.user_id")) & (col("s.spend_date") == col("bu.spend_date")), "left")\
                        .filter(col("bu.user_id").isNull())\
                        .select(
                            "s.user_id",
                            "s.spend_date",
                            "s.platform",
                            "s.amount"
                        )\
                        .groupBy("spend_date","platform")\
                        .agg(
                            count("*").alias("total_users"),
                            sum("amount").alias("total_amount")
                        )

multiple_platform_users = both_users.groupBy("spend_date","platform")\
                                .agg(
                                    count("*").alias("total_users"),
                                    sum("amount").alias("total_amount")
                                )

output_df = single_platform_users.union(multiple_platform_users)
dates_df = spendings.select("spend_date").distinct()
all_combinations = dates_df.crossJoin(platforms_df)
output_df = all_combinations.alias("c").join(output_df.alias("o"), 
                                             (col("c.spend_date") == col("o.spend_date")) & (col("c.platform") == col("o.platform")), "left")\
                                        .select(
                                            "c.spend_date",
                                            "c.platform",
                                            coalesce(col("o.total_users"), lit(0)).alias("total_users"),
                                            coalesce(col("o.total_amount"), lit(0)).alias("total_amount")
                                        )\
                                        .orderBy("spend_date", col("platform").desc())

output_df.show()

