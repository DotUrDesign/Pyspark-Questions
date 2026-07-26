from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("UsersEvents").getOrCreate()

users_data = [
    (1, "Jon",    "2020-02-14"),
    (2, "Jane",   "2020-02-14"),
    (3, "Jill",   "2020-02-15"),
    (4, "Josh",   "2020-02-15"),
    (5, "Jean",   "2020-02-16"),
    (6, "Justin", "2020-02-17"),
    (7, "Jeremy", "2020-02-18")
]

users_columns = [
    "user_id",
    "name",
    "join_date"
]

users_df = spark.createDataFrame(users_data, users_columns)

users_df.show()




events_data = [
    (1, "Pay",   "2020-03-01"),
    (2, "Music", "2020-03-02"),
    (2, "P",     "2020-03-12"),
    (3, "Music", "2020-03-15"),
    (4, "Music", "2020-03-15"),
    (1, "P",     "2020-03-16"),
    (3, "P",     "2020-03-22")
]

events_columns = [
    "user_id",
    "type",
    "access_date"
]

events_df = spark.createDataFrame(events_data, events_columns)

events_df.show()


######################### SOLUTION ##############################


from pyspark.sql.functions import *
from pyspark.sql.types import *
import builtins

music_users = events_df.filter(col("type") == 'Music')\
                    .select("user_id")\
                    .distinct()
# music_users.show()

df1 = events_df.alias("e")
df2 = music_users.alias("m")
df3 = users_df.alias("u")

output = df1.join(df2, df1.user_id == df2.user_id, "left")\
            .filter((col("m.user_id").isNotNull()) & (col("e.type") == 'P'))\
            .select(
                "e.user_id",
                "e.access_date"
            )\
            .join(df3, df1.user_id == df3.user_id, "inner")\
            .filter(datediff(col("e.access_date"),col("u.join_date")) <= 30)\
            .select(
                "e.user_id"
            )

output.display()

output_users_cnt = output.count()
music_users_cnt = music_users.count()
ratio = builtins.round(output_users_cnt/music_users_cnt, 2)

results = spark.createDataFrame([
    Row(
        total_users = music_users_cnt,
        prime_users = output_users_cnt,
        ratio = ratio
    )
])

results.show()
