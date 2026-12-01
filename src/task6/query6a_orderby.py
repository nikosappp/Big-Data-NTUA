# ==================================================
# QUERY 6a - ALTERNATIVE IMPLEMENTATION
# ORDER BY ... LIMIT WITHOUT NEAREST BY
# ==================================================

"""
spark-submit \
    --master 'local[*]' \
    --driver-memory 4g \
    query6a_orderby.py
"""

from pyspark.sql import functions as F
from pyspark.sql import SparkSession
import time
import os

# ==================================================
# 1. SPARK SESSION
# ==================================================

spark = (
    SparkSession.builder
    .appName("Query6a_OrderByLimit")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

# ==================================================
# 2. READ GLOVE DATASET
# ==================================================

glove_path = "file:///tmp/ergasia_spark/parquet/glove_100d.parquet"
#glove_path = (
#    "file://" + os.path.expanduser(
#        "~/ergasia_spark/test_data/glove_100d_6a.parquet"
#    )
#)


glove = spark.read.parquet(glove_path)

# 1. Query word: coffee
coffee_query = (
    glove
    .filter(F.col("word") == "coffee")
    .select(
        F.col("word").alias("query_word"),
        F.col("vec").alias("query_vec")
    )
)

# 2. Candidate words
coffee_candidates = (
    glove
    .select(
        F.col("word").alias("neighbor"),
        F.col("vec").alias("neighbor_vec")
    )
)

# 3. Calculate cosine similarity for every candidate
coffee_similarity = F.call_function(
    "vector_cosine_similarity",
    F.col("query_vec"),
    F.col("neighbor_vec")
)

# 4. ORDER BY ... LIMIT (without NEAREST BY)
coffee_result = (
    coffee_query
    .crossJoin(coffee_candidates)
    .withColumn("similarity", coffee_similarity)
    .filter(F.col("query_word") != F.col("neighbor"))
    .select(
        F.col("query_word").alias("word"),
        F.col("neighbor"),
        F.col("similarity")
    )
    .orderBy(
        F.desc("similarity"),
        F.asc("neighbor")
    )
    .limit(10)
)

coffee_result.explain(mode="formatted")

# ==================================================
# 5. EXECUTION TIME MEASUREMENT
# ==================================================

start = time.perf_counter()

coffee_rows = coffee_result.collect()

end = time.perf_counter()

coffee_elapsed = end - start

# ==================================================
# 6. DISPLAY RESULTS
# ==================================================

print("\nQUERY 6a - COFFEE (ORDER BY ... LIMIT)\n")

print(
    f"{'word':<15}"
    f"{'rank':>10}"
    f"  {'neighbor':<25}"
    f"{'similarity':>15}"
)

print("-" * 70)

for rank, row in enumerate(coffee_rows, start=1):
    print(
        f"{row.word:<15}"
        f"{rank:>10}"
        f"  {row.neighbor:<25}"
        f"{row.similarity:>15}"
    )

print("-" * 70)

print(f"Number of result rows: {len(coffee_rows)}")
print(f"Execution time: {coffee_elapsed:.3f} seconds")

time.sleep(30)
spark.stop()