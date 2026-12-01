"""
spark-submit \
    --master 'local[*]' \
    --driver-memory 4g \
    query6a.py
"""
from pyspark.sql import functions as F
from pyspark.sql import SparkSession
import time
import os

spark = (
    SparkSession.builder
    .appName("Query6a_NearestBy")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

glove_path = "file:///tmp/ergasia_spark/parquet/glove_100d.parquet"


#glove_path = (
#    "file://" + os.path.expanduser(
#        "~/ergasia_spark/test_data/glove_100d_6a.parquet"
#    )
#)

glove = spark.read.parquet(glove_path)

# --------------------------------------------------
# 2. QUERY WORDS
# --------------------------------------------------

words = ["pizza", "sushi", "coffee", "vegan", "museum"]

queries = (
    glove
    .filter(F.col("word").isin(words))
    .select(
        F.col("word").alias("query_word"),
        F.col("vec").alias("query_vec")
    )
)

# --------------------------------------------------
# 3. CANDIDATE WORDS
# --------------------------------------------------

candidates = (
    glove
    .select(
        F.col("word").alias("neighbor"),
        F.col("vec").alias("neighbor_vec")
    )
)

# --------------------------------------------------
# 4. COSINE SIMILARITY
# --------------------------------------------------

similarity = F.call_function(
    "vector_cosine_similarity",
    F.col("query_vec"),
    F.col("neighbor_vec")
)

# --------------------------------------------------
# 5. NEAREST BY
# --------------------------------------------------

nearest = queries.nearestByJoin(
    candidates,
    similarity,
    11,
    "exact",
    "similarity"
)

# --------------------------------------------------
# 6. REMOVE THE WORD ITSELF
# --------------------------------------------------

result = (
    nearest
    .withColumn(
        "similarity",
        F.call_function(
            "vector_cosine_similarity",
            F.col("query_vec"),
            F.col("neighbor_vec")
        )
    )
    .filter(F.col("query_word") != F.col("neighbor"))
    .select(
        F.col("query_word").alias("word"),
        F.col("neighbor"),
        F.col("similarity")
    )
    .orderBy(
    F.when(F.col("word") == "pizza", 1)
     .when(F.col("word") == "sushi", 2)
     .when(F.col("word") == "coffee", 3)
     .when(F.col("word") == "vegan", 4)
     .when(F.col("word") == "museum", 5),
    F.desc("similarity")
)
)

result.explain(mode="formatted")

# ==================================================
# 7. EXECUTION TIME MEASUREMENT
# ==================================================

start = time.perf_counter()

rows = result.collect()

end = time.perf_counter()

elapsed = end - start


# ==================================================
# 8. DISPLAY RESULTS AS TABLE
# ==================================================

print("\nQUERY 6a RESULTS - NEAREST BY\n")

headers = [
    "word",
    "rank",
    "neighbor",
    "similarity"
]

print(
    f"{headers[0]:<15}"
    f"{headers[1]:>6}"
    f"     {headers[2]:<25}"
    f"{headers[3]:>12}"
)

print("-" * 70)

# Αρίθμηση γειτόνων ανά λέξη
previous_word = None
rank = 0

for row in rows:

    if row.word != previous_word:
        previous_word = row.word
        rank = 1
    else:
        rank += 1

    print(
        f"{row.word:<15}"
        f"{rank:>6}"
        f"     {row.neighbor:<25}"
        f"{row.similarity:>12}"
)

print("-" * 70)

print(f"Number of result rows: {len(rows)}")
print(f"Execution time: {elapsed:.3f} seconds")


# ==================================================
# 9. STOP SPARK
# ==================================================
time.sleep(30)
spark.stop()
