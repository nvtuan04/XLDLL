from pyspark.sql import SparkSession
from pyspark import SparkContext
import re

spark = SparkSession.builder \
    .appName("WordCount_InvertedIndex") \
    .getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

input_dir = "D:/XLDLL/data"
sc = spark.sparkContext
files = sc.wholeTextFiles(input_dir + "/*.txt")

# ==================== WORD COUNT (RDD) ====================
print("\n===== WORD COUNT (RDD) - Top 20 từ phổ biến =====")
word_counts_rdd = files \
    .flatMap(lambda x: re.sub(r"[^a-zA-Z0-9\s]", "", x[1].lower()).split()) \
    .filter(lambda w: w.strip() != "") \
    .map(lambda w: (w, 1)) \
    .reduceByKey(lambda a, b: a + b) \
    .sortBy(lambda x: x[1], ascending=False)

for word, count in word_counts_rdd.take(20):
    print(f"{word}: {count}")

# ==================== INVERTED INDEX (RDD) ====================
print("\n===== INVERTED INDEX (RDD) - 10 từ đầu =====")
inverted_index_rdd = files \
    .flatMap(lambda x: [
        (word, x[0].split("/")[-1])
        for word in re.sub(r"[^a-zA-Z0-9\s]", "", x[1].lower()).split()
        if word.strip()
    ]) \
    .groupByKey() \
    .mapValues(lambda docs: sorted(set(docs)))

for word, docs in sorted(inverted_index_rdd.collect())[:10]:
    print(f"{word}: {list(docs)}")

# ==================== SPARK SQL ====================
rows = files.flatMap(lambda x: [
    (word, x[0].split("/")[-1])
    for word in re.sub(r"[^a-zA-Z0-9\s]", "", x[1].lower()).split()
    if word.strip()
])
df = spark.createDataFrame(rows, ["word", "filename"])
df.createOrReplaceTempView("words")

print("\n===== WORD COUNT (Spark SQL) - Top 20 =====")
spark.sql("""
    SELECT word, COUNT(*) AS total
    FROM words
    GROUP BY word
    ORDER BY total DESC
    LIMIT 20
""").show(truncate=False)

print("\n===== INVERTED INDEX (Spark SQL) - 10 từ đầu =====")
spark.sql("""
    SELECT word, sort_array(collect_set(filename)) AS doc_list
    FROM words
    GROUP BY word
    ORDER BY word
    LIMIT 10
""").show(truncate=False)

print("\n===== TÌM KIẾM TỪ KHÓA =====")
spark.sql("""
    SELECT word,
           COUNT(*) AS total,
           sort_array(collect_set(filename)) AS doc_list
    FROM words
    WHERE word IN ('holmes', 'alice', 'monster', 'love', 'death')
    GROUP BY word
    ORDER BY total DESC
""").show(truncate=False)

spark.stop()