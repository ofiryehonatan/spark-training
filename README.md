# Spark Training – Ofir Yehonatan

PySpark exercises on an **AWS EMR** cluster (Spark 3.5).
Input: three Project Gutenberg books (`5000-0.txt`, `2600-0.txt`, `1399-0.txt`), read first from **HDFS** and then from **S3**.

## Exercises

| # | Task | Code | Screenshot |
|---|------|------|------------|
| 1 | Set the second stage to 5 tasks | [Ex1](Ex1) | [Ex1q2.png](Ex1q2.png) |
| 2 | Count distinct words + `cache()` | [Ex2](Ex2) | [Ex2q2.png](Ex2q2.png) |
| 3 | Read the input from S3 (`s3a://`) | – | [Ex3q1.png](Ex3q1.png) |
| 4 | Longest word with `reduce()` | [Ex4](Ex4) | [Ex4q2.png](Ex4q2.png) |
| 5 | Line with the most words (`count_words_in_line`) | [Ex5q1](Ex5q1) | [Ex5q2.png](Ex5q2.png) |

## Results

| # | Result |
|---|--------|
| 1 | Stage 1 runs **5/5** tasks (`reduceByKey(..., 5)`) |
| 2 | **77,639** distinct words |
| 3 | DAG of stage 0 reads from `s3a://ofir-2390-3712-2456/` |
| 4 | **straightforwardness** (19 letters) |
| 5 | The longest line has **51 words** |

## How to run

```bash
# HDFS input (exercises 1-2)
hadoop fs -mkdir /user/hadoop/gutenberg
hadoop fs -copyFromLocal 5000-0.txt 1399-0.txt 2600-0.txt /user/hadoop/gutenberg
spark-submit ex1.py /user/hadoop/gutenberg/

# S3 input (exercises 3-5) - no slash before the bucket name
spark-submit ex4.py ofir-2390-3712-2456/
spark-submit count_words_in_line.py ofir-2390-3712-2456/
```

## Notes

- **Ex1:** `reduceByKey` with `numPartitions=5` sets the partitions after the shuffle without an extra `repartition` shuffle.
- **Ex2:** `cache()` is on the `words` RDD, which is used by two actions (`takeOrdered` and `distinct().count()`), so the files are read from disk only once.
- **Ex4:** A trailing comma or dot is removed before counting, and only words made of letters are kept.
