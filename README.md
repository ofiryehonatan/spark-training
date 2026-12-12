# Spark Training 5 – Ofir Yehonatan

Spark (PySpark) exercises on an AWS EMR cluster.
Input: three Project Gutenberg books (`5000-0.txt`, `2600-0.txt`, `1399-0.txt`), first from HDFS and then from S3.

## Files

| Exercise | Code | Screenshot |
|---|---|---|
| 1 | [ex1.py](ex1.py) | [OfirSparksExercise.png](OfirSparksExercise.png) |
| 2 | [ex2.py](ex2.py) | [ex2_output.png](ex2_output.png) |
| 3 | [ex3.py](ex3.py) | [ex3_dag.png](ex3_dag.png) |
| 4 | [ex4.py](ex4.py) | [ex4_output.png](ex4_output.png) |
| 5 | [count_words_in_line.py](count_words_in_line.py) | [ex5_output.png](ex5_output.png) |

---

## Exercise 1 – 5 tasks in the second stage

The original job had 2 stages with 3 tasks each (one task per input file).
To get 5 tasks in the second stage, I set the number of partitions after the shuffle to 5:

```python
.reduceByKey(lambda a, b: a + b, 5)
```

This keeps 2 stages. Using `repartition(5)` would add another shuffle and another stage.

### Q1 – Code

```python
import sys
from pyspark import SparkContext, SparkConf

if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("Usage: wordcount <input_folder>", file=sys.stderr)
        sys.exit(-1)

    conf = SparkConf().setAppName("ex1-word-count-5-tasks")
    sc = SparkContext(conf=conf)

    text_file = sc.textFile("hdfs://" + sys.argv[1])
    # numPartitions=5 -> the stage after the shuffle (stage 2) runs 5 tasks
    counts = text_file.flatMap(lambda line: line.split(" ")) \
        .map(lambda word: (word, 1)) \
        .reduceByKey(lambda a, b: a + b, 5) \
        .filter(lambda x: len(x[0]) > 5)

    print("Partitions in second stage:", counts.getNumPartitions())

    lst = counts.takeOrdered(40, key=lambda x: -x[1])
    print("------------------------------------------")
    print(*lst, sep="\n")
    print("------------------------------------------")
```

Run: `spark-submit ex1.py /user/hadoop/gutenberg/`

### Q2 – Spark History

Stage 0 has 3 tasks and Stage 1 now has 5 tasks:

![Exercise 1 - stages](OfirSparksExercise.png)

---

## Exercise 2 – Distinct words + cache

- **a.** At the end, the program prints the number of all distinct words, not only words longer than 5 letters.
- **b.** `cache()` is added to the `words` RDD. It is the last RDD shared by the two actions (`takeOrdered` and `count`), so caching it means Spark does not read the files from disk again for the second action. Caching `counts` would not help, because it is already filtered to words longer than 5 letters.

Empty strings created by `split(" ")` (double spaces or empty lines) are filtered out, since they are not real words.

### Q1 – Code

```python
import sys
from pyspark import SparkContext, SparkConf

if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("Usage: wordcount <input_folder>", file=sys.stderr)
        sys.exit(-1)

    conf = SparkConf().setAppName("ex2-distinct-words-cache")
    sc = SparkContext(conf=conf)

    text_file = sc.textFile("hdfs://" + sys.argv[1])

    # words is used by two actions (takeOrdered + count),
    # so we cache it to avoid reading the files from disk again
    words = text_file.flatMap(lambda line: line.split(" ")) \
        .filter(lambda w: w != "") \
        .cache()

    counts = words.map(lambda word: (word, 1)) \
        .reduceByKey(lambda a, b: a + b) \
        .filter(lambda x: len(x[0]) > 5)

    lst = counts.takeOrdered(40, key=lambda x: -x[1])
    print("------------------------------------------")
    print(*lst, sep="\n")
    print("------------------------------------------")

    distinct_count = words.distinct().count()
    print("Total distinct words found:", distinct_count)
    print("------------------------------------------")
```

Run: `spark-submit ex2.py /user/hadoop/gutenberg/`

### Q2 – Output

Total distinct words found: **77,639**

![Exercise 2 - output](ex2_output.png)

---

## Exercise 3 – Reading from S3

I created the S3 bucket `ofir-2390-3712-2456` and uploaded the three books to it.
The program now reads with the `s3a://` protocol instead of `hdfs://`:

```python
text_file = sc.textFile("s3a://" + sys.argv[1])
```

The bucket name is passed as a parameter, with no slash before it:

```bash
spark-submit ex3.py ofir-2390-3712-2456/
```

### Code

```python
import sys
from pyspark import SparkContext, SparkConf

if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("Usage: wordcount <bucket_name>", file=sys.stderr)
        sys.exit(-1)

    conf = SparkConf().setAppName("ex3-word-count-s3")
    sc = SparkContext(conf=conf)

    # read the input files from S3 instead of HDFS
    text_file = sc.textFile("s3a://" + sys.argv[1])
    counts = text_file.flatMap(lambda line: line.split(" ")) \
        .map(lambda word: (word, 1)) \
        .reduceByKey(lambda a, b: a + b) \
        .filter(lambda x: len(x[0]) > 5)

    lst = counts.takeOrdered(40, key=lambda x: -x[1])
    print("------------------------------------------")
    print(*lst, sep="\n")
    print("------------------------------------------")
```

### Q1 – DAG of the first stage

The `textFile` step of Stage 0 reads the files from `s3a://ofir-2390-3712-2456/`:

![Exercise 3 - DAG](ex3_dag.png)

---

## Exercise 4 – Longest word

The longest word is found with Spark's `reduce()`:

1. A comma or dot at the end of a word is removed before counting (`rstrip(".,")`), so commas and dots are not counted as letters.
2. Words that end with a comma or dot are cleaned, not filtered out, so they can still be the longest.
3. Only words made of letters only are kept (`^[A-Za-z]+$`), so words with `-`, `:` or other characters are not valid.

`reduce()` compares two words at a time and keeps the longer one. For ties it keeps the alphabetically first one, so the result is the same on every run.

### Q1 – Code

```python
import sys
import re
from pyspark import SparkContext, SparkConf

ALPHA = re.compile(r"^[A-Za-z]+$")

def longer(a, b):
    # keep the word with more letters (ties -> alphabetical order, for a stable result)
    if len(a) != len(b):
        return a if len(a) > len(b) else b
    return min(a, b)

if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("Usage: longest_word <bucket_name>", file=sys.stderr)
        sys.exit(-1)

    conf = SparkConf().setAppName("ex4-longest-word")
    sc = SparkContext(conf=conf)

    text_file = sc.textFile("s3a://" + sys.argv[1])

    longest = text_file.flatMap(lambda line: line.split()) \
        .map(lambda w: w.rstrip(".,")) \
        .filter(lambda w: ALPHA.match(w) is not None) \
        .reduce(longer)

    print("------------------------------------------")
    print("Longest word:", longest)
    print("Number of letters:", len(longest))
    print("------------------------------------------")
```

Run: `spark-submit ex4.py ofir-2390-3712-2456/`

### Q2 – Output

Longest word: **straightforwardness** (19 letters)

![Exercise 4 - output](ex4_output.png)

---

## Exercise 5 – count_words_in_line

A new program that finds the line, across all books, with the biggest number of words.
Each line is mapped to a pair `(number_of_words, line)`, and `reduce()` keeps the pair with the most words.
`split()` with no argument is used, so repeated spaces are not counted as words.

### Q1 – Code

```python
import sys
from pyspark import SparkContext, SparkConf

def more_words(a, b):
    # a and b are (number_of_words, line) - keep the line with more words
    return a if a[0] >= b[0] else b

if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("Usage: count_words_in_line <bucket_name>", file=sys.stderr)
        sys.exit(-1)

    conf = SparkConf().setAppName("count_words_in_line")
    sc = SparkContext(conf=conf)

    lines = sc.textFile("s3a://" + sys.argv[1])

    # split() splits on any whitespace and ignores empty strings
    best = lines.map(lambda line: (len(line.split()), line)) \
        .reduce(more_words)

    print("------------------------------------------")
    print("Max number of words in a line:", best[0])
    print("The line:", best[1])
    print("------------------------------------------")
```

Run: `spark-submit count_words_in_line.py ofir-2390-3712-2456/`

### Q2 – Output

The line with the most words has **51 words**:

![Exercise 5 - output](ex5_output.png)
