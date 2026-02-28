from pyspark.sql import SparkSession
from pyspark.sql import functions as func

spark = SparkSession.builder.appName("WordCount").getOrCreate()

inputDf = spark.read.text("file:///Sparkcourse/book.txt")

inputDf.printSchema()

words = inputDf.select(func.explode(func.split(inputDf.value,"\\W+")).alias("word"))
wordsWithoutEmptyString = words.filter(words.word != "")

lowerCaseWords = wordsWithoutEmptyString.select(func.lower(wordsWithoutEmptyString.word).alias("word"))

wordCount = lowerCaseWords.groupBy("word").count()
wordCountSorted = wordCount.sort("count")

wordCountSorted.show(wordCountSorted.count())