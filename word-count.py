from pyspark import SparkContext , SparkConf
import re

conf = SparkConf().setMaster("local").setAppName("word-count")
sc = SparkContext(conf=conf)

def normalizeWords(text):
    return re.compile(r'\W+',re.UNICODE).split(text.lower())


lines = sc.textFile("file:///Sparkcourse/book.txt")
# words = lines.flatMap(lambda x : x.split())
words = lines.flatMap(normalizeWords)
# wordsCount = words.countByValue()
wordsCount = words.map(lambda x : (x,1)).reduceByKey(lambda x , y : x+y)

wordCountSorted = wordsCount.map(lambda x  : (x[1] , x[0])).sortByKey()
results = wordCountSorted.collect()

for result in results:
    print(result)

# for word , count in wordCountSorted.items():
#     cleanWord = word.encode('ascii','ignore')
#     if(cleanWord):
#         print(cleanWord , count)