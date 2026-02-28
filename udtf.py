from pyspark.sql import SparkSession
from pyspark.sql.functions import udtf , udf
from pyspark.sql.types import IntegerType
import re

# User define table function - UDTF

@udtf(returnType = "hashtag: string")
class HashTagExtractor:
    def eval(self , text : str):
        # Extract hashtag from input tag
        if text:
            hashTags = re.findall(r"#\w+",text)
            for hashTag in hashTags:
                yield(hashTag,)
                

          
# User define function
@udf(returnType = IntegerType())
def count_hasTags(text : str):
    if text:
        return len(re.findall(r"#\w+",text)) 
    return 0


# initialize spar session

spark = SparkSession.builder.appName("Python UDTF and UDF").config("spark.sql.execution.pythonUDTF.enabled","true").getOrCreate()

#register udtf
spark.udtf.register("extract_hashTag" , HashTagExtractor)

#register udf
spark.udf.register("count_hasTags", count_hasTags)

print("UDTF extractor")

spark.sql("SELECT * FROM extract_hashTag('Welcome to #ApacheSpark and #BigData')").show()

print("UDF Count hashTag")
spark.sql("SELECT count_hasTags('Welcome to #ApacheSpark and #BigData And #Billu') As count_hasTags").show()


data = [("Learning #AI with #ML",),("#DataScience #Billu name",)]
#here text is colkumn name line 47
df = spark.createDataFrame(data,["text"])

df.selectExpr("text", "count_hasTags(text) AS num_hashTags").show()

print("Using lateral Join")

df.createOrReplaceTempView("tweets")
spark.sql("SELECT * from tweets").show()
spark.sql("SELECT text , hashtag from tweets , LATERAL extract_hashTag(text)").show()

