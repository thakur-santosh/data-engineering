from pyspark.sql import SparkSession
from pyspark.sql import Row

spark = SparkSession.builder.appName("SparkSql").getOrCreate()

def mapper(line):
    fields = line.split(',')
    return Row(ID=int(fields[0]),name=str(fields[1].encode("utf-8")),age=int(fields[2]) ,numFriends= int(fields[3]))


lines = spark.sparkContext.textFile("fakefriends.csv")
people = lines.map(mapper)

#infer the schema and create a dataframe
schemaPeople = spark.createDataFrame(people).cache()
schemaPeople.createOrReplaceTempView("people")

#sql query to get data from dataframe 
teenager = spark.sql("SELECT * FROM people where age >=13 and age <=19")

#the output of this sql will be rdd
# for teen in teenager.collect():
#     print(teen)

schemaPeople.groupBy("age").count().orderBy("age").show()    

spark.stop()