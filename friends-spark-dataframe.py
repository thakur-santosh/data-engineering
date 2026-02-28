from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("SparkSql").getOrCreate()

#create dataframe the file has header so we can infer schema in easy way
people = spark.read.option("header" , "true").option("inferSchema","true").csv("file:///Sparkcourse/fakefriends-header.csv")

# print("Show Schema")
# people.printSchema()

# print("Display Name")
# people.select("name").show()

# print("Greater than 21")
# people.filter(people.age > 21).show()

# print("group by age")
# people.groupBy("age").count().show()

friendsByAge = people.select("age" , "friends")
friendsByAge.groupBy("age").avg("friends").show()
friendsByAge.groupBy("age").avg("friends").sort("age").show()

spark.stop()