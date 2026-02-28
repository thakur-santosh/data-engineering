from pyspark.sql import SparkSession
from pyspark.sql import functions as func
from pyspark.sql.types import StructType, StructField, IntegerType,LongType

spark = SparkSession.builder.appName("PopularMovies").getOrCreate()

schema = StructType([
    StructField("userId", IntegerType(),True),
    StructField("movieId", IntegerType(),True),
    StructField("rating", IntegerType(),True),
    StructField("timeStamp", LongType(),True),
])

movieDf = spark.read.option("sep","\t").schema(schema).csv("file:///Sparkcourse/ml-100k/u.data")

# topMoviesDf = movieDf.groupBy("movieId").count().show()
topMoviesDf = movieDf.groupBy("movieId").count().orderBy(func.desc("count"))
topMoviesDf.show(10)

spark.stop()