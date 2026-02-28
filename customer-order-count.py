from pyspark import SparkContext , SparkConf

conf = SparkConf().setMaster("local").setAppName("Customer-order-count")
sc = SparkContext(conf = conf)

def pairPrice(line):
    value = line.split(',')
    return (int(value[0]) , float(value[2])) 


lines = sc.textFile("file:///Sparkcourse/customer-orders.csv")
customerOrders = lines.map(pairPrice)

totalByCustomer = customerOrders.reduceByKey(lambda x , y : x + y)
sortByAmount = totalByCustomer.map(lambda x : (x[1], x[0])).sortByKey()
result = sortByAmount.collect()

for res in result:
    print (res)