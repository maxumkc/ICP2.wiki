CS5542 Big Data Apps and Analytics In-class Exercise #2 
Spark Programming: Write a spark program to group the words in a given text file based on their starting letters.

Example Input United States Incident Separated Unified Investments Board

Example Output U, United, Unified S, States, Separated I, Incident, Investments B, Board 

Code 1.
# import some function of spark
import sys

import os

from pyspark import SparkContext

from pyspark import SparkConf

# define an interation                         
def transform(tuple): # tuple = (U, {United, Unified})

    r = tuple[0]  # r = U

    for item in tuple[1]:

        r += ", " + item 

    return r

# set local address
conf = SparkConf().setMaster("local")

sc = SparkContext(conf=conf)

# read a file
lines=sc.textFile("class2.data")

# split the line by space into words
words = lines.flatMap(lambda line: line.split(' '))

# map each word with its first letter as key. ex: ('U', 'United')
uUnited = words.map(lambda word: (word[0], word))

# group by the key and transform the uUnited into str
uGroup = uUnited.groupByKey().map(transform)

# save the output file
uGroup.saveAsTextFile("output.txt")

# print a output
for var in uGroup.collect():

    print(var)

![](https://github.com/maxumkc/ICP2/blob/master/Code1.png)

![](https://github.com/maxumkc/ICP2/blob/master/code1-output.png)

Code 2.

import sys

import os

from pyspark import SparkContext

from pyspark import SparkConf

if __name__ == "__main__":


    conf = SparkConf().setMaster("local")

    sc = SparkContext(conf=conf)

    words = sc.textFile("class2.data").flatMap(lambda x: x.split(" "))

    group_words = words.groupBy(lambda x: x[0])


    print([(w[0], [i for i in list(w[1])]) for w in group_words.collect()])


    output = [(w[0], [i for i in w[1]]) for w in group_words.collect()]

    file = open('output.txt', 'w')

    file.write("\n".join(str(x) for x in output))

    file.close()

    sc.stop()

![](https://github.com/maxumkc/ICP2/blob/master/code2.png)

![](https://github.com/maxumkc/ICP2/blob/master/code2-output.png)