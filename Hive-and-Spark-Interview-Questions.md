
Interview questions
* [HIVE](#hive)
* [SPARK](#spark)
## hive
1. What is the difference between UDF,UADF,UDTF?  
[Answer](https://www.linkedin.com/pulse/hive-functions-udfudaf-udtf-examples-gaurav-singh/)
2. Whas the Differnce between Sort by ,order by, cluster by, distribute by?  
[Answer](https://www.youtube.com/watch?v=7U-bjIlWUO8)  
3. What is the difference between explode and lateral view?  
4. Explain about partitioning in Hive and when do we use it?  
5. Explain about bucketing in Hive and when do we use it?  
6. How do you run Hive jobs in real time?  
7. How do you load a json file or xml into Hive?  
8. How do you load fixed width delimited files into Hive?  
9. What is multi insert in Hive?  
10. How do you perform updates and deletes in Hive?  
11. How do you perform incremental Loads in Hive?  
12. How do you implement SCD type 2 in Hive?  
13. What is percentile function in Hive?  
14. What is the Function to calculate median in Hive?  
15. What is the difference between external and internal table in Hive?  
16. Can you explain me about an Hive job you developed from start to end?  
17. Do you know what are the virtual columns in Hive?  
18. Do you know the concept of vectorization in Hive?  
19. How do we set number of reducers while loading into Hive tables?  
20. Which version of Hive you are using?  
21. What does Rank function do in Hive?  
22. What is SerDe in Hive?  
23. What is SMB Join?  
A. When we have tables which are sorted and bucketed Sort merge Bucketed join 
to enable SMB join we have to follow below criteria
* All tables should be bucketed  
* The numbers of buckets should be divisible by another table  
* The bucketed column and join column should be same  
* enable below properties
24. Which one is faster distinct or group by in Hive?  
25. How can you decide on number of buckets in Hive?
26. What is map Join?  
* when we use mapjoin hint or automap join property before launching the original MapReduce job Hadoop serializes the small hash table which will get distributed cache of mappers thereby easily available  for join  
* we can't use right outer join and full outer join for map joins 
27. How to do insert update delete in Hive?  
* We have to enable properties in hive-site.xml or use the properties for Hive session
* We have to do bucket the table and the file format should be ORC  
28. How to transpose/pivot data in hive?  
* [Transpose Data edureka](https://www.edureka.co/community/22888/how-to-transpose-pivot-data-in-hive)  
we have to use collect list or collect set
29. What does to_map ,collect, collect_list ,kv functions do in hive?  
30. Explain about the important functions used in Hive?  
  


## spark
1. What is the difference between MapReduce and spark? 
> Apache Spark processes data in-memory while Hadoop MapReduce persists back to the disk after a map or reduce action, so Spark should outperform Hadoop MapReduce.  
> Spark provides different types of languages and easy to write.  
> Spark evaluates lazily which helps in better performance.  
> Spark provides caching and persistence.  
2. What is the difference between takeOrdered and sortByKey?  
[Itversity Video](https://www.youtube.com/watch?v=KguYQvjnlG4)
> we have to use takeordered over sortbykey  
3. What does glom function do in Spark?  
> Return an RDD created by coalescing all elements within each partition into a list.
`>>> rdd = sc.parallelize([1, 2, 3, 4], 2)`
`>>> sorted(rdd.glom().collect())`
`[[1, 2], [3, 4]]`  
4. What is the difference between running a job in Cluster mode vs Client mode?  
https://stackoverflow.com/questions/37027732/apache-spark-differences-between-client-and-cluster-deploy-modes
5. What is dynamic resource allocation in Spark?  
> we have to turn on the external shuffle service to enable dynamic resource allocation
6. What is the difference between Transformation and Action and what are the types of transformations?
> Spark Transformation is a function that produces new RDD from the existing RDDs. It takes RDD as input and produces one or more RDD as output. Each time it creates new RDD when we apply any transformation. Thus, the so input RDDs, cannot be changed since RDD are immutable in nature.  
Two different Types of transformations Narrow and Wide  
Narrow Transformation means all the elements that are required to compute the records in single partition live in the single partition of parent RDD  
Examples: map, filter, flat map, union, sample  
In Wide transformation, all the elements that are required to compute the records in the single partition may live in many partitions of parent RDD. The partition may live in many partitions of parent RDD  
Examples: ReduceByKey, Join, Coalesce, repartition  
Actions are Spark RDD operations that give non-RDD values. The values of action are stored to drivers or to the external storage system. It brings laziness of RDD into motion.  
Examples: collect,countByValue, fold, reduce, for each  
7. What is the difference between repartition and coalesce?  

Suppose large dataset and we filter the data set and we want to decrease partitions we use coalesce
if we want to decrease or increase we use repartition
coalesce doesn't do network shuffles whereas repartition performs extensive network shuffles and takes long time to run
coalesce creates unequal sized partitions whereas repartition performs equal sized partitions

8. What is the difference between RDD, Dataframe, and Dataset?  
> RDD Typesafe  
> Developer has to take of optimizations  
> Not as good as datasets in performance  
> Not memory efficient  
> Data frame  
> Not Type safe
> Auto optimization using Catalyst optimizer  
> perform not as good as datasets  
> Not memory efficient  

> serialization is not memory efficient in Dataframe and RDD    
> we cannot use .map,.filter other RDD functions on Dataset  
> so spark came up with Datasets  

> Datasets uses off head memory which is called direct buffers to store records and uses encoders instead of spark serialization. It is more memory efficient than datasets

9. When to select between Dataframe and Dataset?  
> we can think Dataframe as immutable and collection of generic objects and they are not type safe when you say type safe if you use a column in dataframe which doesn't exit in the df we see the error only at run time  

> Datasets are strongly typed which means you will get an error duirng compile time if the column selected not in the dataset  
> When to use Dataset?  
> if you wanna use the functional programming constructs we have to use dataset  
> want to use catalyst and tungsten effivent code generation we have to go for Datasets
> When to use dataframe?  
> You use python and R  
> Don't need typesafety and most of operations will be defined using spark SQL  
10. How do you query about the tables in spark or hive?
> we should use spark catalog to query the tables
11. What is Catalyst Optimizer?  
> catalyst optimizer is the core of sparkSQL module  
uses advanced features of scala pattern matching and quasi quotes etc  
it is written scala funcatioanl programming language  
In oracle db if we have a table which has millions of rows when we trying to extract small data we have to apply filter or aggregation on db side intead of job exec side which saves disk/network io  
Catalyst library is based TreeNode datastructure and Catalyst framework converts the spark code  and tree is known as abstract source tree  
Rules :Four phases in query execution  
1. Analyzing query Rule based Optimization
uses catalog table and do the mappings and get the dataypes and validate them.Use unique ID to each attribute and use it for accessing  
2. Logical optimization Rule based Optimization
constant folding - compilation technique to do to operation for all the rows

predicate pushdown - predicate means where clause in SQL query  , filter in dataframe API, pass the predicate direct to the datasource 
project prunning: select only required columns
Physical operators: Dataframe finally converted into RDD
hence all the actual operators of RDD needs to be defined

3. Physical planning Cost-Based Optimization

Takes the optimized logical plan and use develop many physical plans and based on it decides which is the best plan  
4. Converting into byte code  

uses quasi-quotes to perform the operation and do the operation efficiently 

The tree is scala object which is immutable 
and uses pattern matching


12. What is the difference between stage and task?  
> Once we have an execution plan spark will divide the job into stages and they are formed based on chunks of processing in a parallel manner without shuffling and tasks distributed on individual nodes on the cluster
13. What is DAG?  
In Spark, a DAG (Directed Acyclic Graph) of consecutive computation stages is formed. In this way, we optimize the execution plan, e.g. to minimize shuffling data around.
14. What is RDD lineage?  
15. What is accumulator?  
An accumulator is created from an initial value v by calling SparkContext.accumulator(v)..Tasks running on a cluster can then add to it using the add method or the += operator. However, they cannot read its value. Only the driver program can read the accumulator’s value, using its value method.
If they are being updated within an operation on an RDD, their value is only updated once that RDD is computed as part of an action.  
16. What is meant by a broadcast variable?   
explicitly creating broadcast variables are only beneficial when tasks across multiple stages need the same data or when caching the data in the deserialized form is important.  
The variable broadCastDictionary will be sent to each node only once. The value can be accessed by calling the method .value() on broadcast variables.  
17. Can you explain about the Spark Job execution?  
18. What is the difference between Spark session and Spark Context?  











 