
Interview questions
* [HIVE](#hive)
* [SPARK](#spark)
## hive
1. What is the difference between UDF,UADF,UDTF?  
[Answer](https://www.linkedin.com/pulse/hive-functions-udfudaf-udtf-examples-gaurav-singh/)
2. Whas the Differnce between Sort by ,order by, cluster by, distribute by?  
[Answer](https://www.youtube.com/watch?v=7U-bjIlWUO8)  
3. Can you explain me about Hive map side join?  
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
*  

## spark
1. What is the difference between MapReduce and spark? 
> Apache Spark processes data in-memory while Hadoop MapReduce persists back to the disk after a map or reduce action, so Spark should outperform Hadoop MapReduce.  
> Spark provides different types of languages and easy to write.  
> Spark evaulates lazily which helps in better performance.  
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
Examples: ReduceByKey, Join, Coalsece, repartition
Actions are Spark RDD operations that give non-RDD values. The values of action are stored to drivers or to the external storage system. It brings laziness of RDD into motion.
Examples: collect,countByValue, fold, reduce, foreach
 