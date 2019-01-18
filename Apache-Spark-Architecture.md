# **Explaining about Spark Architecture**

It is based on two main abstractions:
> Resilient Distributed Dataset (RDD)
> Directed Acyclic Graph (DAG)


[Spark Architecture](https://drive.google.com/file/d/1_p2iNMDrZCzXbXu6Q2k40aofAZLjJLsM/view?usp=sharing)

### What is RDD?

RDDs are the building blocks of any Spark application. RDDs Stands for:

* Resilient: Fault tolerant and is capable of rebuilding data on failure
* Distributed: Distributed data among the multiple nodes in a cluster
* Dataset: Collection of partitioned data with values

RDD is split into chunks based on a key. RDDs are highly resilient, i.e, they are able to recover quickly from any issues as the same data chunks are replicated across multiple executor nodes. Thus, even if one executor node fails, another will still process the data. This allows you to perform your functional calculations against your dataset very quickly by harnessing the power of multiple nodes

There are two ways to create RDDs − parallelizing an existing collection in your driver program, or by referencing a dataset in an external storage system, such as a shared file system, HDFS, HBase, etc.

**Main Architecture**

Edge Node submit the job to Master Node.
In Driver Program the first thing we need to create Spark Context(SC).
The SC works with cluster manager and takes care of execution within the cluster.
An RDD is created in Spark context, it can be distributed across various nodes and can be cached there.

[Source](https://www.edureka.co/blog/spark-architecture/)



