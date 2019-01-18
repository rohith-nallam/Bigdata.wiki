# **Explaining about Spark Architecture**

It is based on two main abstractions:
> Resilient Distributed Dataset (RDD)
> Directed Acyclic Graph (DAG)


[Spark Architecture](https://drive.google.com/file/d/1_p2iNMDrZCzXbXu6Q2k40aofAZLjJLsM/view?usp=sharing)

### What is RDD ?

RDDs are the building blocks of any Spark application. RDDs Stands for:

* Resilient: Fault tolerant and is capable of rebuilding data on failure
* Distributed: Distributed data among the multiple nodes in a cluster
* Dataset: Collection of partitioned data with values

RDD is split into chunks based on a key. RDDs are highly resilient, i.e, they are able to recover quickly from any issues as the same data chunks are replicated across multiple executor nodes. Thus, even if one executor node fails, another will still process the data. This allows you to perform your functional calculations against your dataset very quickly by harnessing the power of multiple nodes
