import org.apache.spark.SparkContext
import org.apache.spark.SparkConf
import org.apache.spark.rdd.RDD

object Partition {
  val depth = 6
  
  def main(args: Array[String]) {
    val conf = new SparkConf().setAppName("Graph Partition")
    val sc = new SparkContext(conf)
    val initialGraph: RDD[String] = sc.textFile(args(0))
    var graph: RDD[(Long, (Long, Short), List[Long])] = initialGraph.zipWithIndex().map {
      case (line, idx) =>
        val parts = line.split(",")
        val nodeId = parts(0).toLong
        val adjacent = parts.tail.map(_.toLong).toList
        val clusterId = if (idx < 10) nodeId else -1L
        val initialDepth = if (idx < 10) 0.toShort else Short.MaxValue
        (nodeId, (clusterId, initialDepth), adjacent)
    }.cache()
    for (i <- 1 to depth) {
      val oldGraph = graph
      graph = graph
        .flatMap {
          case (nodeId, (clusterId, nodeDepth), adjacentNodes) =>
            (nodeId, (clusterId, nodeDepth)) +:
            (if (clusterId > 0 && nodeDepth < Short.MaxValue)
              adjacentNodes.map { adjId =>
                val newDepth = (nodeDepth + 1).toShort
                (adjId, (clusterId, newDepth))
              }
            else 
              Nil)
        }
        .reduceByKey { (a, b) =>
          if (a._1 <= 0) b
          else if (b._1 <= 0) a
          else if (a._2 < b._2) a
          else if (b._2 < a._2) b
          else if (a._1 < b._1) a
          else b
        }
        .join(oldGraph.map { case (nodeId, _, adjList) => (nodeId, adjList) })
        .map {
          case (nodeId, ((clusterId, depth), adjList)) =>
            (nodeId, (clusterId, depth), adjList)
        }
        .cache()
      oldGraph.unpersist()
    }

    val partitionSizes = graph
      .filter(_._2._1 > 0)
      .map { case (_, (clusterId, _), _) => (clusterId, 1L) }
      .reduceByKey(_ + _)
      .sortByKey()
      .collect()

    partitionSizes.foreach { case (clusterId, size) =>
      println(s"($clusterId,$size)")
    }

    sc.stop()
  }
}