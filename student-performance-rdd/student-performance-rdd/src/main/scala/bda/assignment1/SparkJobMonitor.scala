package bda.assignment1

import org.apache.spark.scheduler.{SparkListener, SparkListenerJobEnd, SparkListenerJobStart, SparkListenerStageCompleted, StageInfo}

import scala.collection.mutable.ArrayBuffer

/**
 * Records what the Spark scheduler actually does: every job that starts, the stages that make up
 * its DAG and which of those stages really executed. The program uses it to prove (not just claim)
 * that transformations launch no jobs, that actions do, and how a job's DAG is split into stages.
 *
 * Spark delivers listener events asynchronously on its listener-bus thread, so [[sync]] waits
 * briefly until all events for the work submitted so far have arrived before results are read.
 */
class SparkJobMonitor extends SparkListener {

  import SparkJobMonitor._

  private val lock        = new Object
  private val jobs        = ArrayBuffer.empty[JobRecord]
  private val completed   = ArrayBuffer.empty[(Int, Int)] // (stageId, numTasks) in completion order
  private var jobsEnded   = 0

  override def onJobStart(e: SparkListenerJobStart): Unit = lock.synchronized { jobs += JobRecord(e.jobId, e.stageInfos) }
  override def onJobEnd(e: SparkListenerJobEnd): Unit     = lock.synchronized { jobsEnded += 1 }
  override def onStageCompleted(e: SparkListenerStageCompleted): Unit =
    lock.synchronized { completed += ((e.stageInfo.stageId, e.stageInfo.numTasks)) }

  def jobsStarted: Int = lock.synchronized(jobs.size)
  def stagesCompleted: Int = lock.synchronized(completed.size)

  /** Waits until every started job has ended and no new events arrive for ~100 ms. */
  def sync(): Unit = {
    def snapshot = lock.synchronized((jobs.size, jobsEnded, completed.size))
    val deadline = System.currentTimeMillis() + 5000
    var last     = snapshot
    var stable   = 0
    while (stable < 5 && System.currentTimeMillis() < deadline) {
      Thread.sleep(20)
      val now = snapshot
      if (now == last && now._1 == now._2) stable += 1 else { stable = 0; last = now }
    }
  }

  /** Runs `body` (normally an action) and returns its result plus the stages of every job it launched. */
  def capture[T](body: => T): (T, Seq[StageView]) = {
    sync()
    val (jobsBefore, stagesBefore) = lock.synchronized((jobs.size, completed.size))
    val result = body
    sync()
    val views = lock.synchronized {
      val executedIds = completed.drop(stagesBefore).map(_._1).toSet
      jobs.drop(jobsBefore).flatMap { job =>
        val parentIds = job.stages.flatMap(_.parentIds).toSet
        job.stages.sortBy(_.stageId).map { st =>
          val kind   = if (parentIds.contains(st.stageId)) "ShuffleMapStage" else "ResultStage"
          val status = if (executedIds.contains(st.stageId)) "EXECUTED" else "SKIPPED (shuffle output reused)"
          val chain  = st.rddInfos.sortBy(_.id).map(r => s"${r.name}[${r.id}]").mkString(" -> ")
          StageView(job.jobId, st.stageId, kind, st.numTasks, status, chain, st.name)
        }
      }
    }
    (result, views)
  }
}

object SparkJobMonitor {

  final case class JobRecord(jobId: Int, stages: Seq[StageInfo])

  /** One stage of a captured job, ready for printing. */
  final case class StageView(jobId: Int, stageId: Int, kind: String, tasks: Int, status: String, rddChain: String, callSite: String)
}
