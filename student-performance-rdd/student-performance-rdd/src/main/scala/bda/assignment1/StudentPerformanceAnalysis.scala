package bda.assignment1

import org.apache.spark.rdd.RDD
import org.apache.spark.{HashPartitioner, SparkConf, SparkContext, SparkEnv, TaskContext}

import scala.collection.mutable.ArrayBuffer

/** What one task reported about the partition it processed (used in Task 7). */
final case class PartitionReport(
  partition: Int,
  records: Int,
  firstId: String,
  lastId: String,
  executorId: String,
  stageId: Int,
  taskAttemptId: Long,
  thread: String
)

/**
 * Big Data Analytics (23AID302) - Assignment 1
 * Student Academic Performance Analysis Using Apache Spark RDDs
 *
 * Usage:
 *   sbt run                                  -> local[4], dataset at data/Sapfile1.arff
 *   sbt "run <path-to-arff> --keep-alive"    -> custom path; keep the Spark UI open at the end
 *   spark-submit --class bda.assignment1.StudentPerformanceAnalysis --master local[4] <jar> [path]
 */
object StudentPerformanceAnalysis {

  private val NumPartitions   = 4
  private val MarksThreshold  = 75.0
  private val DefaultDataPath = "data/Sapfile1.arff"

  def main(args: Array[String]): Unit = {
    val keepAlive = args.contains("--keep-alive")
    val dataPath  = args.find(a => !a.startsWith("--")).getOrElse(DefaultDataPath)

    val conf = new SparkConf()
      .setAppName("StudentAcademicPerformanceRDD")
      .setIfMissing("spark.master", s"local[$NumPartitions]")
      .setIfMissing("spark.ui.showConsoleProgress", "false")
    if (conf.get("spark.master").startsWith("local")) {
      // In local mode bind the driver to localhost (avoids host-name resolution issues on laptops / VPNs).
      conf.setIfMissing("spark.driver.host", "localhost").setIfMissing("spark.driver.bindAddress", "127.0.0.1")
    }

    val sc = new SparkContext(conf)
    sc.setLogLevel("WARN")
    val monitor = new SparkJobMonitor
    sc.addSparkListener(monitor)

    try {
      printEnvironment(sc, dataPath)
      val students = task1And2CreateRdd(sc, dataPath)
      task3RddOperations(students)
      task4TransformationsVsActions(students, monitor)
      task5LazyEvaluation(sc, students, monitor)
      task6Dag(students, monitor)
      task7Distribution(sc, students, monitor)
      printSummary(monitor)

      if (keepAlive) {
        println()
        println(s"Spark UI is live at ${sc.uiWebUrl.getOrElse("(disabled)")} - open Jobs -> a job -> 'DAG Visualization'.")
        println("Press ENTER to stop the application...")
        scala.io.StdIn.readLine()
      }
    } finally {
      sc.stop()
    }
  }

  // ---------------------------------------------------------------------------------------------
  private def printEnvironment(sc: SparkContext, dataPath: String): Unit = {
    Report.banner("STUDENT ACADEMIC PERFORMANCE ANALYSIS USING APACHE SPARK RDDs")
    println("                          Big Data Analytics (23AID302) - Assignment 1")
    println()
    Report.keyValue(
      "Spark version"       -> sc.version,
      "Scala version"       -> scala.util.Properties.versionNumberString,
      "Java version"        -> sys.props("java.version"),
      "Master"              -> sc.master,
      "Application ID"      -> sc.applicationId,
      "Default parallelism" -> sc.defaultParallelism,
      "Spark UI"            -> sc.uiWebUrl.getOrElse("(disabled)"),
      "Dataset"             -> dataPath
    )
  }

  // ---------------------------------------------------------------------------------------------
  // TASKS 1 & 2
  // ---------------------------------------------------------------------------------------------
  private def task1And2CreateRdd(sc: SparkContext, dataPath: String): RDD[Student] = {
    Report.section("TASKS 1 & 2 - STUDENT ENTITY CLASS, STUDENT OBJECTS AND CONVERSION TO AN RDD")
    println("  case class Student(studentId: String, name: String, department: String, semester: Int, marks: Double)")

    // Task 2a: create multiple Student objects (one per dataset record).
    val loaded                          = StudentDataLoader.load(dataPath)
    val studentObjects: Vector[Student] = loaded.map(_.student)

    Report.subSection("Student objects created from the dataset")
    Report.keyValue(
      "Source file"             -> dataPath,
      "Records read"            -> loaded.size,
      "Student objects created" -> studentObjects.size,
      "Unique student IDs"      -> studentObjects.map(_.studentId).distinct.size,
      "Unique names"            -> studentObjects.map(_.name).distinct.size
    )
    println()
    println("  First three objects as Scala prints them (case-class toString):")
    studentObjects.take(3).foreach(s => println(s"    $s"))

    Report.subSection("How each raw record becomes a Student (first 5 records)")
    Report.table(
      Seq("Row", "ge", "iap", "esp", "Marks = 0.25 x mid(iap) + 0.75 x mid(esp)", "Student ID", "Name", "Department", "Sem"),
      loaded.take(5).map { ls =>
        val (src, s) = (ls.source, ls.student)
        val mi = StudentDataLoader.BandMidpoint(src.internalBand)
        val me = StudentDataLoader.BandMidpoint(src.endSemBand)
        Seq(src.rowNumber, src.gender, src.internalBand, src.endSemBand,
          f"0.25 x $mi%.1f + 0.75 x $me%.1f = ${s.marks}%.2f", s.studentId, s.name, s.department, s.semester)
      },
      rightAlign = Set(0, 8)
    )
    Report.note("Marks come from the real dataset (internal assessment 'iap' and end-semester exam 'esp' bands, each " +
      "replaced by the midpoint of its percentage range: Best=90, Vg=70, Good=52.5, Pass=37.5, Fail=15). The source " +
      "is anonymised, so names are pseudonyms (gender-consistent with 'ge') and Department/Semester are assigned " +
      s"with a fixed random seed (${StudentDataLoader.RandomSeed}) - identical on every run.")

    // Task 2b: convert the Scala collection into an RDD.
    Report.subSection("Converting the Scala collection into an RDD")
    val studentsRdd = sc.parallelize(studentObjects, NumPartitions).setName("studentsRDD")
    Report.keyValue(
      "Code"         -> s"sc.parallelize(studentObjects, numSlices = $NumPartitions)",
      "RDD created"  -> s"${studentsRdd.name} = ${studentsRdd.getClass.getSimpleName}[${studentsRdd.id}]",
      "Element type" -> "Student",
      "Partitions"   -> studentsRdd.getNumPartitions
    )
    studentsRdd
  }

  // ---------------------------------------------------------------------------------------------
  // TASK 3
  // ---------------------------------------------------------------------------------------------
  private def task3RddOperations(students: RDD[Student]): Unit = {
    Report.section("TASK 3 - RDD OPERATIONS ON STUDENT RECORDS")

    // 3.1 Display all student records
    Report.subSection("3.1  Display all student records          students.collect()")
    val all = students.collect()
    Report.table(
      Seq("#", "Student ID", "Name", "Department", "Semester", "Marks"),
      all.toSeq.zipWithIndex.map { case (s, i) =>
        Seq(i + 1, s.studentId, s.name, s.department, s.semester, Report.marks(s.marks))
      },
      rightAlign = Set(0, 4, 5)
    )
    Report.note(s"${all.length} records displayed. collect() returns the distributed records to the driver; that is " +
      "fine for this small dataset (rdd.foreach(println) would print on the executors instead of the driver console).")

    // 3.2 Students who scored more than 75 marks
    Report.subSection(s"3.2  Students who scored more than ${MarksThreshold.toInt} marks          students.filter(_.marks > 75)")
    val above75 = students.filter(_.marks > MarksThreshold)
    val above75Sorted = above75.sortBy(s => (-s.marks, s.studentId)).collect()
    Report.table(
      Seq("#", "Student ID", "Name", "Department", "Semester", "Marks"),
      above75Sorted.toSeq.zipWithIndex.map { case (s, i) =>
        Seq(i + 1, s.studentId, s.name, s.department, s.semester, Report.marks(s.marks))
      },
      rightAlign = Set(0, 4, 5)
    )
    val exactly75 = students.filter(_.marks == MarksThreshold).count()
    Report.note(s"${above75Sorted.length} of ${all.length} students scored more than ${MarksThreshold.toInt}. " +
      s"$exactly75 student(s) scored exactly ${Report.marks(MarksThreshold)} and are correctly excluded because the " +
      "condition is strictly 'more than 75'.")

    // 3.3 Total number of students in each department
    Report.subSection("3.3  Total number of students in each department          map(d -> 1).reduceByKey(_ + _)")
    val deptCounts = students.map(s => (s.department, 1)).reduceByKey(_ + _).collect().sortBy(_._1)
    val total      = deptCounts.map(_._2).sum
    Report.table(
      Seq("Department", "Students", "Share"),
      deptCounts.toSeq.map { case (d, n) => Seq(d, n, f"${100.0 * n / total}%.1f %%") } :+ Seq("TOTAL", total, "100.0 %"),
      rightAlign = Set(1, 2)
    )
    val crossCheck = students.map(s => (s.department, 1)).countByKey()
    val agrees     = deptCounts.forall { case (d, n) => crossCheck.get(d).contains(n.toLong) }
    Report.note(s"Cross-check with countByKey(): ${if (agrees) "identical counts" else "MISMATCH"}; " +
      s"department totals add up to $total = number of records (${all.length}).")

    // 3.4 Average marks of students
    Report.subSection("3.4  Average marks of students          map(_.marks).aggregate((0.0, 0L))(...)")
    val marksRdd = students.map(_.marks)
    val (sum, count) = marksRdd.aggregate((0.0, 0L))(
      (acc, m) => (acc._1 + m, acc._2 + 1),   // within a partition
      (a, b)   => (a._1 + b._1, a._2 + b._2)  // merge partition results
    )
    val average = sum / count
    Report.keyValue(
      "Sum of marks"                   -> Report.marks(sum),
      "Number of students"             -> count,
      "Average marks"                  -> Report.marks(average),
      "Cross-check (DoubleRDD.mean())" -> Report.marks(marksRdd.mean())
    )
    println()
    println("  Average marks per department (aggregateByKey):")
    val deptStats = students
      .map(s => (s.department, s.marks))
      .aggregateByKey((0.0, 0, Double.MaxValue, Double.MinValue))(
        (acc, m) => (acc._1 + m, acc._2 + 1, math.min(acc._3, m), math.max(acc._4, m)),
        (a, b)   => (a._1 + b._1, a._2 + b._2, math.min(a._3, b._3), math.max(a._4, b._4)))
      .collect()
      .sortBy(_._1)
    Report.table(
      Seq("Department", "Students", "Average", "Lowest", "Highest"),
      deptStats.toSeq.map { case (d, (s, n, lo, hi)) => Seq(d, n, Report.marks(s / n), Report.marks(lo), Report.marks(hi)) },
      rightAlign = Set(1, 2, 3, 4)
    )

    // 3.5 Student with the highest marks
    Report.subSection("3.5  Student with the highest marks          students.reduce(Student.better)")
    val top = students.reduce(Student.better)
    Report.keyValue(
      "Student ID" -> top.studentId,
      "Name"       -> top.name,
      "Department" -> top.department,
      "Semester"   -> top.semester,
      "Marks"      -> Report.marks(top.marks)
    )
    val tied = students.filter(_.marks == top.marks).sortBy(_.studentId).collect()
    if (tied.length > 1) {
      println()
      Report.note(s"${tied.length} students share the highest score of ${Report.marks(top.marks)}. reduce() keeps the " +
        "higher marks and, on a tie, the smaller student ID, so the answer is deterministic. All students with the top score:")
      Report.table(
        Seq("Student ID", "Name", "Department", "Semester", "Marks"),
        tied.toSeq.map(s => Seq(s.studentId, s.name, s.department, s.semester, Report.marks(s.marks))),
        rightAlign = Set(3, 4)
      )
    }
  }

  // ---------------------------------------------------------------------------------------------
  // TASK 4
  // ---------------------------------------------------------------------------------------------
  private def task4TransformationsVsActions(students: RDD[Student], monitor: SparkJobMonitor): Unit = {
    Report.section("TASK 4 - DIFFERENCE BETWEEN RDD TRANSFORMATIONS AND ACTIONS")
    Report.table(
      Seq("Aspect", "Transformation", "Action"),
      Seq(
        Seq("Returns", "a new RDD", "a value to the driver (or writes output)"),
        Seq("Evaluation", "lazy - only added to the lineage", "eager - executes the lineage now"),
        Seq("Launches a Spark job?", "no", "yes, one or more"),
        Seq("Examples", "map, filter, flatMap, reduceByKey, join", "count, collect, reduce, first, take, sum"),
        Seq("Sub-types", "narrow (no shuffle) / wide (shuffle)", "-")
      )
    )

    val rows = ArrayBuffer.empty[Seq[Any]]
    def step[T](id: String, code: String, kind: String)(body: => T)(show: T => String): T = {
      monitor.sync()
      val jobsBefore = monitor.jobsStarted
      val t0         = System.nanoTime()
      val result     = body
      val ms         = (System.nanoTime() - t0) / 1e6
      monitor.sync()
      rows += Seq(id, code, kind, show(result), monitor.jobsStarted - jobsBefore, f"$ms%.1f")
      result
    }
    def newRdd(r: RDD[_]): String = s"new ${r.getClass.getSimpleName}[${r.id}]"

    val deptMarks = step("T1", "students.map(s => (s.department, s.marks))", "Narrow transformation")(
      students.map(s => (s.department, s.marks)))(newRdd)
    val strong = step("T2", "deptMarks.filter(_._2 >= 60)", "Narrow transformation")(
      deptMarks.filter(_._2 >= 60))(newRdd)
    val strongPerDept = step("T3", "strong.mapValues(_ => 1).reduceByKey(_ + _)", "Wide transformation")(
      strong.mapValues(_ => 1).reduceByKey(_ + _))(newRdd)
    step("A1", "strongPerDept.count()", "Action")(strongPerDept.count())(c => s"Long = $c")
    val perDept = step("A2", "strongPerDept.collect()", "Action")(strongPerDept.collect())(a => s"Array of ${a.length} pairs")
    step("A3", "strong.first()", "Action")(strong.first())(p => s"(${p._1}, ${Report.marks(p._2)})")
    step("A4", "strong.values.sum()", "Action")(strong.values.sum())(v => s"Double = ${Report.marks(v)}")

    println()
    println("  Live demonstration (jobs counted by a SparkListener registered on the SparkContext):")
    Report.table(Seq("Step", "Code", "Type", "What came back", "Jobs", "ms"), rows, rightAlign = Set(4, 5))
    println(s"  A2 result - students with marks >= 60 per department: " +
      perDept.sortBy(_._1).map { case (d, n) => s"$d=$n" }.mkString(", "))
    println()
    Report.bullet("T1-T3 returned immediately and launched 0 jobs: each only created a new RDD object that remembers its parent and the function to apply. Even T3, a wide transformation that will need a shuffle, did no work.")
    Report.bullet("A1-A4 each launched a job: an action is the only thing that makes Spark compute the lineage and return a result to the driver.")
  }

  // ---------------------------------------------------------------------------------------------
  // TASK 5
  // ---------------------------------------------------------------------------------------------
  private def task5LazyEvaluation(sc: SparkContext, students: RDD[Student], monitor: SparkJobMonitor): Unit = {
    Report.section("TASK 5 - SPARK'S LAZY EVALUATION BEHAVIOUR")
    Report.note("Evidence used: an accumulator counts how many times the map() function body really executes, and " +
      "the SparkListener counts launched jobs. With eager evaluation both would grow as soon as the code is written.")

    val mapCalls = sc.longAccumulator("mapFunctionCalls")

    Report.subSection("Step 1 - define several chained transformations")
    monitor.sync()
    val jobsAtStart = monitor.jobsStarted
    val t0          = System.nanoTime()
    val upperNames  = students.map { s => mapCalls.add(1); s.copy(name = s.name.toUpperCase) }.setName("upperNamesRDD")
    val seniors     = upperNames.filter(_.semester >= 4).setName("seniorsRDD")
    val seniorMarks = seniors.map(s => (s.department, s.marks)).setName("seniorMarksRDD")
    val defineMs    = (System.nanoTime() - t0) / 1e6
    monitor.sync()
    println("    val upperNames  = students.map { s => mapCalls.add(1); s.copy(name = s.name.toUpperCase) }")
    println("    val seniors     = upperNames.filter(_.semester >= 4)")
    println("    val seniorMarks = seniors.map(s => (s.department, s.marks))")
    println()
    Report.keyValue(
      "Time taken to define all three" -> f"$defineMs%.2f ms",
      "Spark jobs launched"            -> (monitor.jobsStarted - jobsAtStart),
      "map() function executions"      -> mapCalls.value
    )
    Report.note("Nothing has been computed. Spark has only recorded the plan (the lineage) shown below:")
    println(indent(seniorMarks.toDebugString))

    Report.subSection("Step 2 - call actions and observe when the work actually happens")
    val rows = ArrayBuffer.empty[Seq[Any]]
    var firstActionStages: Seq[SparkJobMonitor.StageView] = Nil
    def act(id: String, code: String, meaning: String)(body: => Any): Unit = {
      val before          = mapCalls.value
      val jobsBefore      = { monitor.sync(); monitor.jobsStarted }
      val (result, views) = monitor.capture(body)
      if (firstActionStages.isEmpty) firstActionStages = views
      rows += Seq(id, code, result, monitor.jobsStarted - jobsBefore, mapCalls.value - before, mapCalls.value, meaning)
    }
    act("1", "seniorMarks.count()", "lineage runs; each record mapped once")(seniorMarks.count())
    act("2", "seniorMarks.count()", "not cached: recomputed from the source")(seniorMarks.count())
    act("3", "seniorMarks.cache()", "cache() is lazy too: only marks the RDD")({ seniorMarks.cache(); "marked" })
    act("4", "seniorMarks.count()", "computed again and stored in memory")(seniorMarks.count())
    act("5", "seniorMarks.count()", "read from memory: map() not executed")(seniorMarks.count())
    act("6", "seniorMarks.take(3).length", "read from memory")(seniorMarks.take(3).length)
    Report.table(Seq("#", "Code", "Result", "Jobs", "map() runs", "Total runs", "What it shows"), rows,
      rightAlign = Set(3, 4, 5))

    val s1 = firstActionStages
    println()
    Report.bullet(s"Pipelining: the job of action 1 had ${s1.size} stage(s) with ${s1.map(_.tasks).sum} task(s). " +
      "map -> filter -> map are narrow transformations, so each task streamed its records through all three " +
      "functions in one pass without materialising the intermediate RDDs.")
    Report.bullet("Lineage after caching. Only seniorMarksRDD holds cached data (the CachedPartitions line); " +
      "toDebugString simply repeats the root RDD's storage level on every line.")
    println(indent(seniorMarks.toDebugString))

    Report.subSection("Step 3 - the well-known exception: sortBy")
    monitor.sync()
    val jobsBeforeSort = monitor.jobsStarted
    val byMarks        = students.sortBy(_.marks, ascending = false)
    monitor.sync()
    val sortJobs       = monitor.jobsStarted - jobsBeforeSort
    val best           = byMarks.first()
    Report.note(s"sortBy is a transformation, yet defining it launched $sortJobs job(s). Its RangePartitioner must " +
      "first sample the data to choose the partition boundaries. The sort itself still waits for an action: " +
      s"byMarks.first() = ${best.studentId} with ${Report.marks(best.marks)} marks.")

    seniorMarks.unpersist(blocking = true)
  }

  // ---------------------------------------------------------------------------------------------
  // TASK 6
  // ---------------------------------------------------------------------------------------------
  private def task6Dag(students: RDD[Student], monitor: SparkJobMonitor): Unit = {
    Report.section("TASK 6 - EXAMINING THE DAG GENERATED BY SPARK")
    Report.bullet("On an action the DAGScheduler walks the lineage backwards from the final RDD and cuts it into " +
      "STAGES at every shuffle (wide) dependency. Narrow dependencies stay inside one stage and are pipelined. " +
      "Every stage runs one TASK per partition; only the last stage of a job is a ResultStage, all others are ShuffleMapStages.")
    Report.bullet("Reading toDebugString: (n) = number of partitions; every deeper indentation that starts with " +
      "'+-' is a shuffle boundary (a new stage); lines starting with '|' belong to the same stage.")

    // DAG 1 ----------------------------------------------------------------------------------------
    Report.subSection("DAG 1 - average marks per department          map -> reduceByKey -> mapValues")
    val deptAverage = students
      .map(s => (s.department, (s.marks, 1)))
      .reduceByKey((a, b) => (a._1 + b._1, a._2 + b._2))
      .mapValues { case (total, n) => total / n }
      .setName("deptAverageRDD")
    println("  deptAverage.toDebugString:")
    println(indent(deptAverage.toDebugString))

    val (averages, run1) = monitor.capture(deptAverage.collect())
    printStages("Stages of the job launched by deptAverage.collect():", run1)
    println("    Result: " + averages.sortBy(_._1).map { case (d, a) => s"$d=${Report.marks(a)}" }.mkString(", "))

    val (_, run2) = monitor.capture(deptAverage.count())
    printStages("A second action on the same RDD, deptAverage.count():", run2)
    Report.note("The ShuffleMapStage was SKIPPED: the shuffle files written by the previous job were still on the " +
      "executors' local disks, so Spark reused them and ran only the ResultStage (shown as a grey 'skipped' stage in the Spark UI).")

    // DAG 2 ----------------------------------------------------------------------------------------
    Report.subSection("DAG 2 - students above their department's average          map -> join -> filter")
    val byDept = students.map(s => (s.department, s)).setName("studentsByDeptRDD")
    val aboveAverage = byDept
      .join(deptAverage)
      .filter { case (_, (s, avg)) => s.marks > avg }
      .setName("aboveDeptAverageRDD")
    println("  aboveAverage.toDebugString:")
    println(indent(aboveAverage.toDebugString))

    val (aboveCount, run3) = monitor.capture(aboveAverage.count())
    printStages("Stages of the job launched by aboveAverage.count():", run3)
    Report.note(s"$aboveCount students scored above their own department's average. The join needed only ONE new " +
      "shuffle: deptAverageRDD was already hash-partitioned by department (by reduceByKey), so Spark kept that side in " +
      "place (narrow dependency) and shuffled only studentsByDeptRDD. The old reduceByKey stage was skipped again.")
    Report.note("Graphical DAG: run with --keep-alive and open the Spark UI -> Jobs -> select a job -> " +
      "'DAG Visualization' (screenshots of this run are in docs/images).")
  }

  private def printStages(title: String, stages: Seq[SparkJobMonitor.StageView]): Unit = {
    println()
    println(s"  $title")
    stages.groupBy(_.jobId).toSeq.sortBy(_._1).foreach { case (jobId, st) =>
      println(s"    Job $jobId (${st.size} stage(s) in its DAG)")
      st.foreach { v =>
        println(f"      Stage ${v.stageId}%-3d ${v.kind}%-16s ${v.tasks}%2d tasks   ${v.status}%-31s [${v.callSite}]")
        println(s"                RDDs pipelined in this stage: ${v.rddChain}")
      }
    }
  }

  // ---------------------------------------------------------------------------------------------
  // TASK 7
  // ---------------------------------------------------------------------------------------------
  private def task7Distribution(sc: SparkContext, students: RDD[Student], monitor: SparkJobMonitor): Unit = {
    Report.section("TASK 7 - HOW SPARK DISTRIBUTES THE PROCESSING ACROSS THE CLUSTER")

    Report.subSection("Resources used by this run")
    val executors = sc.statusTracker.getExecutorInfos
    Report.keyValue(
      "Master URL"         -> sc.master,
      "Deployment"         -> describeMaster(sc.master),
      "Executors"          -> executors.map(e => s"${e.host()}:${e.port()}").mkString(", "),
      "Task slots (cores)" -> sc.defaultParallelism,
      "Partitions of RDD"  -> students.getNumPartitions
    )

    Report.subSection("Which task processed which partition          mapPartitionsWithIndex + TaskContext")
    val (reportArray, layoutStages) = monitor.capture(students.mapPartitionsWithIndex { (idx, it) =>
      val recs = it.toVector
      val tc   = TaskContext.get()
      Iterator(PartitionReport(
        partition     = idx,
        records       = recs.size,
        firstId       = recs.headOption.map(_.studentId).getOrElse("-"),
        lastId        = recs.lastOption.map(_.studentId).getOrElse("-"),
        executorId    = SparkEnv.get.executorId,
        stageId       = tc.stageId(),
        taskAttemptId = tc.taskAttemptId(),
        thread        = Thread.currentThread().getName))
    }.collect())
    val reports = reportArray.sortBy(_.partition)
    Report.table(
      Seq("Partition", "Records", "Student IDs", "Executor", "Task ID", "Thread that ran the task"),
      reports.toSeq.map(r => Seq(r.partition, r.records, s"${r.firstId}-${r.lastId}", r.executorId, r.taskAttemptId, r.thread)),
      rightAlign = Set(0, 1, 4)
    )
    Report.note(s"This collect() launched ${layoutStages.map(_.jobId).distinct.size} job with " +
      s"${layoutStages.size} stage of ${layoutStages.map(_.tasks).sum} tasks - one task per partition - which ran in " +
      s"parallel on the executor's ${sc.defaultParallelism} task slots. parallelize() cut the ${reports.map(_.records).sum} " +
      "records into contiguous slices, so each task processed only its own subset of students.")

    Report.subSection(s"How a shuffle routes records by key          HashPartitioner($NumPartitions)")
    val partitioner = new HashPartitioner(NumPartitions)
    val routed = students
      .map(s => (s.department, 1))
      .reduceByKey(partitioner, _ + _)
      .mapPartitionsWithIndex((idx, it) => it.map { case (dept, n) => (dept, idx, n) })
      .collect()
      .sortBy(_._1)
    Report.table(
      Seq("Department (key)", "key.hashCode", s"hashCode mod $NumPartitions", "Partition it landed in", "Students"),
      routed.toSeq.map { case (dept, idx, n) => Seq(dept, dept.hashCode, partitioner.getPartition(dept), idx, n) },
      rightAlign = Set(1, 2, 3, 4)
    )
    Report.note("During a shuffle every map-side task writes its records into one bucket per reduce partition " +
      "(chosen by the key's hash), and every reduce-side task fetches its bucket from all map tasks. That guarantees " +
      "all records of one department meet in the same task, which is what makes reduceByKey / join correct.")

    Report.subSection("Execution flow for every action in this program")
    Seq(
      "1. The driver program creates the SparkContext, which connects to the cluster manager (here: local mode).",
      "2. The cluster manager launches executors (JVM processes) on worker nodes; each offers task slots (cores).",
      "3. Transformations only build the lineage graph on the driver - no data moves (Task 5).",
      "4. An action submits a job: the DAGScheduler splits the lineage into stages at shuffle boundaries (Task 6).",
      "5. Each stage becomes a set of tasks, one per partition; the TaskScheduler sends them to executors, " +
        "preferring nodes that already hold the data (data locality).",
      "6. Executors run the tasks in parallel, keep cached partitions in memory and write shuffle files to local disk.",
      "7. Results of the final stage return to the driver (collect/count/reduce) or are written to storage.",
      "8. If an executor fails, lost partitions are recomputed from the lineage - no data replication needed."
    ).foreach { l => val (num, text) = l.splitAt(l.indexOf(' ')); Report.item(num, text.trim) }
  }

  private def describeMaster(master: String): String =
    if (master.startsWith("local")) "local mode: driver + one executor in a single JVM, worker threads act as cores"
    else if (master.startsWith("spark://")) "Spark standalone cluster"
    else if (master.startsWith("yarn")) "Hadoop YARN cluster"
    else if (master.startsWith("k8s://")) "Kubernetes cluster"
    else master

  // ---------------------------------------------------------------------------------------------
  private def printSummary(monitor: SparkJobMonitor): Unit = {
    monitor.sync()
    Report.banner("SUMMARY - ALL ASSIGNMENT TASKS EXECUTED")
    Report.table(
      Seq("Task", "Requirement", "Implemented with"),
      Seq(
        Seq("1", "Student entity class", "case class Student(studentId, name, department, semester, marks)"),
        Seq("2", "Student objects -> RDD", "StudentDataLoader.load(...) + sc.parallelize(students, 4)"),
        Seq("3", "Display / filter / count / average / max", "collect, filter, reduceByKey, aggregate, reduce"),
        Seq("4", "Transformations vs actions", "job counts per operation via SparkListener"),
        Seq("5", "Lazy evaluation", "accumulator + job counts, cache(), sortBy exception"),
        Seq("6", "DAG examination", "toDebugString + stages captured per job (executed/skipped)"),
        Seq("7", "Distribution across the cluster", "partition -> task mapping, HashPartitioner routing")
      )
    )
    Report.keyValue(
      "Spark jobs run"   -> monitor.jobsStarted,
      "Stages completed" -> monitor.stagesCompleted
    )
  }

  private def indent(text: String): String = text.split("\n").map("    " + _).mkString("\n")
}
