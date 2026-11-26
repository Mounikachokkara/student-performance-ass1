# Student Academic Performance Analysis Using Apache Spark RDDs

**Big Data Analytics (23AID302) - Assignment 1: Scala Programming and Distributed Data Processing Using RDDs**

A Scala application that loads a university's student records, converts them into a Spark **RDD** and analyses
them with distributed operations. Beyond computing the required results, the program *proves* each concept it is
asked to demonstrate: it counts the Spark jobs every operation launches, counts how many times a transformation
function really executes, captures the stages of every job's DAG, and reports which task processed which partition.

| | |
|---|---|
| Language / build | Scala 2.12.18, sbt 1.9.9 |
| Framework | Apache Spark 3.5.10 (`spark-core`, RDD API only) |
| Dataset | UCI *Student Academics Performance* (`data/Sapfile1.arff`, 131 records, 15.5 KB) |
| Verified output | [`output/console_output.txt`](output/console_output.txt) - complete console output of the run documented below |
| DAG screenshots | [`docs/images/`](docs/images) - taken from the Spark UI of that same run |

---

## Contents

1. [Assignment tasks and where they are implemented](#1-assignment-tasks-and-where-they-are-implemented)
2. [Project structure](#2-project-structure)
3. [Dataset and how it maps to the Student entity](#3-dataset-and-how-it-maps-to-the-student-entity)
4. [How to run](#4-how-to-run)
5. [Results, task by task](#5-results-task-by-task)
6. [Task 7 - How Spark distributes the processing across the cluster](#6-task-7---how-spark-distributes-the-processing-across-the-cluster)
7. [Troubleshooting](#7-troubleshooting)
8. [References](#8-references)

---

## 1. Assignment tasks and where they are implemented

| # | Task | Implementation | Evidence in the output |
|---|------|----------------|------------------------|
| 1 | Scala application with an entity class `Student` (ID, Name, Department, Semester, Marks) | [`Student.scala`](src/main/scala/bda/assignment1/Student.scala) - `case class Student(studentId, name, department, semester, marks)` | Tasks 1 & 2 section |
| 2 | Create multiple `Student` objects and convert the collection into an RDD | [`StudentDataLoader.scala`](src/main/scala/bda/assignment1/StudentDataLoader.scala) builds 131 objects; `sc.parallelize(studentObjects, 4)` | Tasks 1 & 2 section |
| 3a | Display all student records | `students.collect()` | 3.1 - all 131 rows |
| 3b | Filter students with more than 75 marks | `students.filter(_.marks > 75)` | 3.2 - 8 students |
| 3c | Total number of students in each department | `map(s => (s.department, 1)).reduceByKey(_ + _)` (cross-checked with `countByKey`) | 3.3 |
| 3d | Average marks of students | `map(_.marks).aggregate(...)` (cross-checked with `mean()`); per department with `aggregateByKey` | 3.4 - 58.58 |
| 3e | Student with the highest marks | `students.reduce(Student.better)` plus a list of all tied toppers | 3.5 |
| 4 | Difference between transformations and actions | Each operation is run while a `SparkListener` counts the jobs it launches | Task 4 table |
| 5 | Lazy evaluation | An accumulator counts real executions of `map()`; repeated actions with and without `cache()`; the `sortBy` exception | Task 5 tables |
| 6 | Examine the DAG | `toDebugString` lineage, stages captured per job (executed / skipped), Spark UI DAG screenshots | Task 6 + [`docs/images`](docs/images) |
| 7 | Explain how Spark distributes tasks across the cluster | Partition-to-task report via `mapPartitionsWithIndex` + `TaskContext`; shuffle routing via `HashPartitioner` | Task 7 + [section 6](#6-task-7---how-spark-distributes-the-processing-across-the-cluster) |

---

## 2. Project structure

```text
student-performance-rdd/
|-- build.sbt                      sbt build: Scala 2.12.18, spark-core 3.5.10, forked run with JDK 17+ flags
|-- project/build.properties       sbt version
|-- data/Sapfile1.arff             dataset (UCI Student Academics Performance)
|-- src/main/scala/bda/assignment1/
|   |-- Student.scala              Task 1 - the Student entity (case class)
|   |-- StudentDataLoader.scala    Task 2 - parses the ARFF file and creates Student objects
|   |-- StudentPerformanceAnalysis.scala   main program - Tasks 2 to 7
|   |-- SparkJobMonitor.scala      SparkListener that records jobs and stages (evidence for Tasks 4-6)
|   `-- Report.scala               console formatting helpers (tables, headings)
|-- src/main/resources/log4j2.properties   keeps Spark's own logging at WARN
|-- output/console_output.txt      full output of the documented run
`-- docs/images/                   Spark UI screenshots (jobs list and DAG visualisations)
```

---

## 3. Dataset and how it maps to the Student entity

**Source:** Hussain, S. (2018). *Student Academics Performance* [Dataset]. UCI Machine Learning Repository,
https://doi.org/10.24432/C50W30. Records of degree students from three colleges in Assam, India. The file contains
131 records with 22 categorical attributes. Exam results are stored as grade bands, defined in the dataset's source
paper (Hussain et al., 2018) as: **Best** >= 80 %, **Vg** (very good) 60-80 %, **Good** 45-60 %, **Pass** 30-45 %, **Fail** < 30 %.

The dataset authors removed student names, and the file has no department or semester column. The `Student`
fields are therefore filled as follows:

| Student field | How it is obtained | Real or synthetic |
|---|---|---|
| `studentId` | Record position: `STU001` ... `STU131` | surrogate key |
| `marks` | **0.25 x internal assessment (`iap`) + 0.75 x end-semester exam (`esp`)**, each grade band replaced by the midpoint of its range: Best = 90, Vg = 70, Good = 52.5, Pass = 37.5, Fail = 15. Rounded to 2 decimals. | **real** (derived from the dataset) |
| `name` | Pseudonym; first name chosen to match the real gender attribute (`ge`); every name is unique | pseudonym |
| `department` | One of Physics, Chemistry, Mathematics, Economics, English, assigned with a fixed random seed (42) | synthetic |
| `semester` | 1-6 (three-year degree), assigned with the same fixed seed | synthetic |

Because the seed is fixed, every run on every machine produces exactly the same 131 students, so the results below
are reproducible. The program prints this mapping for the first records, for example:

```text
  +-----+----+-----+------+-------------------------------------------+------------+---------------+------------+-----+
  | Row | ge | iap | esp  | Marks = 0.25 x mid(iap) + 0.75 x mid(esp) | Student ID | Name          | Department | Sem |
  +-----+----+-----+------+-------------------------------------------+------------+---------------+------------+-----+
  |   1 | F  | Vg  | Good | 0.25 x 70.0 + 0.75 x 52.5 = 56.88         | STU001     | Priya Bora    | Physics    |   4 |
  |   2 | M  | Vg  | Vg   | 0.25 x 70.0 + 0.75 x 70.0 = 70.00         | STU002     | Arjun Bora    | Economics  |   3 |
  |   3 | F  | Vg  | Good | 0.25 x 70.0 + 0.75 x 52.5 = 56.88         | STU003     | Ananya Gogoi  | Physics    |   2 |
  |   4 | M  | Vg  | Good | 0.25 x 70.0 + 0.75 x 52.5 = 56.88         | STU004     | Rahul Gogoi   | Physics    |   3 |
  |   5 | M  | Vg  | Vg   | 0.25 x 70.0 + 0.75 x 70.0 = 70.00         | STU005     | Bikash Saikia | English    |   6 |
  +-----+----+-----+------+-------------------------------------------+------------+---------------+------------+-----+
  > Marks come from the real dataset (internal assessment 'iap' and end-semester exam 'esp' bands,
    each replaced by the midpoint of its percentage range: Best=90, Vg=70, Good=52.5, Pass=37.5,
    Fail=15). The source is anonymised, so names are pseudonyms (gender-consistent with 'ge') and
    Department/Semester are assigned with a fixed random seed (42) - identical on every run.
```

---

## 4. How to run

### Prerequisites

* **JDK 17** (JDK 11 also works; the documented run used JDK 21). Check with `java -version`.
* **sbt 1.9+** - https://www.scala-sbt.org/download. sbt downloads Scala and Spark itself, so a separate Spark
  installation is only needed for Option B.

### Option A - sbt (simplest)

```bash
git clone https://github.com/<your-username>/student-performance-rdd.git
cd student-performance-rdd
sbt run                                   # local[4], reads data/Sapfile1.arff
sbt "run data/Sapfile1.arff --keep-alive" # same, but keeps the Spark UI open at the end
```

`build.sbt` runs the program in a forked JVM with the module options Spark needs on JDK 17+ (see
[Troubleshooting](#7-troubleshooting)).

### Option B - spark-submit (how a Spark cluster job is launched)

```bash
sbt package
spark-submit \
  --class bda.assignment1.StudentPerformanceAnalysis \
  --master "local[4]" \
  target/scala-2.12/student-performance-rdd_2.12-1.0.0.jar data/Sapfile1.arff
```

On a real cluster only `--master` changes (for example `--master yarn` or `--master spark://host:7077`); the dataset
path must then be readable by the driver.

### Option C - IntelliJ IDEA

Open the folder as an **sbt project** (Scala plugin installed). Run the program from the sbt shell with `run`.
If you prefer IntelliJ's green Run button instead, copy the `--add-opens ...` options listed in `build.sbt` into
*Run Configuration -> VM options*.

### Viewing the DAG in the Spark UI

Run with `--keep-alive`, open http://localhost:4040, go to **Jobs**, click a job, then expand **DAG Visualization**.
Press ENTER in the console to stop the program.

---

## 5. Results, task by task

All excerpts below are copied from [`output/console_output.txt`](output/console_output.txt), produced by:

```bash
spark-submit --class bda.assignment1.StudentPerformanceAnalysis --master "local[4]" \
  student-performance-rdd_2.12-1.0.0.jar data/Sapfile1.arff --keep-alive
```

(Spark 3.5.10, Scala 2.12.18, local[4]. Timings and the application ID differ from run to run; every result is identical.)

### Tasks 1 & 2 - Student entity, Student objects and the RDD

```scala
case class Student(studentId: String, name: String, department: String, semester: Int, marks: Double)

val studentObjects: Vector[Student] = StudentDataLoader.load(dataPath).map(_.student)   // 131 objects
val studentsRdd = sc.parallelize(studentObjects, 4).setName("studentsRDD")
```

A **case class** is used because its fields are immutable (safe for parallel tasks) and it is automatically
`Serializable`, which Spark needs in order to ship records to executors.

```text
  Source file             : data/Sapfile1.arff
  Records read            : 131
  Student objects created : 131
  Unique student IDs      : 131
  Unique names            : 131

  First three objects as Scala prints them (case-class toString):
    Student(STU001,Priya Bora,Physics,4,56.88)
    Student(STU002,Arjun Bora,Economics,3,70.0)
    Student(STU003,Ananya Gogoi,Physics,2,56.88)
```

```text
  Code         : sc.parallelize(studentObjects, numSlices = 4)
  RDD created  : studentsRDD = ParallelCollectionRDD[0]
  Element type : Student
  Partitions   : 4
```

### Task 3 - RDD operations

**3.1 Display all student records** - `students.collect()` returns all 131 records to the driver and prints them as a
table (see lines 58-197 of the output). `collect()` is appropriate here only because the dataset is small;
`rdd.foreach(println)` would print on the executors instead of the driver console.

**3.2 Students who scored more than 75 marks** - `students.filter(_.marks > 75)`

```text
  +---+------------+-----------------+-------------+----------+-------+
  | # | Student ID | Name            | Department  | Semester | Marks |
  +---+------------+-----------------+-------------+----------+-------+
  | 1 | STU045     | Nayan Gogoi     | Economics   |        2 | 90.00 |
  | 2 | STU050     | Arjun Hazarika  | Chemistry   |        5 | 90.00 |
  | 3 | STU051     | Rahul Phukan    | Physics     |        5 | 90.00 |
  | 4 | STU052     | Ananya Phukan   | Mathematics |        2 | 90.00 |
  | 5 | STU056     | Rimjhim Bora    | Chemistry   |        5 | 90.00 |
  | 6 | STU059     | Kangkana Baruah | Chemistry   |        2 | 90.00 |
  | 7 | STU023     | Priya Baruah    | Physics     |        1 | 85.00 |
  | 8 | STU044     | Ankur Bora      | English     |        1 | 80.63 |
  +---+------------+-----------------+-------------+----------+-------+
  > 8 of 131 students scored more than 75. 2 student(s) scored exactly 75.00 and are correctly
    excluded because the condition is strictly 'more than 75'.
```

**3.3 Total number of students in each department** - `map(s => (s.department, 1)).reduceByKey(_ + _)`

```text
  +-------------+----------+---------+
  | Department  | Students |   Share |
  +-------------+----------+---------+
  | Chemistry   |       28 |  21.4 % |
  | Economics   |       32 |  24.4 % |
  | English     |       21 |  16.0 % |
  | Mathematics |       23 |  17.6 % |
  | Physics     |       27 |  20.6 % |
  | TOTAL       |      131 | 100.0 % |
  +-------------+----------+---------+
  > Cross-check with countByKey(): identical counts; department totals add up to 131 = number of
    records (131).
```

**3.4 Average marks** - `map(_.marks).aggregate((0.0, 0L))(seqOp, combOp)` computes (sum, count) per partition and
then merges the partial results.

```text
  Sum of marks                   : 7674.58
  Number of students             : 131
  Average marks                  : 58.58
  Cross-check (DoubleRDD.mean()) : 58.58

  Average marks per department (aggregateByKey):
  +-------------+----------+---------+--------+---------+
  | Department  | Students | Average | Lowest | Highest |
  +-------------+----------+---------+--------+---------+
  | Chemistry   |       28 |   59.42 |  41.25 |   90.00 |
  | Economics   |       32 |   59.30 |  41.25 |   90.00 |
  | English     |       21 |   54.44 |  37.50 |   80.63 |
  | Mathematics |       23 |   60.30 |  41.25 |   90.00 |
  | Physics     |       27 |   58.64 |  37.50 |   90.00 |
  +-------------+----------+---------+--------+---------+
```

**3.5 Student with the highest marks** - `students.reduce(Student.better)`. `better` keeps the higher marks and, on a
tie, the smaller student ID. The function is associative and commutative, so the answer is the same no matter how
the records are split into partitions.

```text
  Student ID : STU045
  Name       : Nayan Gogoi
  Department : Economics
  Semester   : 2
  Marks      : 90.00

  > 6 students share the highest score of 90.00. reduce() keeps the higher marks and, on a tie, the
    smaller student ID, so the answer is deterministic. All students with the top score:
  +------------+-----------------+-------------+----------+-------+
  | Student ID | Name            | Department  | Semester | Marks |
  +------------+-----------------+-------------+----------+-------+
  | STU045     | Nayan Gogoi     | Economics   |        2 | 90.00 |
  | STU050     | Arjun Hazarika  | Chemistry   |        5 | 90.00 |
  | STU051     | Rahul Phukan    | Physics     |        5 | 90.00 |
  | STU052     | Ananya Phukan   | Mathematics |        2 | 90.00 |
  | STU056     | Rimjhim Bora    | Chemistry   |        5 | 90.00 |
  | STU059     | Kangkana Baruah | Chemistry   |        2 | 90.00 |
  +------------+-----------------+-------------+----------+-------+
```

### Task 4 - Transformations vs actions

| Aspect | Transformation | Action |
|---|---|---|
| Returns | a new RDD | a value to the driver (or writes output) |
| Evaluation | lazy - only recorded in the lineage | eager - executes the lineage now |
| Launches a Spark job? | no | yes, one or more |
| Examples | `map`, `filter`, `flatMap`, `mapValues`, `reduceByKey`, `join`, `sortBy` | `count`, `collect`, `reduce`, `first`, `take`, `sum`, `saveAsTextFile` |
| Sub-types | **narrow** (each output partition depends on one input partition, no data movement) / **wide** (needs a shuffle) | - |

The program runs three transformations and four actions while a `SparkListener` counts the jobs each one launches:

```text
  Live demonstration (jobs counted by a SparkListener registered on the SparkContext):
  +------+---------------------------------------------+-----------------------+--------------------------+------+-------+
  | Step | Code                                        | Type                  | What came back           | Jobs |    ms |
  +------+---------------------------------------------+-----------------------+--------------------------+------+-------+
  | T1   | students.map(s => (s.department, s.marks))  | Narrow transformation | new MapPartitionsRDD[23] |    0 |   7.5 |
  | T2   | deptMarks.filter(_._2 >= 60)                | Narrow transformation | new MapPartitionsRDD[24] |    0 |  11.5 |
  | T3   | strong.mapValues(_ => 1).reduceByKey(_ + _) | Wide transformation   | new ShuffledRDD[26]      |    0 |  30.3 |
  | A1   | strongPerDept.count()                       | Action                | Long = 5                 |    1 | 176.8 |
  | A2   | strongPerDept.collect()                     | Action                | Array of 5 pairs         |    1 |  84.4 |
  | A3   | strong.first()                              | Action                | (Economics, 70.00)       |    1 |  43.8 |
  | A4   | strong.values.sum()                         | Action                | Double = 3612.55         |    1 |  51.3 |
  +------+---------------------------------------------+-----------------------+--------------------------+------+-------+
  A2 result - students with marks >= 60 per department: Chemistry=11, Economics=13, English=6, Mathematics=9, Physics=11

  * T1-T3 returned immediately and launched 0 jobs: each only created a new RDD object that
    remembers its parent and the function to apply. Even T3, a wide transformation that will need a
    shuffle, did no work.
```

T1-T3 launch **0 jobs**: each only creates a new RDD object that remembers its parent and the function to apply.
Even T3, a wide transformation that will need a shuffle, does no work at this point. Every action launches a job.

### Task 5 - Lazy evaluation

Three chained transformations are defined. An accumulator inside `map()` counts how many times the function body
really executes.

```text
    val upperNames  = students.map { s => mapCalls.add(1); s.copy(name = s.name.toUpperCase) }
    val seniors     = upperNames.filter(_.semester >= 4)
    val seniorMarks = seniors.map(s => (s.department, s.marks))

  Time taken to define all three : 16.39 ms
  Spark jobs launched            : 0
  map() function executions      : 0
  > Nothing has been computed. Spark has only recorded the plan (the lineage) shown below:
    (4) seniorMarksRDD MapPartitionsRDD[30] at map at StudentPerformanceAnalysis.scala:310 []
     |  seniorsRDD MapPartitionsRDD[29] at filter at StudentPerformanceAnalysis.scala:309 []
     |  upperNamesRDD MapPartitionsRDD[28] at map at StudentPerformanceAnalysis.scala:308 []
     |  studentsRDD ParallelCollectionRDD[0] at parallelize at StudentPerformanceAnalysis.scala:133 []
```

Then actions are called one after another:

```text
  +---+----------------------------+--------+------+------------+------------+-----------------------------------------+
  | # | Code                       | Result | Jobs | map() runs | Total runs | What it shows                           |
  +---+----------------------------+--------+------+------------+------------+-----------------------------------------+
  | 1 | seniorMarks.count()        | 63     |    1 |        131 |        131 | lineage runs; each record mapped once   |
  | 2 | seniorMarks.count()        | 63     |    1 |        131 |        262 | not cached: recomputed from the source  |
  | 3 | seniorMarks.cache()        | marked |    0 |          0 |        262 | cache() is lazy too: only marks the RDD |
  | 4 | seniorMarks.count()        | 63     |    1 |        131 |        393 | computed again and stored in memory     |
  | 5 | seniorMarks.count()        | 63     |    1 |          0 |        393 | read from memory: map() not executed    |
  | 6 | seniorMarks.take(3).length | 3      |    1 |          0 |        393 | read from memory                        |
  +---+----------------------------+--------+------+------------+------------+-----------------------------------------+

  * Pipelining: the job of action 1 had 1 stage(s) with 4 task(s). map -> filter -> map are narrow
    transformations, so each task streamed its records through all three functions in one pass
    without materialising the intermediate RDDs.
```

What this shows:

* **Defining transformations does nothing.** After step 1, zero jobs have run and `map()` has executed 0 times.
* **The first action runs the whole lineage.** `map()` executes once per record (131).
* **Without caching, every action recomputes from the source.** The second `count()` runs `map()` another 131 times.
* **`cache()` is itself lazy.** It only marks the RDD; the data is stored during the next action.
* **Cached data is reused.** Later actions read from memory and `map()` no longer runs (the total stays at 393).
* **Pipelining.** `map -> filter -> map` ran as one stage of 4 tasks; each task streams its records through all
  three functions without materialising the intermediate RDDs.
* **The exception: `sortBy`.** It is a transformation, yet defining it launches one small job, because its
  `RangePartitioner` must sample the data to choose partition boundaries. The sort itself still waits for an action:

```text
  > sortBy is a transformation, yet defining it launched 1 job(s). Its RangePartitioner must first
    sample the data to choose the partition boundaries. The sort itself still waits for an action:
    byMarks.first() = STU045 with 90.00 marks.
```

### Task 6 - The DAG generated by Spark

When an action is called, Spark's **DAGScheduler** walks the lineage backwards from the final RDD and cuts it into
**stages** at every shuffle (wide) dependency. Narrow dependencies stay in the same stage and are pipelined. Each stage
runs **one task per partition**. The last stage of a job is the **ResultStage**; all earlier ones are
**ShuffleMapStages**, which write shuffle files for the next stage to read.

**How to read `toDebugString`:** `(4)` is the number of partitions; each deeper indentation starting with `+-` is a
shuffle boundary (a new stage); lines starting with `|` belong to the same stage.

#### DAG 1 - average marks per department: `map -> reduceByKey -> mapValues`

```text
  deptAverage.toDebugString:
    (4) deptAverageRDD MapPartitionsRDD[38] at mapValues at StudentPerformanceAnalysis.scala:383 []
     |  ShuffledRDD[37] at reduceByKey at StudentPerformanceAnalysis.scala:382 []
     +-(4) MapPartitionsRDD[36] at map at StudentPerformanceAnalysis.scala:381 []
        |  studentsRDD ParallelCollectionRDD[0] at parallelize at StudentPerformanceAnalysis.scala:133 []

  Stages of the job launched by deptAverage.collect():
    Job 23 (2 stage(s) in its DAG)
      Stage 31  ShuffleMapStage   4 tasks   EXECUTED                        [map at StudentPerformanceAnalysis.scala:381]
                RDDs pipelined in this stage: studentsRDD[0] -> MapPartitionsRDD[36]
      Stage 32  ResultStage       4 tasks   EXECUTED                        [collect at StudentPerformanceAnalysis.scala:388]
                RDDs pipelined in this stage: ShuffledRDD[37] -> deptAverageRDD[38]
    Result: Chemistry=59.42, Economics=59.30, English=54.44, Mathematics=60.30, Physics=58.64

  A second action on the same RDD, deptAverage.count():
    Job 24 (2 stage(s) in its DAG)
      Stage 33  ShuffleMapStage   4 tasks   SKIPPED (shuffle output reused) [map at StudentPerformanceAnalysis.scala:381]
                RDDs pipelined in this stage: studentsRDD[0] -> MapPartitionsRDD[36]
      Stage 34  ResultStage       4 tasks   EXECUTED                        [count at StudentPerformanceAnalysis.scala:392]
                RDDs pipelined in this stage: ShuffledRDD[37] -> deptAverageRDD[38]
  > The ShuffleMapStage was SKIPPED: the shuffle files written by the previous job were still on the
    executors' local disks, so Spark reused them and ran only the ResultStage (shown as a grey
    'skipped' stage in the Spark UI).
```

`reduceByKey` splits the job into **2 stages**: Stage 31 (`parallelize -> map`, writes shuffle files) and Stage 32
(`reduceByKey -> mapValues`, reads them). When a **second action** runs on the same RDD, Spark finds the shuffle files
from the previous job still on disk, so the map stage is **skipped** and only the ResultStage runs.

| Job 23 - first action (2 stages) | Job 24 - second action (map stage skipped) |
|---|---|
| ![Job 23 DAG](docs/images/03_task6_job23_dag1_two_stages.png) | ![Job 24 DAG](docs/images/04_task6_job24_dag1_skipped_stage.png) |

#### DAG 2 - students above their department's average: `map -> join -> filter`

```text
  aboveAverage.toDebugString:
    (4) aboveDeptAverageRDD MapPartitionsRDD[43] at filter at StudentPerformanceAnalysis.scala:402 []
     |  MapPartitionsRDD[42] at join at StudentPerformanceAnalysis.scala:401 []
     |  MapPartitionsRDD[41] at join at StudentPerformanceAnalysis.scala:401 []
     |  CoGroupedRDD[40] at join at StudentPerformanceAnalysis.scala:401 []
     +-(4) studentsByDeptRDD MapPartitionsRDD[39] at map at StudentPerformanceAnalysis.scala:399 []
     |  |  studentsRDD ParallelCollectionRDD[0] at parallelize at StudentPerformanceAnalysis.scala:133 []
     |  deptAverageRDD MapPartitionsRDD[38] at mapValues at StudentPerformanceAnalysis.scala:383 []
     |  ShuffledRDD[37] at reduceByKey at StudentPerformanceAnalysis.scala:382 []
     +-(4) MapPartitionsRDD[36] at map at StudentPerformanceAnalysis.scala:381 []
        |  studentsRDD ParallelCollectionRDD[0] at parallelize at StudentPerformanceAnalysis.scala:133 []

  Stages of the job launched by aboveAverage.count():
    Job 25 (3 stage(s) in its DAG)
      Stage 35  ShuffleMapStage   4 tasks   EXECUTED                        [map at StudentPerformanceAnalysis.scala:399]
                RDDs pipelined in this stage: studentsRDD[0] -> studentsByDeptRDD[39]
      Stage 36  ShuffleMapStage   4 tasks   SKIPPED (shuffle output reused) [map at StudentPerformanceAnalysis.scala:381]
                RDDs pipelined in this stage: studentsRDD[0] -> MapPartitionsRDD[36]
      Stage 37  ResultStage       4 tasks   EXECUTED                        [count at StudentPerformanceAnalysis.scala:407]
                RDDs pipelined in this stage: ShuffledRDD[37] -> deptAverageRDD[38] -> CoGroupedRDD[40] -> MapPartitionsRDD[41] -> MapPartitionsRDD[42] -> aboveDeptAverageRDD[43]
  > 52 students scored above their own department's average. The join needed only ONE new shuffle:
    deptAverageRDD was already hash-partitioned by department (by reduceByKey), so Spark kept that
    side in place (narrow dependency) and shuffled only studentsByDeptRDD. The old reduceByKey stage
    was skipped again.
  > Graphical DAG: run with --keep-alive and open the Spark UI -> Jobs -> select a job -> 'DAG
    Visualization' (screenshots of this run are in docs/images).
```

![Job 25 DAG - join](docs/images/05_task6_job25_dag2_join.png)

The join needs only **one new shuffle**. `deptAverageRDD` was already hash-partitioned by department by
`reduceByKey`, so Spark keeps that side in place (a narrow, one-to-one dependency into the `CoGroupedRDD`) and
shuffles only `studentsByDeptRDD` (Stage 35). Stage 36, the old `reduceByKey` map stage, is skipped again. Inside the
ResultStage (Stage 37) all remaining operations are pipelined:

<img src="docs/images/06_task6_stage37_join_result_stage_dag.png" alt="Stage 37 DAG" width="420">

> The two parent stages of the join are created in no fixed order, so on another run their IDs (35 and 36) may be
> swapped. The structure of the DAG is always the same.

Other screenshots: [list of all jobs of the run](docs/images/01_spark_ui_jobs.png) and the
[single-stage job of Task 5](docs/images/02_task5_job16_single_stage_pipelining.png) (`map -> filter -> map` pipelined
into one stage).

---

## 6. Task 7 - How Spark distributes the processing across the cluster

### The components

* **Driver** - the process running `main()`. It owns the `SparkContext`, builds the lineage graph, turns actions into
  jobs, and schedules their tasks.
* **Cluster manager** - allocates resources: Spark Standalone, Hadoop YARN, Kubernetes, or (here) **local mode**.
* **Executors** - JVM processes on the worker nodes. Each executor has a number of **task slots** (cores), runs tasks,
  keeps cached partitions in memory and writes shuffle files to its local disk.
* **Partitions** - an RDD is split into partitions, and a partition is the unit of parallelism: one task processes one
  partition. `sc.parallelize(students, 4)` creates 4 partitions.

### What happens for every action

1. The action submits a **job** to the **DAGScheduler**.
2. The DAGScheduler splits the job's lineage into **stages** at shuffle boundaries (Task 6).
3. Each stage becomes a **task set** with one task per partition. Every task carries the serialized functions of its
   stage (for example `map` + `filter` + `map`).
4. The **TaskScheduler** sends the tasks to executors with free slots. It prefers executors that already hold the
   partition's data (**data locality**: `PROCESS_LOCAL` > `NODE_LOCAL` > `RACK_LOCAL` > `ANY`).
5. Executors run the tasks **in parallel**. For a **shuffle**, each map-side task writes its output into one bucket per
   reduce partition, chosen by the key's hash. Each reduce-side task then fetches its bucket from every map task over
   the network. This is what guarantees that all records with the same key meet in the same task.
6. Results of the final stage go back to the driver (`collect`, `count`, `reduce`) or are written to storage
   (`saveAsTextFile`).
7. **Fault tolerance:** if an executor is lost, Spark recomputes only the lost partitions from the lineage. No
   replication of the data is needed.

### Evidence from this run

In `local[4]` mode, the driver and a single executor run in one JVM, and 4 worker threads act as 4 cores. The
4 partitions are processed by 4 parallel tasks, each on its own contiguous slice of the 131 students:

```text
  Master URL         : local[4]
  Deployment         : local mode: driver + one executor in a single JVM, worker threads act as cores
  Executors          : localhost:35679
  Task slots (cores) : 4
  Partitions of RDD  : 4

--- Which task processed which partition          mapPartitionsWithIndex + TaskContext -------------
  +-----------+---------+---------------+----------+---------+------------------------------------------------------------------+
  | Partition | Records | Student IDs   | Executor | Task ID | Thread that ran the task                                         |
  +-----------+---------+---------------+----------+---------+------------------------------------------------------------------+
  |         0 |      32 | STU001-STU032 | driver   |     131 | Executor task launch worker for task 0.0 in stage 38.0 (TID 131) |
  |         1 |      33 | STU033-STU065 | driver   |     132 | Executor task launch worker for task 1.0 in stage 38.0 (TID 132) |
  |         2 |      33 | STU066-STU098 | driver   |     133 | Executor task launch worker for task 2.0 in stage 38.0 (TID 133) |
  |         3 |      33 | STU099-STU131 | driver   |     134 | Executor task launch worker for task 3.0 in stage 38.0 (TID 134) |
  +-----------+---------+---------------+----------+---------+------------------------------------------------------------------+
  > This collect() launched 1 job with 1 stage of 4 tasks - one task per partition - which ran in
    parallel on the executor's 4 task slots. parallelize() cut the 131 records into contiguous
    slices, so each task processed only its own subset of students.
```

The shuffle routing of `reduceByKey` with a `HashPartitioner(4)` - partition = `nonNegativeMod(key.hashCode, 4)`:

```text
  +------------------+--------------+----------------+------------------------+----------+
  | Department (key) | key.hashCode | hashCode mod 4 | Partition it landed in | Students |
  +------------------+--------------+----------------+------------------------+----------+
  | Chemistry        |  -1607036796 |              0 |                      0 |       28 |
  | Economics        |   -732012802 |              2 |                      2 |       32 |
  | English          |     60895824 |              0 |                      0 |       21 |
  | Mathematics      |   1501363638 |              2 |                      2 |       23 |
  | Physics          |   1078558247 |              3 |                      3 |       27 |
  +------------------+--------------+----------------+------------------------+----------+
  > During a shuffle every map-side task writes its records into one bucket per reduce partition
    (chosen by the key's hash), and every reduce-side task fetches its bucket from all map tasks.
    That guarantees all records of one department meet in the same task, which is what makes
    reduceByKey / join correct.
```

On a real cluster the same code runs unchanged. With, for example,
`spark-submit --master yarn --num-executors 3 --executor-cores 2`, the 4 tasks of a stage would be spread over
3 executors on different machines (6 slots in total). Only the scheduling of the tasks changes; the program does not.

---

## 7. Troubleshooting

| Problem | Cause and fix |
|---|---|
| `IllegalAccessError: ... cannot access class sun.nio.ch.DirectBuffer` | Spark 3.x on JDK 17+ was started without its module options (for example with IntelliJ's Run button). Use `sbt run` or `spark-submit`, or copy the `--add-opens` options from `build.sbt` into the run configuration's VM options. |
| `Did not find winutils.exe` / `HADOOP_HOME is unset` (Windows) | Harmless warning in local mode. The program reads the dataset with plain Scala I/O and writes no files through Hadoop, so winutils is not needed. |
| `Dataset not found at ...` | Run from the project root, or pass the dataset path as the first argument. |
| Spark UI is on port 4041 instead of 4040 | Another Spark application already uses port 4040; Spark moves to the next free port. Use the URL printed at start-up. |
| Unsupported class file / Java errors | Use JDK 11 or 17 (Spark 3.5 supports JDK 8, 11 and 17). |

---

## 8. References

1. Hussain, S. (2018). *Student Academics Performance* [Dataset]. UCI Machine Learning Repository. https://doi.org/10.24432/C50W30
2. Hussain, S., Dahan, N. A., Ba-Alwi, F. M., & Ribata, N. (2018). Educational Data Mining and Analysis of Students'
   Academic Performance Using WEKA. *Indonesian Journal of Electrical Engineering and Computer Science*, 9(2), 447-459.
   https://doi.org/10.11591/ijeecs.v9.i2.pp447-459
3. Apache Spark 3.5 - RDD Programming Guide. https://spark.apache.org/docs/3.5.1/rdd-programming-guide.html
4. Apache Spark 3.5 - Cluster Mode Overview. https://spark.apache.org/docs/3.5.1/cluster-overview.html
