package bda.assignment1

/**
 * TASK 1 - Entity class.
 *
 * One academic record of a student. It is a Scala case class, which gives us:
 *   - immutable fields (safe to share between parallel tasks),
 *   - java.io.Serializable for free (Spark must serialise objects to ship them to executors),
 *   - structural equals / hashCode / toString (useful when grouping, de-duplicating and printing).
 *
 * @param studentId  unique identifier, e.g. "STU001"
 * @param name       student name
 * @param department academic department the student belongs to
 * @param semester   current semester (1 - 6 for a three-year degree programme)
 * @param marks      final marks out of 100
 */
case class Student(
  studentId: String,
  name: String,
  department: String,
  semester: Int,
  marks: Double
)

object Student {

  /**
   * Associative and commutative "pick the better student" function, usable with RDD.reduce.
   * Higher marks win; on equal marks the smaller student ID wins.
   */
  def better(a: Student, b: Student): Student =
    if (a.marks > b.marks || (a.marks == b.marks && a.studentId <= b.studentId)) a else b
}
