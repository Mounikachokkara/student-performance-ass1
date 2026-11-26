package bda.assignment1

import java.io.File

import scala.io.Source
import scala.util.Random

/**
 * Reads the UCI "Student Academics Performance" dataset (Sapfile1.arff, Hussain 2018) and turns
 * every record into a [[Student]] object.
 *
 * The source dataset is anonymised and stores performance as grade bands, so the mapping to the
 * Student entity is:
 *
 *   studentId  : generated from the record position         -> STU001, STU002, ...
 *   marks      : REAL, derived from two dataset attributes   -> 25% internal assessment (iap)
 *                                                               + 75% end-semester exam (esp)
 *                each band is replaced by the midpoint of its percentage range
 *                (bands defined in the dataset's source paper):
 *                  Best >= 80 -> 90.0 | Vg 60-80 -> 70.0 | Good 45-60 -> 52.5
 *                  Pass 30-45 -> 37.5 | Fail < 30 -> 15.0
 *   name       : pseudonym (real names were removed by the dataset authors);
 *                first name chosen consistently with the real gender attribute (ge)
 *   department : synthetic, assigned with a fixed random seed (not present in the dataset)
 *   semester   : synthetic, assigned with a fixed random seed (not present in the dataset)
 *
 * The fixed seed makes every run, on every machine, produce exactly the same students.
 */
object StudentDataLoader {

  /** One raw row of the ARFF file (only the attributes this assignment uses). */
  final case class SourceRecord(rowNumber: Int, gender: String, internalBand: String, endSemBand: String)

  /** A student together with the raw record it was built from (for traceability). */
  final case class LoadedStudent(source: SourceRecord, student: Student)

  val Departments: Vector[String] = Vector("Physics", "Chemistry", "Mathematics", "Economics", "English")
  val NumSemesters: Int           = 6
  val RandomSeed: Long            = 42L
  val InternalWeight: Double      = 0.25
  val EndSemWeight: Double        = 0.75

  /** Midpoint (in %) of each grade band used by the dataset. */
  val BandMidpoint: Map[String, Double] = Map(
    "Best" -> 90.0,
    "Vg"   -> 70.0,
    "Good" -> 52.5,
    "Pass" -> 37.5,
    "Fail" -> 15.0
  )

  private val MaleFirstNames = Vector(
    "Arjun", "Rahul", "Bikash", "Dhruba", "Pranjal", "Manash",
    "Rohit", "Ankur", "Nayan", "Kunal", "Sanjib", "Partha")
  private val FemaleFirstNames = Vector(
    "Priya", "Ananya", "Bornali", "Pallavi", "Rimjhim", "Debasmita",
    "Nandini", "Kangkana", "Juri", "Moushumi", "Sneha", "Tanvi")
  private val Surnames = Vector(
    "Bora", "Gogoi", "Saikia", "Baruah", "Kalita",
    "Deka", "Hazarika", "Phukan", "Das", "Sharma")

  /** Parses the ARFF file and creates one Student object per data row. */
  def load(path: String): Vector[LoadedStudent] = {
    val file = new File(path)
    require(file.isFile,
      s"Dataset not found at '${file.getAbsolutePath}'. Run from the project root or pass the dataset path as the first argument.")

    val lines = {
      val src = Source.fromFile(file, "UTF-8")
      try src.getLines().map(_.trim).toVector finally src.close()
    }

    // Header: "@ATTRIBUTE <name> {values}" lines, in column order.
    val attributeNames = lines
      .filter(_.toUpperCase.startsWith("@ATTRIBUTE"))
      .map(_.split("\\s+")(1).toLowerCase)
    def column(name: String): Int = {
      val idx = attributeNames.indexOf(name)
      require(idx >= 0, s"Attribute '$name' not found in ARFF header")
      idx
    }
    val (geIdx, iapIdx, espIdx) = (column("ge"), column("iap"), column("esp"))

    // Data section: everything after "@DATA", skipping blank lines and % comments.
    val dataStart = lines.indexWhere(_.equalsIgnoreCase("@DATA"))
    require(dataStart >= 0, "ARFF file has no @DATA section")
    val rows = lines.drop(dataStart + 1).filter(l => l.nonEmpty && !l.startsWith("%")).map(_.split(",").map(_.trim))

    val rng     = new Random(RandomSeed)
    var males   = 0
    var females = 0

    rows.zipWithIndex.map { case (cols, i) =>
      require(cols.length == attributeNames.length, s"Row ${i + 1} has ${cols.length} values, expected ${attributeNames.length}")
      val src = SourceRecord(i + 1, cols(geIdx), cols(iapIdx), cols(espIdx))

      val name =
        if (src.gender == "F") { val n = pseudonym(FemaleFirstNames, females); females += 1; n }
        else                   { val n = pseudonym(MaleFirstNames, males); males += 1; n }

      val student = Student(
        studentId  = f"STU${i + 1}%03d",
        name       = name,
        department = Departments(rng.nextInt(Departments.size)),
        semester   = 1 + rng.nextInt(NumSemesters),
        marks      = finalMarks(src.internalBand, src.endSemBand)
      )
      LoadedStudent(src, student)
    }
  }

  /** Weighted final marks (out of 100), rounded to 2 decimals. */
  def finalMarks(internalBand: String, endSemBand: String): Double = {
    def mid(band: String): Double =
      BandMidpoint.getOrElse(band, throw new IllegalArgumentException(s"Unknown grade band '$band'"))
    val raw = InternalWeight * mid(internalBand) + EndSemWeight * mid(endSemBand)
    BigDecimal(raw).setScale(2, BigDecimal.RoundingMode.HALF_UP).toDouble
  }

  /**
   * k-th unique "First Surname" pair for a gender. With f = k mod 12 and q = k / 12, the surname
   * index (k + q) mod 10 = (f + 13q) mod 10 = (f + 3q) mod 10. Because 3 and 10 are co-prime,
   * each first name gets 10 different surnames, so the first 120 students of a gender never repeat.
   */
  private def pseudonym(firstNames: Vector[String], k: Int): String = {
    val first   = firstNames(k % firstNames.size)
    val surname = Surnames((k + k / firstNames.size) % Surnames.size)
    s"$first $surname"
  }
}
