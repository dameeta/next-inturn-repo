# Guided Lab: Scala Essentials for Spark

**Format:** Instructor walkthrough — read each step, run the code, check the "checkpoint" before moving on.

**Sample dataset (used throughout):** a small employee roster.

```scala
case class Employee(name: String, dept: String, salary: Int, city: String)

val employees: Vector[Employee] = Vector(
  Employee("Asha",   "Engineering", 95000, "Hyderabad"),
  Employee("Rahul",  "Engineering", 88000, "Bengaluru"),
  Employee("Meera",  "Sales",       62000, "Hyderabad"),
  Employee("Vikram", "Sales",       71000, "Mumbai"),
  Employee("Priya",  "Marketing",   58000, "Bengaluru"),
  Employee("Karan",  "Engineering", 102000,"Mumbai")
)
```

Paste this into a `worksheet.sc` file or `sbt console` / `scala` REPL and keep it around — every step below builds on it.

---

## Step 1 — `Vector`

`Vector` is Scala's default general-purpose immutable sequence. Think of it as the "safe default" collection: fast, indexed, immutable.

```scala
val names: Vector[String] = employees.map(_.name)
// Vector(Asha, Rahul, Meera, Vikram, Priya, Karan)

val topPaid = employees.filter(_.salary > 80000)
```

**Why `Vector` and not `List` or `Array`?**

| Collection | Random access | Prepend/append | Mutability |
|---|---|---|---|
| `List` | O(n) | O(1) prepend, O(n) append | immutable |
| `Vector` | ~O(1) (effectively constant) | ~O(1) both ends | immutable |
| `Array` | O(1) | resize needed | **mutable** |

`Vector` is the go-to when you don't know your access pattern in advance and want immutability. Spark's own APIs mostly hide this from you (you work with `Dataset`/`RDD`), but your *driver-side* logic — building configs, collecting small results, prepping test data — is exactly where `Vector` shows up.

**Checkpoint:** run `employees.take(2)` and `employees.reverse` — both return new `Vector`s; `employees` itself never changes.

---

## Step 2 — `for` comprehensions and `yield`

A `for` comprehension is sugar over `map`, `flatMap`, and `withFilter`. `yield` is what turns it from a loop into an expression that *produces* a new collection.

```scala
// Without yield: just iterates, produces Unit (a loop, for side effects)
for (e <- employees) println(e.name)

// With yield: builds a new Vector
val raises: Vector[Employee] = for (e <- employees) yield {
  if (e.dept == "Engineering") e.copy(salary = e.salary + 5000) else e
}
```

Multiple generators + a filter (`if`) — this is the pattern you'll use constantly when reshaping tabular data by hand:

```scala
val engineersInHyderabadOrMumbai: Vector[String] =
  for {
    e <- employees
    if e.dept == "Engineering"
    if e.city == "Hyderabad" || e.city == "Mumbai"
  } yield e.name
// Vector(Asha, Karan)
```

Under the hood that desugars to:

```scala
employees
  .withFilter(e => e.dept == "Engineering")
  .withFilter(e => e.city == "Hyderabad" || e.city == "Mumbai")
  .map(e => e.name)
```

This matters because it's *exactly* the mental model for a Spark DataFrame pipeline: `.filter(...).filter(...).select(...)`. Learning `for`/`yield` well makes reading Spark transformation chains much more natural.

**Nested `for`/`yield` (a cross-join-like example):**

```scala
val depts = Vector("Engineering", "Sales")
val cities = Vector("Hyderabad", "Mumbai")

val pairs: Vector[(String, String)] =
  for {
    d <- depts
    c <- cities
  } yield (d, c)
// Vector((Engineering,Hyderabad), (Engineering,Mumbai), (Sales,Hyderabad), (Sales,Mumbai))
```

**Checkpoint:** rewrite `engineersInHyderabadOrMumbai` using `.filter(...).filter(...).map(...)` directly, with no `for`/`yield`, and confirm you get the same result.

---

## Step 3 — `val` vs `lazy val`

```scala
val eager: Int = { println("computing eager"); 42 }
// prints "computing eager" immediately, at the point of definition

lazy val delayed: Int = { println("computing delayed"); 99 }
// prints nothing yet
println("before touching delayed")
println(delayed)   // NOW it prints "computing delayed", then 99
println(delayed)   // second access: no print, cached value reused
```

Key differences:

| | `val` | `lazy val` |
|---|---|---|
| When evaluated | immediately, at definition | on first use |
| Evaluated more than once? | no (already has a value) | no (cached after first use) |
| Typical use | simple values, cheap computation | expensive computation you might not need, or values with initialization-order dependencies |

**Applied to our dataset — a realistic case:**

```scala
class PayrollReport(data: Vector[Employee]) {
  lazy val totalPayroll: Int = {
    println("Computing total payroll (expensive-ish)...")
    data.map(_.salary).sum
  }
}

val report = new PayrollReport(employees)   // nothing computed yet
println("Report object created")
println(report.totalPayroll)                // computed now, and only now
println(report.totalPayroll)                // reused, not recomputed
```

Why this matters for Spark: Spark transformations (`map`, `filter`, `select`, ...) are themselves **lazy** — nothing runs until an *action* like `.collect()`, `.count()`, or `.show()` is called. `lazy val` is Scala's native version of the same idea, and understanding it in plain Scala first makes Spark's lazy execution model click much faster instead of feeling like magic.

**Checkpoint:** add a second `lazy val` to `PayrollReport` that depends on `totalPayroll` (e.g., `lazy val averageSalary`), and confirm the print statement for `totalPayroll` only fires once even though `averageSalary` uses it.

---

## Step 4 — Traits

A `trait` is Scala's tool for defining shared behavior/interface that classes can mix in — like a Java interface, but it can also hold concrete method implementations and state.

```scala
trait Reportable {
  def summary: String                 // abstract — must be implemented
  def printSummary(): Unit = println(summary)   // concrete — reused as-is
}

trait Filterable[A] {
  def data: Vector[A]
  def where(pred: A => Boolean): Vector[A] = data.filter(pred)
}

class Roster(val data: Vector[Employee]) extends Reportable with Filterable[Employee] {
  def summary: String = s"${data.length} employees, total payroll ${data.map(_.salary).sum}"
}

val roster = new Roster(employees)
roster.printSummary()                       // from Reportable
roster.where(_.dept == "Sales")              // from Filterable
```

**Why traits over inheritance-heavy Java-style design?** You can mix in *multiple* traits (unlike single class inheritance), so behavior composes:

```scala
class SalesRoster(val data: Vector[Employee])
  extends Reportable with Filterable[Employee] {
  def summary: String = "Sales-only roster"
}
```

This maps directly onto how Spark's own libraries are structured — e.g., `Serializable`, `Product` (which every `case class` gets for free), and various Spark ML/Encoder traits are all mixed in rather than inherited from a single rigid hierarchy.

**Checkpoint:** write a `trait Sortable[A]` with a `def sortedBy[B: Ordering](f: A => B): Vector[A]` and mix it into `Roster`.

---

## Step 5 — Bringing it into Spark: same dataset, three languages

Now take `employees` and do the classic aggregation: **average salary per department**, engineering only, sorted descending. Here's the *same* logic in Scala, Python, and Java, side by side.

### Scala (Spark)

```scala
import org.apache.spark.sql.{SparkSession, functions => F}

val spark = SparkSession.builder().appName("Lab").master("local[*]").getOrCreate()
import spark.implicits._

val df = employees.toDF()   // Vector[Employee] -> DataFrame directly, because Employee is a case class

val result = df
  .filter($"dept" === "Engineering")
  .groupBy($"dept")
  .agg(F.avg($"salary").alias("avgSalary"))
  .orderBy(F.desc("avgSalary"))

result.show()
```

### Python (PySpark)

```python
from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("Lab").master("local[*]").getOrCreate()

data = [
    ("Asha", "Engineering", 95000, "Hyderabad"),
    ("Rahul", "Engineering", 88000, "Bengaluru"),
    ("Karan", "Engineering", 102000, "Mumbai"),
]
df = spark.createDataFrame(data, ["name", "dept", "salary", "city"])

result = (
    df.filter(df.dept == "Engineering")
      .groupBy("dept")
      .agg(F.avg("salary").alias("avgSalary"))
      .orderBy(F.desc("avgSalary"))
)
result.show()
```

### Java (Spark)

```java
import org.apache.spark.sql.*;
import static org.apache.spark.sql.functions.*;
import java.util.Arrays;

SparkSession spark = SparkSession.builder().appName("Lab").master("local[*]").getOrCreate();

Dataset<Row> df = spark.createDataFrame(
    Arrays.asList(
        RowFactory.create("Asha", "Engineering", 95000, "Hyderabad"),
        RowFactory.create("Rahul", "Engineering", 88000, "Bengaluru"),
        RowFactory.create("Karan", "Engineering", 102000, "Mumbai")
    ),
    new StructType()
        .add("name", DataTypes.StringType)
        .add("dept", DataTypes.StringType)
        .add("salary", DataTypes.IntegerType)
        .add("city", DataTypes.StringType)
);

Dataset<Row> result = df
    .filter(col("dept").equalTo("Engineering"))
    .groupBy("dept")
    .agg(avg("salary").alias("avgSalary"))
    .orderBy(desc("avgSalary"));

result.show();
```

**Notice** what changed and what didn't:
- The Spark *API calls* (`filter`, `groupBy`, `agg`, `orderBy`) are nearly identical across all three — that's Spark's DataFrame API being language-agnostic by design.
- What differs is the *host language ceremony*: Java needs `RowFactory`, explicit `StructType`, more verbose lambdas-as-`Column` expressions. Python needs no case class equivalent (dicts/tuples). Scala gets `case class` → `toDF()` conversion basically for free, because of the traits (`Product`, `Serializable`) every case class already mixes in from Step 4.

---

## Step 6 — Scala vs Python vs Java for Spark: the actual trade-offs

| Dimension | Scala | Python (PySpark) | Java |
|---|---|---|---|
| Native to Spark | Yes — Spark itself is written in Scala; new features land here first | Wraps the JVM API via py4j; occasional lag on newest features | Full JVM access, same core API as Scala, but far more boilerplate |
| Performance (UDFs) | Runs on JVM, no serialization tax for UDFs | Row-by-row UDFs cross the JVM↔Python boundary and are noticeably slower unless you use pandas UDFs / Arrow | JVM-native, same speed as Scala for UDFs |
| Conciseness | High — case classes, `for`/`yield`, traits, pattern matching cut boilerplate a lot | High — dynamic typing, very readable for data-science-style code | Low — verbose, especially for schema/row construction (see Step 5) |
| Ecosystem fit | Best access to Spark internals, Catalyst/Tungsten optimizations, Structured Streaming edge cases | Best access to the broader Python data/ML ecosystem (pandas, scikit-learn, PyTorch) | Best when embedding Spark inside a larger existing Java enterprise codebase |
| Type safety | Strong static typing catches schema mismatches at compile time (`Dataset[T]`) | Dynamic — schema errors often surface only at runtime | Strong static typing, same benefit as Scala, at the cost of verbosity |
| Learning curve for this lab's concepts | `for`/`yield`, `lazy val`, traits map directly onto Spark's lazy DAG execution and DataFrame API composition | No equivalent concepts to learn — Python doesn't have `lazy val`/traits, so the "why is Spark lazy" intuition has to come from Spark docs alone | Interfaces (~traits) exist, but no `lazy val`, no `for`/`yield` sugar, no case classes |

**Rule of thumb used in practice:**
- **Scala** — when you're doing heavy custom logic, UDFs, or building low-level Spark pipelines/streaming jobs where performance matters.
- **Python** — when the team is primarily data science/ML and needs pandas/scikit-learn/PyTorch interop; UDF-heavy workloads should lean on pandas UDFs (vectorized) to close the performance gap.
- **Java** — when Spark has to live inside an existing large Java enterprise system and introducing Scala/Python as a new language isn't practical.

---

## Wrap-up exercise

Using only what's above, extend `employees` with 3 more rows of your own, then:

1. Use a `for`/`yield` with two `if` filters to get names of everyone earning over ₹70,000 in Bengaluru or Hyderabad.
2. Add a `lazy val highestPaid: Employee` to `PayrollReport` that finds `data.maxBy(_.salary)`, and prove (via a `println` inside it) that it only computes once.
3. Write one new `trait` with at least one concrete method, mix it into `Roster` alongside the two from Step 4.
4. Convert your extended `Vector[Employee]` to a Spark `DataFrame` and reproduce the Step 5 aggregation, but grouped by `city` instead of `dept`.

Work through it in order — each part reuses code from the step above it, same as the lab did.
