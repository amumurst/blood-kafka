//> using scala 3.6.4
//> using dep org.apache.avro:avro:1.12.0
// Java's pretty .avsc layout, for avro_avsc/pretty_tests.blood: scala avsc-pretty.scala -- FILE.avsc...
// Prints Schema.toString(true) for each file; avro.avsc.pretty must give the same text.
import org.apache.avro.Schema

@main def avscPretty(files: String*) =
  for f <- files do
    println(new Schema.Parser().parse(new java.io.File(f)).toString(true))
