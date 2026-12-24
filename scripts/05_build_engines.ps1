# Build the Flink and Kafka Streams jobs into engines\target\bd31-engines.jar using Maven inside Docker
# (no Java or Maven needed on Windows). The golden-vector test runs first: it checks that the Java query
# gives exactly the same output as the Spark query. First run downloads dependencies (several minutes).
$ErrorActionPreference = "Stop"
docker run --rm -v "${PWD}\engines:/work" -v bd31-m2:/root/.m2 -w /work maven:3.9-eclipse-temurin-11 mvn -B -q package
if ($LASTEXITCODE -ne 0) { throw "Maven build failed" }
Get-Item engines\target\bd31-engines.jar | Select-Object Name, Length
