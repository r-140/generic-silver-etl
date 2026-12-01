#!/usr/bin/env bash
set -euo pipefail

spark_version=4.0.2
spark_root="${TMPDIR:-/tmp}"
spark_home="$spark_root/spark-${spark_version}-bin-hadoop3"
if [[ ! -x "$spark_home/bin/spark-submit" ]]; then
  curl -fsSL "https://archive.apache.org/dist/spark/spark-${spark_version}/spark-${spark_version}-bin-hadoop3.tgz" |
    tar -xz -C "$spark_root"
fi

sbt package
exec "$spark_home/bin/spark-submit" \
  --class etl.bootstrap.Main \
  --driver-java-options "-Dlog4j.configurationFile=file:$PWD/src/main/resources/log4j2.properties" \
  --repositories https://repo.maven.apache.org/maven2 \
  --exclude-packages org.scala-lang:scala-library \
  --packages org.scala-lang:scala3-library_3:3.3.4,org.apache.hadoop:hadoop-aws:3.4.1,org.postgresql:postgresql:42.7.4,com.lihaoyi:upickle_3:4.0.2 \
  target/scala-3.3.4/generic-silver-etl_3-0.1.0.jar
