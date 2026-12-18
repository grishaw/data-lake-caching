#!/usr/bin/env bash
# Builds the paper's code (repo root, unchanged) and then the evaluation jar, which calls its cache classes. Inside the container only.
set -eu
rm -rf /tmp/original && mkdir /tmp/original && cp -r /work/src /work/pom.xml /tmp/original/
cd /tmp/original
# the paper's pom needs a JDK 11 compiler; the output stays Java 8 bytecode
JAVA_HOME=$(ls -d /usr/lib/jvm/java-11-openjdk-*) mvn -q -B -DskipTests install
cd /work/eval
mvn -q -B -DskipTests package
java -cp "target/pcc-eval.jar:/opt/spark/jars/*" cloud.CacheStore
sha256sum target/pcc-eval.jar
