FROM maven:3.9.11-eclipse-temurin-17 AS build

WORKDIR /build

COPY pom.xml .
COPY src ./src

RUN mvn -B -ntp -DskipTests clean package \
    && test -s /build/target/tara-streaming-flink-1.0.0.jar

FROM flink:1.18.1-scala_2.12-java17

USER root

COPY --from=build \
    /build/target/tara-streaming-flink-1.0.0.jar \
    /opt/flink/usrlib/tara-streaming-flink.jar

COPY submit-job.sh \
    /opt/flink/usrlib/submit-job.sh

RUN chmod 755 /opt/flink/usrlib/submit-job.sh \
    && chown -R flink:flink /opt/flink/usrlib

USER flink
