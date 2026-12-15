FROM eclipse-temurin:21-jdk AS build
WORKDIR /workspace

COPY mvnw pom.xml ./
COPY .mvn .mvn
COPY config config
COPY raft-core/pom.xml raft-core/
COPY raft-storage/pom.xml raft-storage/
COPY raft-transport/pom.xml raft-transport/
COPY kv-server/pom.xml kv-server/
COPY kv-client/pom.xml kv-client/
COPY chaos-tests/pom.xml chaos-tests/
COPY benchmarks/pom.xml benchmarks/

COPY raft-core/src raft-core/src
COPY raft-storage/src raft-storage/src
COPY raft-transport/src raft-transport/src
COPY kv-server/src kv-server/src
COPY kv-client/src kv-client/src
COPY chaos-tests/src chaos-tests/src
COPY benchmarks/src benchmarks/src

RUN chmod +x mvnw && ./mvnw -q -DskipTests -pl kv-server -am package

FROM eclipse-temurin:21-jre
WORKDIR /app
COPY --from=build /workspace/kv-server/target/kv-server-fat.jar /app/kv-server.jar

EXPOSE 9001 9100
ENTRYPOINT ["java", "-XX:+UseZGC", "-jar", "/app/kv-server.jar"]
