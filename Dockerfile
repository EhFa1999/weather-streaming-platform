# ---- build stage -------------------------------------------------------------
FROM maven:3.9.9-eclipse-temurin-21 AS build
WORKDIR /build
COPY pom.xml .
RUN mvn -B -q dependency:go-offline
COPY src ./src
RUN mvn -B -q -DskipTests package

# ---- runtime stage -----------------------------------------------------------
FROM eclipse-temurin:21-jre
RUN groupadd --system app && useradd --system --gid app --no-create-home app
WORKDIR /app
COPY --from=build /build/target/weather-producer.jar /app/weather-producer.jar
COPY docker/healthcheck.sh /app/healthcheck.sh
RUN chmod +x /app/healthcheck.sh
USER app

ENV JAVA_OPTS="-XX:MaxRAMPercentage=75"
EXPOSE 8089
# `exec` makes the JVM PID 1 so SIGTERM triggers the graceful-shutdown hook
ENTRYPOINT ["sh", "-c", "exec java $JAVA_OPTS -jar /app/weather-producer.jar"]
