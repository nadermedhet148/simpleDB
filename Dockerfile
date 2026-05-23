# ---------- Stage 1: Build ----------
FROM maven:3.9-eclipse-temurin-21 AS build

WORKDIR /app

# Cache dependencies first
COPY pom.xml .
RUN mvn dependency:go-offline -B

# Copy source and build the fat JAR
COPY src ./src
RUN mvn clean package -DskipTests -B

# ---------- Stage 2: Runtime ----------
FROM eclipse-temurin:21-jre

WORKDIR /app

COPY --from=build /app/target/jsondb-1.0-SNAPSHOT-jar-with-dependencies.jar /app/jsondb.jar

# Default data directory
RUN mkdir -p /app/data

# Expose TCP and HTTP ports
EXPOSE 5001 8080

ENTRYPOINT ["java", "-jar", "/app/jsondb.jar"]
CMD ["--port", "5001", "--http-port", "8080", "--data-dir", "/app/data"]
