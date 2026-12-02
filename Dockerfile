# Build and unit-test with Maven, then run on a slim JRE. No local JDK needed.
FROM maven:3.9-eclipse-temurin-17 AS build
WORKDIR /src
COPY pom.xml .
RUN mvn -q dependency:go-offline
COPY src ./src
RUN mvn -q package

FROM eclipse-temurin:17-jre
WORKDIR /app
COPY --from=build /src/target/simple-kafka.jar app.jar
ENTRYPOINT ["java", "-jar", "app.jar"]
