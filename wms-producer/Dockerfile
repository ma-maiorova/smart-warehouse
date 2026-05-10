FROM eclipse-temurin:25-jre-alpine
WORKDIR /app
COPY target/wms-producer-1.0.0-SNAPSHOT.jar app.jar
EXPOSE 8080
ENTRYPOINT ["java", "-jar", "app.jar"]
