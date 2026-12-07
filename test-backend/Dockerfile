FROM eclipse-temurin:21-jre-alpine
WORKDIR /app
COPY target/test-backend-*.jar app.jar
EXPOSE 9001
ENTRYPOINT ["java", "-XX:+UseG1GC", "-Xms128m", "-Xmx256m", "-jar", "app.jar"]