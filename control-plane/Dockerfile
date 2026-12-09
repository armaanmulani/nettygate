FROM eclipse-temurin:21-jre-jammy

RUN useradd --system --uid 1001 nettygate
WORKDIR /app

COPY control-plane/target/control-plane-0.1.0-SNAPSHOT.jar /app/control-plane.jar

RUN chown -R nettygate:nettygate /app
USER nettygate

EXPOSE 8090

ENTRYPOINT ["java", \
  "-XX:+UseG1GC", \
  "-XX:MaxRAMPercentage=75.0", \
  "-jar", "/app/control-plane.jar"]
