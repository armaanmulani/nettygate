FROM eclipse-temurin:21-jre-jammy

RUN useradd --system --uid 1001 nettygate
WORKDIR /app

COPY gateway-core/target/gateway-core-0.1.0-SNAPSHOT.jar /app/gateway-core.jar

RUN chown -R nettygate:nettygate /app
USER nettygate

EXPOSE 8000 8081

ENTRYPOINT ["java", \
  "-XX:+UseZGC", \
  "-XX:+ZGenerational", \
  "-XX:MaxRAMPercentage=75.0", \
  "-Dio.netty.leakDetection.level=DISABLED", \
  "-jar", "/app/gateway-core.jar"]
