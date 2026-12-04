FROM eclipse-temurin:21-jre-alpine
WORKDIR /app

RUN addgroup -S appgroup && adduser -S appuser -G appgroup
COPY target/sis4-scaleout-1.0.0.jar app.jar
RUN chown appuser:appgroup app.jar

USER appuser
EXPOSE 8080

ENTRYPOINT ["java", "-XX:+UseG1GC", "-Xms192m", "-Xmx384m", "-XX:MaxMetaspaceSize=160m", "-jar", "app.jar"]
