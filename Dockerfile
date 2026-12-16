# The jar is built by CI (or infra/scripts/build-all.sh) before the image: the image build needs
# no Maven, no access to the private package registry, and no source code.
FROM eclipse-temurin:21-jre-alpine
RUN addgroup -S app && adduser -S app -G app
WORKDIR /app
COPY target/app.jar app.jar
USER app
EXPOSE 8083
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=75", "-XX:+UseZGC", "-XX:+ExitOnOutOfMemoryError", "-jar", "app.jar"]
