# Image for a command-line tool (no Spring at runtime, so no layer extraction: one executable jar).
#   docker build -f infra/docker/tool.Dockerfile --build-arg MODULE=tools/invariant-checker -t tourledger/invariant-checker .
FROM eclipse-temurin:21-jre-alpine
ARG MODULE
RUN addgroup -S app && adduser -S -G app app
WORKDIR /app
COPY ${MODULE}/target/*.jar app.jar
USER app
ENTRYPOINT ["java", "-jar", "/app/app.jar"]
