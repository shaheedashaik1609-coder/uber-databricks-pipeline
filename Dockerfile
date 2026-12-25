# A repeatable place to lint and test. It does not run on Databricks:
# serverless compute there brings its own runtime.
FROM python:3.12-slim-bookworm

# Spark runs on the JVM, so PySpark needs Java 17 or later.
# Copying Java from its official image avoids a slow system package install.
ENV JAVA_HOME=/opt/java/openjdk
ENV PATH="${JAVA_HOME}/bin:${PATH}"
COPY --from=eclipse-temurin:17-jre-jammy $JAVA_HOME $JAVA_HOME

WORKDIR /app

# Dependencies first: Docker reuses this layer until the file changes.
COPY requirements-dev.txt .
RUN pip install --no-cache-dir -r requirements-dev.txt

COPY pyproject.toml .
COPY src ./src
COPY jobs ./jobs
COPY tests ./tests

RUN useradd --create-home app && chown -R app /app
USER app

CMD ["sh", "-c", "ruff check . && pytest -v"]
