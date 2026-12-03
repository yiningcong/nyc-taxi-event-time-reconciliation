#!/usr/bin/env bash
# Creates the isolated PyFlink environment and adds the Kafka connector to it.
# PyFlink 2.0.x ships wheels for Python 3.8-3.11 only, so the pyenv 3.11
# interpreter is used instead of the project's Python 3.12.
set -eu

cd "$(dirname "$0")/.."

# Keep the full output: it is the record of how this environment was built.
mkdir -p results/logs
exec > >(tee results/logs/setup_flink_env.log) 2>&1

FLINK_PYTHON="${FLINK_PYTHON:-$(pyenv prefix 3.11.8)/bin/python3.11}"
CONNECTOR_VERSION="4.0.1-2.0"
CONNECTOR="flink-sql-connector-kafka-${CONNECTOR_VERSION}.jar"
CONNECTOR_URL="https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/${CONNECTOR_VERSION}/${CONNECTOR}"

"$FLINK_PYTHON" -m venv .venv-flink
.venv-flink/bin/python -m pip install --progress-bar off --upgrade pip
.venv-flink/bin/python -m pip install --progress-bar off "setuptools<82" wheel
.venv-flink/bin/python -m pip install --progress-bar off \
    --build-constraint requirements-flink-constraints.txt \
    -r requirements-flink.txt

# The connector must sit next to Flink's own jars to be on the JVM classpath.
FLINK_DIST_JAR="$(find .venv-flink -name 'flink-dist*.jar' | head -n 1)"
if [ -z "$FLINK_DIST_JAR" ]; then
    echo "No flink-dist jar found under .venv-flink" >&2
    exit 1
fi
FLINK_LIB="$(dirname "$FLINK_DIST_JAR")"
curl -fsSL -o "${FLINK_LIB}/${CONNECTOR}" "${CONNECTOR_URL}"

JAVA_HOME="${JAVA_HOME:-$(/usr/libexec/java_home)}" .venv-flink/bin/python -c \
    "from importlib.metadata import version; from pyflink.datastream.connectors.kafka import KafkaSource; KafkaSource.builder(); print('PyFlink', version('apache-flink'), 'starts; Kafka connector visible')"
echo "Kafka connector installed in ${FLINK_LIB}"
