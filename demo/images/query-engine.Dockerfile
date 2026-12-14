# The Query-Engine of the demo (engineeringopsilab/query-engine-suite-demo-query-engine): the image of the
# Query-Engine, built from ../Query-Engine, with the config.js of the demo inside. Context: demo/
#   docker build -t qe-demo/query-engine ../Query-Engine
#   docker build -f images/query-engine.Dockerfile -t engineeringopsilab/query-engine-suite-demo-query-engine .
ARG QUERY_ENGINE_IMAGE=qe-demo/query-engine
FROM ${QUERY_ENGINE_IMAGE}
COPY query-engine/config.js /app/config.js
