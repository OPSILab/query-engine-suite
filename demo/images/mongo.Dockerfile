# The MongoDB of the demo with its mock data inside (engineeringopsilab/query-engine-suite-demo-mongo, built by
# .github/workflows/build-demo.yml): the data are loaded the first time, into an empty volume. Context: demo/
FROM mongo:4.4
COPY mongo-init/ /docker-entrypoint-initdb.d/
# healthy once the mock data is there
HEALTHCHECK --interval=5s --timeout=5s --start-period=10s --retries=30 \
    CMD mongo --quiet QueryEngineDemo --eval "quit(db.minio.countDocuments({}) > 0 ? 0 : 1)"
