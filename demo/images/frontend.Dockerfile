# The frontend of the demo (engineeringopsilab/query-engine-suite-demo-frontend): the image of the frontend, built from
# ../frontend served from the root, with the config.json and the GraphQL examples of the demo inside. Context: demo/
#   docker build -t qe-demo/frontend --build-arg BASE_HREF=/ ../frontend
#   docker build -f images/frontend.Dockerfile -t engineeringopsilab/query-engine-suite-demo-frontend .
ARG FRONTEND_IMAGE=qe-demo/frontend
FROM ${FRONTEND_IMAGE}
COPY frontend/config.json /usr/share/nginx/html/assets/config.json
COPY frontend/query-examples.json /usr/share/nginx/html/assets/query-examples.json
