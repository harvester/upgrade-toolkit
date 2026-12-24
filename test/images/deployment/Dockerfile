FROM nginx
COPY --from=registry.k8s.io/kubectl:v1.38.0 /bin/kubectl /usr/local/bin/kubectl
RUN mkdir -p  /usr/share/nginx/html/harvester-iso/
COPY harvester-release.yaml /usr/share/nginx/html/harvester-iso/
COPY *.sh /usr/local/bin/