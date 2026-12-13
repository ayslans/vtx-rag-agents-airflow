FROM jenkins/jenkins:2.580.3-lts-jdk21

USER root
# Docker CLI + buildx (o build de imagens usa o daemon do host via socket) e uv (Python 3.11 igual ao CI).
COPY --from=docker:29.10.2-cli /usr/local/bin/docker /usr/local/bin/docker
COPY --from=docker:29.10.2-cli /usr/local/libexec/docker/cli-plugins/docker-buildx /usr/local/libexec/docker/cli-plugins/docker-buildx
COPY --from=ghcr.io/astral-sh/uv:0.13.15 /uv /usr/local/bin/uv
RUN apt-get update && apt-get install -y --no-install-recommends make && rm -rf /var/lib/apt/lists/* \
 && UV_PYTHON_INSTALL_DIR=/opt/uv-python UV_PYTHON_BIN_DIR=/usr/local/bin uv python install 3.11 --default \
 && python3 --version

COPY plugins.txt /usr/share/jenkins/ref/plugins.txt
RUN jenkins-plugin-cli --plugin-file /usr/share/jenkins/ref/plugins.txt

COPY casc.yaml /usr/share/jenkins/ref/casc.yaml
COPY entrypoint.sh /usr/local/bin/vtx-jenkins-entrypoint.sh
RUN chmod 0755 /usr/local/bin/vtx-jenkins-entrypoint.sh

ENV JAVA_OPTS="-Djenkins.install.runSetupWizard=false" \
    CASC_JENKINS_CONFIG=/usr/share/jenkins/ref/casc.yaml

USER jenkins
ENTRYPOINT ["/usr/bin/tini", "--", "/usr/local/bin/vtx-jenkins-entrypoint.sh"]
