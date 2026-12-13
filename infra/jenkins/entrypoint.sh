#!/bin/sh
# Sem senha o JCasC criaria um admin com senha vazia: falha cedo.
if [ -z "${JENKINS_ADMIN_PASSWORD:-}" ]; then
  echo "JENKINS_ADMIN_PASSWORD ausente: adicione ao .env (ou apague o .env e rode make env)" >&2
  exit 1
fi
exec /usr/local/bin/jenkins.sh "$@"
