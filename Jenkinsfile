// Pipeline de CI no Jenkins: espelha o GitHub Actions (.github/workflows/ci.yml) e
// acrescenta o build das imagens Docker. Os comandos vivem no Makefile; aqui so ha fiacao.
pipeline {
  agent any

  options {
    timestamps()
    timeout(time: 30, unit: 'MINUTES')
    disableConcurrentBuilds()
    buildDiscarder(logRotator(numToKeepStr: '20'))
  }

  environment {
    // Mesmo pin do ci.yml; o api[dev] aceita uma faixa de versoes do Ruff.
    RUFF_PIN = 'ruff==0.8.6'
    REPORTS = "${WORKSPACE}/reports"
  }

  stages {
    stage('Setup') {
      steps {
        sh 'python3 --version'
        sh 'make venv && .venv/bin/pip install -q "$RUFF_PIN"'
        sh 'mkdir -p "$REPORTS"'
      }
    }

    stage('Lint') {
      steps {
        sh 'make lint'
      }
    }

    stage('Testes') {
      parallel {
        stage('API') {
          steps {
            sh 'make test-api PYTEST_ARGS="-v --junitxml=$REPORTS/api.xml"'
          }
        }
        stage('Airflow') {
          steps {
            sh 'make test-airflow PYTEST_ARGS="-v --junitxml=$REPORTS/airflow.xml"'
          }
        }
      }
    }

    stage('dbt parse') {
      steps {
        sh 'make dbt-parse'
      }
    }

    stage('Build das imagens') {
      // Exige o socket do Docker montado (servico jenkins no docker-compose); sem ele, o stage e pulado.
      when {
        expression { sh(returnStatus: true, script: 'docker info >/dev/null 2>&1') == 0 }
      }
      steps {
        sh 'docker build -t vtx-airflow:jenkins airflow'
        sh 'docker build -t vtx-rag-api:jenkins api'
      }
    }
  }

  post {
    always {
      junit allowEmptyResults: true, testResults: 'reports/*.xml'
      cleanWs()
    }
  }
}
