pipeline {
    agent any

    parameters {
        booleanParam(
            name: 'TRIGGER_PIPELINE',
            defaultValue: false,
            description: 'Check to run Step Functions after Terraform apply (uncheck to deploy code only)'
        )
        booleanParam(
            name: 'SKIP_INGEST',
            defaultValue: false,
            description: 'Check to skip API calls in Lambda 1 and only process S3 bronze/'
        )
        booleanParam(
            name: 'FORCE_FULL_REFRESH',
            defaultValue: false,
            description: 'Check to ignore watermark.json and rebuild all years in Silver and Gold'
        )
        string(
            name: 'DAYS_BACK',
            defaultValue: '3',
            description: 'Days to pull when START_DATE / END_DATE are left blank'
        )
        string(
            name: 'START_DATE',
            defaultValue: '',
            description: 'Optional backfill start date (YYYY-MM-DD)'
        )
        string(
            name: 'END_DATE',
            defaultValue: '',
            description: 'Optional backfill end date (YYYY-MM-DD)'
        )
    }

    environment {
        AWS_DEFAULT_REGION = "${env.AWS_REGION ?: 'eu-west-2'}"
        AWS_PROFILE_NAME   = "${env.AWS_PROFILE ?: 'aws-data-engineering-abdullah'}"
    }

    stages {
        stage('Checkout') {
            steps {
                checkout scm
                echo 'Code pulled from Git'
            }
        }

        stage('Validate') {
            steps {
                sh 'python3 -m pytest tests/ -v'
                sh 'terraform init -backend=false -input=false'
                sh 'terraform validate'
                echo 'Validation passed'
            }
        }

        stage('Terraform Plan') {
            steps {
                withCredentials([file(credentialsId: 'flood-risk-tfvars', variable: 'TFVARS_FILE')]) {
                    sh '''
                        set -euo pipefail

                        cp "$TFVARS_FILE" terraform.tfvars
                        trap 'rm -f terraform.tfvars; rm -rf "${AWS_HOME:-}"' EXIT

                        # Fix AWS CLI read-only cache issue on Jenkins agent
                        umask 077
                        AWS_HOME=$(mktemp -d)
                        if [ -d /var/jenkins_home/.aws ]; then
                            mkdir -p "$AWS_HOME/.aws"
                            cp -R /var/jenkins_home/.aws/. "$AWS_HOME/.aws/"
                            chmod -R u+rwX "$AWS_HOME/.aws"
                            export HOME="$AWS_HOME"
                        fi

                        terraform init -input=false
                        terraform plan -input=false -out=tfplan
                    '''
                }
            }
        }

        stage('Terraform Apply') {
            when {
                expression {
                    return env.GIT_BRANCH in ['origin/main', 'main']
                }
            }
            steps {
                sh '''
                    set -euo pipefail

                    umask 077
                    AWS_HOME=$(mktemp -d)
                    trap 'rm -rf "$AWS_HOME"' EXIT
                    if [ -d /var/jenkins_home/.aws ]; then
                        mkdir -p "$AWS_HOME/.aws"
                        cp -R /var/jenkins_home/.aws/. "$AWS_HOME/.aws/"
                        chmod -R u+rwX "$AWS_HOME/.aws"
                        export HOME="$AWS_HOME"
                    fi

                    terraform apply -input=false -auto-approve tfplan
                    echo 'Infrastructure deployed to AWS!'
                '''
            }
        }

        stage('Trigger Batch Pipeline') {
            when {
                allOf {
                    expression { return env.GIT_BRANCH in ['origin/main', 'main'] }
                    expression { return params.TRIGGER_PIPELINE }
                }
            }
            steps {
                sh '''
                    set -euo pipefail
                    STATE_MACHINE_ARN=$(terraform output -raw state_machine_arn)

                    # Build Step Functions JSON input safely from Jenkins parameters
                    PAYLOAD=$(python3 - <<'PY'
import json, os
data = {
    "skip_ingest": os.environ["SKIP_INGEST"].lower() == "true",
    "force_full_refresh": os.environ["FORCE_FULL_REFRESH"].lower() == "true",
    "days_back": int(os.environ.get("DAYS_BACK") or "3"),
}
start_date = os.environ.get("START_DATE", "").strip()
end_date = os.environ.get("END_DATE", "").strip()
if start_date:
    data["start_date"] = start_date
if end_date:
    data["end_date"] = end_date
print(json.dumps(data))
PY
)
                    echo "Starting Step Functions with input: $PAYLOAD"

                    umask 077
                    AWS_HOME=$(mktemp -d)
                    trap 'rm -rf "$AWS_HOME"' EXIT
                    if [ -d /var/jenkins_home/.aws ]; then
                        mkdir -p "$AWS_HOME/.aws"
                        cp -R /var/jenkins_home/.aws/. "$AWS_HOME/.aws/"
                        chmod -R u+rwX "$AWS_HOME/.aws"
                        export HOME="$AWS_HOME"
                    fi

                    aws stepfunctions start-execution \
                        --state-machine-arn "$STATE_MACHINE_ARN" \
                        --input "$PAYLOAD" \
                        --region "$AWS_DEFAULT_REGION" \
                        --profile "$AWS_PROFILE_NAME"

                    echo "Step Functions execution started!"
                '''
            }
        }
    }

    post {
        success { echo 'Flood risk data platform pipeline succeeded!' }
        failure { echo 'Pipeline failed — check Jenkins/Terraform logs' }
        always  { echo "Build #${env.BUILD_NUMBER} completed" }
    }
}
