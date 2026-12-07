# Data in Pipeline Infra

## Connecting to Aurora

The bastion lives in the internal-tools repo, in
[`tools/bastion`](https://github.com/climatepolicyradar/internal-tools/tree/main/tools/bastion).
It is SSM-only: there is no SSH and nothing to run on the box. This stack adds
the security group rules that let it reach the Aurora cluster on 5432.

You need the `session-manager-plugin`, `jq`, and AWS credentials for the
environment.

1. Open a port forward from local port 5434 to Aurora, through the bastion. Run
   this in its own terminal and leave it running:

   ```bash
   # Where ENVIRONMENT is staging or production
   export AWS_PROFILE=${ENVIRONMENT}

   BASTION=$(pulumi stack output bastion.id --stack climatepolicyradar/bastion/${ENVIRONMENT})
   AURORA_HOST=$(pulumi stack output data-in-pipeline-${ENVIRONMENT}-aurora-endpoint \
     --stack climatepolicyradar/data-in-pipeline/${ENVIRONMENT})

   aws ssm start-session --region eu-west-1 --target "${BASTION}" \
     --document-name AWS-StartPortForwardingSessionToRemoteHost \
     --parameters "{\"host\":[\"${AURORA_HOST}\"],\"portNumber\":[\"5432\"],\"localPortNumber\":[\"5434\"]}"
   ```

2. In a new terminal, connect as the master user. RDS manages the master
   password in Secrets Manager, so read the username and password from there:

   ```bash
   export AWS_PROFILE=${ENVIRONMENT}

   SECRET=$(aws secretsmanager get-secret-value --region eu-west-1 \
     --secret-id "$(pulumi stack output aurora-read-replica-db-secrets-secret-arn \
       --stack climatepolicyradar/data-in-pipeline/${ENVIRONMENT})" \
     --query SecretString --output text)

   export PGHOST=localhost
   export PGPORT=5434
   export PGUSER=$(jq -r .username <<<"${SECRET}")
   export PGPASSWORD=$(jq -r .password <<<"${SECRET}")
   export PGDATABASE=$(pulumi config get db_name --stack climatepolicyradar/data-in-pipeline/${ENVIRONMENT})
   psql
   ```

   The terminal running the port forward prints
   `Connection accepted for session` when psql connects.
