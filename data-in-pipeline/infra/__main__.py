import json
from pathlib import Path

import components.aws as components_aws
import pulumi
import pulumi_aws as aws

config = pulumi.Config()
environment = pulumi.get_stack()
name = pulumi.get_project()

ROOT_DIR = Path(__file__).parent.parent


def generate_secret_key(project: str, aws_service: str, name: str):
    # TODO: https://linear.app/climate-policy-radar/issue/APP-584/standardise-naming-in-infra
    return f"/{project}/{aws_service}/{name}"


#######################################################################
# Create the ECR repository for the Data In Pipeline.
#######################################################################
data_in_pipeline_aws_ecr_repository = components_aws.ecr.Repository(
    name="data-in-pipeline-ecr-repository",
    aws_ecr_repository_args=aws.ecr.RepositoryArgs(
        encryption_configurations=[
            aws.ecr.RepositoryEncryptionConfigurationArgs(
                encryption_type="AES256",
            )
        ],
        image_scanning_configuration=aws.ecr.RepositoryImageScanningConfigurationArgs(
            scan_on_push=False,
        ),
        image_tag_mutability="MUTABLE",
        name="data-in-pipeline",
    ),
)


# Add cross account permissions so production Prefect account can pull the staging image
# to create a staging deployment in the production account. We accept this security
# tradeoff as we do not have a staging workspace in Prefect, so all deployments are
# in the production workspace.
if environment == "staging":
    prod_aws_account_id = config.get("prod_aws_account_id")
    data_in_pipeline_repo_policy = aws.iam.get_policy_document(
        statements=[
            aws.iam.GetPolicyDocumentStatementArgs(
                sid="CrossAccountPermission",
                effect="Allow",
                actions=[
                    "ecr:BatchGetImage",
                    "ecr:GetDownloadUrlForLayer",
                ],
                principals=[
                    aws.iam.GetPolicyDocumentStatementPrincipalArgs(
                        type="AWS",
                        identifiers=[f"arn:aws:iam::{prod_aws_account_id}:root"],
                    )
                ],
            ),
            aws.iam.GetPolicyDocumentStatementArgs(
                effect="Allow",
                actions=[
                    "ecr:BatchGetImage",
                    "ecr:GetDownloadUrlForLayer",
                ],
                principals=[
                    aws.iam.GetPolicyDocumentStatementPrincipalArgs(
                        type="Service",
                        identifiers=["batch.amazonaws.com"],
                    )
                ],
                conditions=[
                    aws.iam.GetPolicyDocumentStatementConditionArgs(
                        test="StringLike",
                        variable="aws:sourceArn",
                        values=[
                            f"arn:aws:batch:eu-west-1:{prod_aws_account_id}:job/*",
                        ],
                    )
                ],
            ),
        ],
    )

    # Attach the policy to the underlying aws.ecr.Repository
    data_in_pipeline_aws_ecr_repository_policy = aws.ecr.RepositoryPolicy(
        "data-in-pipeline-ecr-repository-policy",
        repository=data_in_pipeline_aws_ecr_repository.aws_ecr_repository.name,
        policy=data_in_pipeline_repo_policy.json,
    )

#######################################################################
# Create the Aurora service.
#######################################################################
aws_env_stack = pulumi.StackReference(f"climatepolicyradar/aws_env/{environment}")

db_port = 5432
db_name = config.require("db_name")
account_id = config.require("validation_account_id")

tags = {
    "CPR-Created-By": "pulumi",
    "CPR-Pulumi-Stack-Name": environment,
    "CPR-Pulumi-Project-Name": pulumi.get_project(),
    "CPR-Tag": f"{environment}-{name}-store",
    "Environment": environment,
}

vpc_id = aws_env_stack.get_output("vpc_id")

aurora_security_group = aws.ec2.SecurityGroup(
    f"{name}-aurora-sg",
    name=f"{name}-aurora-sg",
    vpc_id=vpc_id,
    description=f"Security group for {name} Aurora DB",
    # ingress rules are controlled via security groups below
    egress=[
        aws.ec2.SecurityGroupEgressArgs(
            from_port=0,
            to_port=0,
            protocol="-1",
            cidr_blocks=["0.0.0.0/0"],
        ),
    ],
    tags=tags,
)

eu_west_1a_private_subnet_id = aws_env_stack.get_output("eu_west_1a_private_subnet_id")
eu_west_1b_private_subnet_id = aws_env_stack.get_output("eu_west_1b_private_subnet_id")
eu_west_1c_private_subnet_id = aws_env_stack.get_output("eu_west_1c_private_subnet_id")
private_subnets = [
    eu_west_1a_private_subnet_id,
    eu_west_1b_private_subnet_id,
    eu_west_1c_private_subnet_id,
]

aurora_subnet_group = aws.rds.SubnetGroup(
    f"{name}-aurora-subnet-group",
    name=f"{name}-aurora-subnet-group",
    description="Subnet group for Data in Pipeline Aurora DB",
    subnet_ids=private_subnets,
    tags=tags,
)

#######################################################################
# Allow our Bastion to access the Aurora cluster.
#######################################################################

# Get the bastion stack reference to access the bastion security group. The
# bastion lives in the internal-tools repo (tools/bastion).
bastion_stack = pulumi.StackReference(f"climatepolicyradar/bastion/{environment}")

# Allow bastion SG ingress to RDS SG
bastion_ingress_to_rds = aws.ec2.SecurityGroupRule(
    f"{name}-{environment}-bastion-ingress-to-rds",
    type="ingress",
    from_port=db_port,
    to_port=db_port,
    protocol="tcp",
    security_group_id=aurora_security_group.id,
    source_security_group_id=bastion_stack.get_output("bastion_security_group_id"),
    description="Allow Postgres from bastion SG",
)

# Allow bastion SG egress to RDS SG (needed to tunnel to Aurora through the bastion)
bastion_egress_to_rds = aws.ec2.SecurityGroupRule(
    f"{name}-{environment}-bastion-egress-to-rds",
    type="egress",
    from_port=db_port,
    to_port=db_port,
    protocol="tcp",
    security_group_id=bastion_stack.get_output("bastion_security_group_id"),
    source_security_group_id=aurora_security_group.id,
    description="Allow Postgres to RDS SG from bastion",
)

#######################################################################
# Create the Aurora cluster for the Data In Pipeline.
#######################################################################

cluster_name = f"{name}-{environment}-aurora-cluster"
api_load_writer_db_user = config.require("api_load_writer_db_user")

# ACU limits (Serverless v2 capacity) and instance count are configured
# independently: previously a single config value drove both, so raising
# the ACU ceiling would also have created more instances.
min_acus = float(config.require("aurora_min_acus"))
max_acus = float(config.require("aurora_max_acus"))
num_instances = int(config.require("aurora_num_instances"))
retention_period_days = int(config.require("aurora_retention_period_days"))
aurora_cluster = aws.rds.Cluster(
    cluster_name,
    cluster_identifier=cluster_name,
    engine="aurora-postgresql",
    engine_version="17.9",
    database_name=db_name,
    manage_master_user_password=True,
    master_username=config.require("aurora_master_username"),
    db_subnet_group_name=aurora_subnet_group.name,
    vpc_security_group_ids=[aurora_security_group.id],
    # Retention is included in Aurora pricing for up to 7 days. Longer retention would add charges.
    backup_retention_period=retention_period_days,
    preferred_backup_window="02:00-03:00",
    iam_database_authentication_enabled=True,
    enable_http_endpoint=False,
    preferred_maintenance_window="sun:04:00-sun:05:00",
    # FIXME: https://github.com/climatepolicyradar/navigator-backend/issues/964
    deletion_protection=False,
    # Kept as an archive when the cluster is removed. It must be applied before
    # the cluster is deleted: Pulumi deletes using the settings in its state.
    skip_final_snapshot=False,
    final_snapshot_identifier=f"{cluster_name}-final",
    serverlessv2_scaling_configuration=aws.rds.ClusterServerlessv2ScalingConfigurationArgs(
        min_capacity=min_acus,
        max_capacity=max_acus,
    ),
    tags={**tags, "Backup": "true"},
)

aurora_instances = [
    aws.rds.ClusterInstance(
        f"{name}-{environment}-aurora-instance-{i}",
        identifier=f"{name}-{environment}-aurora-instance-{i}",
        cluster_identifier=aurora_cluster.id,
        instance_class="db.serverless",
        engine=aurora_cluster.engine,
        publicly_accessible=False,
        auto_minor_version_upgrade=True,
        tags=tags,
    )
    for i in range(num_instances)
]

pulumi.export(
    f"{name}-{environment}-aurora-cluster-name", aurora_cluster.cluster_identifier
)
pulumi.export(f"{name}-{environment}-aurora-cluster-arn", aurora_cluster.arn)
pulumi.export(
    f"{name}-{environment}-aurora-cluster-resource-id",
    aurora_cluster.cluster_resource_id,
)
pulumi.export(
    f"{name}-{environment}-aurora-instance-ids",
    [instance.identifier for instance in aurora_instances],
)
pulumi.export(f"{name}-{environment}-aurora-endpoint", aurora_cluster.endpoint)
pulumi.export(
    f"{name}-{environment}-aurora-reader-endpoint", aurora_cluster.reader_endpoint
)


# Build the rds-db ARN for the load user
# Format: arn:aws:rds-db:REGION:ACCOUNT:dbuser:CLUSTER_RESOURCE_ID/DB_USER
# See: https://docs.aws.amazon.com/AmazonRDS/latest/AuroraUserGuide/UsingWithRDS.IAMDBAuth.IAMPolicy.html
current_region = aws.get_region().name

api_load_writer_db_user_arn = aurora_cluster.cluster_resource_id.apply(
    lambda resource_id: (
        f"arn:aws:rds-db:{current_region}:{account_id}:"
        f"dbuser:{resource_id}/{api_load_writer_db_user}"
    )
)

api_load_writer_db_user_iam_policy = aws.iam.Policy(
    f"{name}-{environment}-rds-iam-connect-policy",
    name=f"{name}-{environment}-rds-iam-connect-policy",
    description=(
        f"Allow rds-db:connect as {api_load_writer_db_user} on {cluster_name}"
    ),
    policy=api_load_writer_db_user_arn.apply(
        lambda arn: json.dumps(
            {
                "Version": "2012-10-17",
                "Statement": [
                    {
                        "Effect": "Allow",
                        "Action": ["rds-db:connect"],
                        "Resource": [arn],
                    }
                ],
            }
        )
    ),
    tags=tags,
)

pulumi.export(
    f"{name}-{environment}-rds-iam-connect-policy-arn",
    api_load_writer_db_user_iam_policy.arn,
)

#######################################################################
# Create the IAM role for the Data In Pipeline
#######################################################################

data_in_pipeline_role = aws.iam.Role(
    "prefect-data-in-pipeline-load-aurora-role",
    permissions_boundary=f"arn:aws:iam::{account_id}:policy/ci-boundary",
    name="prefect-data-in-pipeline-load-aurora-role",
    description="IAM role for Data In Pipeline Aurora",
    assume_role_policy=aws.iam.get_policy_document(
        statements=[
            aws.iam.GetPolicyDocumentStatementArgs(
                effect="Allow",
                principals=[
                    aws.iam.GetPolicyDocumentStatementPrincipalArgs(
                        type="Service",
                        identifiers=[
                            "ecs-tasks.amazonaws.com"
                        ],  # ECS task execution environment
                    )
                ],
                actions=["sts:AssumeRole"],
            )
        ]
    ).json,
    tags=tags,
)

data_in_pipeline_role_policy = aws.iam.RolePolicy(
    "data-in-pipeline-role-ecr-policy",
    name="data-in-pipeline-role-ecr-policy",
    role=data_in_pipeline_role.id,
    policy=aws.iam.get_policy_document(
        statements=[
            aws.iam.GetPolicyDocumentStatementArgs(
                effect="Allow",
                actions=[
                    "ecr:GetDownloadUrlForLayer",
                    "ecr:BatchGetImage",
                    "ecr:DescribeImages",
                    "ecr:GetAuthorizationToken",
                    "ecr:BatchCheckLayerAvailability",
                ],
                resources=["*"],
            )
        ]
    ).json,
)

# Read-only RDS metadata for Prefect flows. NOT required for IAM DB auth
# (that's `rds-db:connect` above) — kept as a precaution pending audit.
# TODO: grep flow repos / check CloudTrail; remove if unused

prefect_rds_describe_policy = aws.iam.RolePolicy(
    f"{name}-{environment}-prefect-rds-describe-policy",
    name=f"{name}-{environment}-prefect-rds-describe-policy",
    role=data_in_pipeline_role.id,
    policy=json.dumps(
        {
            "Version": "2012-10-17",
            "Statement": [
                {
                    "Effect": "Allow",
                    "Action": ["rds:DescribeDBClusters", "rds:DescribeDBInstances"],
                    "Resource": ["*"],
                }
            ],
        }
    ),
)

# Prefect ECS task role — connects to Aurora as api_load_writer via IAM auth
prefect_rds_iam_connect_attachment = aws.iam.RolePolicyAttachment(
    f"{name}-{environment}-prefect-rds-iam-connect-attach",
    role=data_in_pipeline_role.name,
    policy_arn=api_load_writer_db_user_iam_policy.arn,
)


# Aurora access
data_in_pipeline_aurora_write_replica_db_name = aws.ssm.Parameter(
    "data-in-pipeline-aurora-write-replica-db-name",
    name=generate_secret_key(
        project="data-in-pipeline",
        aws_service="aurora",
        name="write-replica-db-name",
    ),
    description="Name of the load database write-replica",
    type=aws.ssm.ParameterType.STRING,
    value=config.require("db_name"),
)
data_in_pipeline_aurora_write_replica_db_username = aws.ssm.Parameter(
    "data-in-pipeline-aurora-write-replica-db-username",
    name=generate_secret_key(
        project="data-in-pipeline",
        aws_service="aurora",
        name="write-replica-db-username",
    ),
    description="Username for the load database",
    type=aws.ssm.ParameterType.STRING,
    value=config.require("api_load_writer_db_user"),
)

## Read replica
data_in_pipeline_aurora_read_replica_db_url = aws.ssm.Parameter(
    "data-in-pipeline-aurora-read-replica-db-url",
    name=generate_secret_key(
        project="data-in-pipeline",
        aws_service="aurora",
        name="read-replica-db-url",
    ),
    description="URL for the load database read-replica",
    type=aws.ssm.ParameterType.STRING,
    # The cluster reader endpoint follows the reader role across failovers and
    # load-balances if readers are added. It replaces a pinned instance-0
    # endpoint (APP-1669), which would silently point at the writer after any
    # failover. The auth failure that motivated the pin predates IAM auth: it
    # was the rotated-master-password issue fixed in APP-1809.
    # @see: https://linear.app/climate-policy-radar/issue/APP-1669/use-aurora-clusterreader-endpoint
    value=aurora_cluster.reader_endpoint,
)
data_in_pipeline_aurora_read_replica_db_name = aws.ssm.Parameter(
    "data-in-pipeline-aurora-read-replica-db-name",
    name=generate_secret_key(
        project="data-in-pipeline",
        aws_service="aurora",
        name="read-replica-db-name",
    ),
    description="Name of the load database read-replica",
    type=aws.ssm.ParameterType.STRING,
    value=config.require("db_name"),
)
data_in_pipeline_aurora_read_replica_db_username = aws.ssm.Parameter(
    "data-in-pipeline-aurora-read-replica-db-username",
    name=generate_secret_key(
        project="data-in-pipeline",
        aws_service="aurora",
        name="read-replica-db-username",
    ),
    description="Username for the load database",
    type=aws.ssm.ParameterType.STRING,
    value=config.require("api_data_reader_db_user"),
)
# Get the ARN of the secret holding the master password
# When manage_master_user_password=True, master_user_secrets contains exactly one secret
data_in_pipeline_aurora_read_replica_db_secrets = (
    aurora_cluster.master_user_secrets.apply(
        lambda secrets: secrets[0] if secrets and len(secrets) == 1 else None
    )
)


data_in_pipeline_load_api_ecr_repository = aws.ecr.Repository(
    "data-in-pipeline-load-api-ecr-repository",
    encryption_configurations=[
        aws.ecr.RepositoryEncryptionConfigurationArgs(
            encryption_type="AES256",
        )
    ],
    image_scanning_configuration=aws.ecr.RepositoryImageScanningConfigurationArgs(
        scan_on_push=False,
    ),
    image_tag_mutability="MUTABLE",
    name="data-in-pipeline-load-api",
    force_delete=True,
    # TODO: remove once this unprotect has been applied to both stacks; Pulumi
    # cannot delete a protected resource in the same update.
    opts=pulumi.ResourceOptions(protect=False),
)

orchestrator_stack = pulumi.StackReference(
    f"climatepolicyradar/prefect_mvp/{'prod' if environment == 'production' else 'staging'}"
)
prefect_vpc_id = orchestrator_stack.get_output("prefect_vpc_id")
prefect_security_group_id = orchestrator_stack.get_output("prefect_security_group_id")
prefect_subnet_id = orchestrator_stack.get_output("prefect_ecs_service_subnet_id")

pulumi.export("prefect_vpc_id", prefect_vpc_id)
pulumi.export("prefect_security_group_id", prefect_security_group_id)
pulumi.export("prefect_subnet_id", prefect_subnet_id)


#######################################################################
# Create environment variables and secrets for Prefect flows/tasks.
#######################################################################

# Export environment variables (plain values)
prefect_otel_endpoint = f"https://otel.{'prod' if environment == 'production' else 'staging'}.climatepolicyradar.org"
pulumi.export(
    "prefect_runtime_environment_variables",
    {
        "API_BASE_URL": config.require("api_base_url"),
        "DISABLE_OTEL_LOGGING": config.require("disable_otel_logging"),
        "OTEL_EXPORTER_OTLP_PROTOCOL": "http/protobuf",
        "OTEL_EXPORTER_OTLP_ENDPOINT": prefect_otel_endpoint,
        "OTEL_PYTHON_LOGGER_PROVIDER": "sdk",
        "OTEL_PYTHON_LOG_CORRELATION": True,
        "OTEL_PYTHON_LOG_LEVEL": config.require("otel_python_log_level"),
        "OTEL_RESOURCE_ATTRIBUTES": f"deployment.environment={environment},service.namespace=data-fetching",
        "OTEL_PYTHON_LOGGING_AUTO_INSTRUMENTATION_ENABLED": True,
        "PREFECT_CLOUD_ENABLE_ORCHESTRATION_TELEMETRY": True,
        "PREFECT_LOGGING_TO_API_ENABLED": True,
        "PREFECT_LOGGING_EXTRA_LOGGERS": "app",
    },
)

# Create SSM parameter for Aurora writer endpoint (for Prefect flows)
data_in_pipeline_aurora_writer_endpoint = aws.ssm.Parameter(
    "data-in-pipeline-aurora-writer-endpoint",
    name="/data-in-pipeline/aurora-writer-endpoint",
    description="Aurora cluster writer endpoint for Prefect flows",
    type=aws.ssm.ParameterType.SECURE_STRING,
    value=aurora_cluster.endpoint,
    tags=tags,
)

# Export SSM Parameter ARNs for secrets that should be referenced via SSM
# These are for SSM SecureString parameters that should be used as secrets
prefect_ssm_secrets_output = pulumi.Output.from_input(
    {
        "AURORA_WRITER_ENDPOINT": data_in_pipeline_aurora_writer_endpoint.arn,
    }
)
pulumi.export("prefect_ssm_secrets", prefect_ssm_secrets_output)

# These exports are the public API for this stack, and consumed by external stacks
# Edit with caution
pulumi.export(
    "aurora-read-replica-db-url-parameter-name",
    data_in_pipeline_aurora_read_replica_db_url.name,
)
pulumi.export(
    "aurora-read-replica-db-name-parameter-name",
    data_in_pipeline_aurora_read_replica_db_name.name,
)
pulumi.export(
    "aurora-read-replica-db-username-parameter-name",
    data_in_pipeline_aurora_read_replica_db_username.name,
)
pulumi.export(
    "aurora-read-replica-db-secrets-secret-arn",
    data_in_pipeline_aurora_read_replica_db_secrets.secret_arn,
)
pulumi.export(
    "aurora-read-replica-security-group-id",
    aurora_security_group.id,
)
pulumi.export(
    "aurora-cluster-resource-id",
    aurora_cluster.cluster_resource_id,
)
