"""
Infrastructure for this service is currently provisioned in ../../data-in-pipeline/infra/__main__.py
"""

import components.aws as components_aws
import pulumi
import pulumi_aws as aws
from pulumi_aws.ecs.express_gateway_service import (
    ExpressGatewayService,
    ExpressGatewayServiceNetworkConfigurationArgs,
    ExpressGatewayServicePrimaryContainerArgs,
    ExpressGatewayServicePrimaryContainerEnvironmentArgs,
    ExpressGatewayServicePrimaryContainerSecretArgs,
    ExpressGatewayServiceScalingTargetArgs,
)

config = pulumi.Config()
environment = pulumi.get_stack()
name = pulumi.get_project()
account_id = aws.get_caller_identity().account_id
NAME_PREFIX = f"data-in-api-{environment}"

tags = {
    "CPR-Created-By": "pulumi",
    "CPR-Pulumi-Stack-Name": environment,
    "CPR-Pulumi-Project-Name": pulumi.get_project(),
    "CPR-Tag": f"{environment}-{name}",
    "Environment": environment,
}

data_in_pipeline_stack = pulumi.StackReference(
    f"climatepolicyradar/data-in-pipeline/{environment}"
)

########################################################################
# Reference to shared API services infra
########################################################################

ecs_infra = pulumi.StackReference(f"climatepolicyradar/ecs-infra/{environment}")

ecr_repository = components_aws.ecr.Repository(
    name=f"{name}-ecr-repository",
    aws_ecr_repository_args=aws.ecr.RepositoryArgs(
        name="data-in-api",
        encryption_configurations=[
            aws.ecr.RepositoryEncryptionConfigurationArgs(
                encryption_type="AES256",
            )
        ],
        image_scanning_configuration=aws.ecr.RepositoryImageScanningConfigurationArgs(
            scan_on_push=False,
        ),
        image_tag_mutability="MUTABLE",
    ),
)


aurora_read_replica_db_url_parameter = data_in_pipeline_stack.get_output(
    "aurora-read-replica-db-url-parameter-name"
).apply(lambda name: aws.ssm.get_parameter(name=name))

aurora_read_replica_db_name_parameter = data_in_pipeline_stack.get_output(
    "aurora-read-replica-db-name-parameter-name"
).apply(lambda name: aws.ssm.get_parameter(name=name))

aurora_read_replica_db_username_parameter = data_in_pipeline_stack.get_output(
    "aurora-read-replica-db-username-parameter-name"
).apply(lambda name: aws.ssm.get_parameter(name=name))

aurora_read_replica_db_security_group_id = data_in_pipeline_stack.get_output(
    "aurora-read-replica-security-group-id"
)

aurora_cluster_resource_id = data_in_pipeline_stack.require_output(
    "aurora-cluster-resource-id"
)


aws_env_stack = pulumi.StackReference(f"climatepolicyradar/aws_env/{environment}")
vpc_id = aws_env_stack.get_output("vpc_id")
eu_west_1a_private_subnet_id = aws_env_stack.get_output("eu_west_1a_private_subnet_id")
eu_west_1b_private_subnet_id = aws_env_stack.get_output("eu_west_1b_private_subnet_id")
eu_west_1c_private_subnet_id = aws_env_stack.get_output("eu_west_1c_private_subnet_id")
private_subnets = [
    eu_west_1a_private_subnet_id,
    eu_west_1b_private_subnet_id,
    eu_west_1c_private_subnet_id,
]
vpc_sg = aws.ec2.SecurityGroup(
    "data-in-api-vpc-sg",
    name="data-in-api-vpc-sg",
    vpc_id=vpc_id,
    egress=[
        aws.ec2.SecurityGroupEgressArgs(
            protocol="-1", from_port=0, to_port=0, cidr_blocks=["0.0.0.0/0"]
        )
    ],
)
data_in_api_to_aurora_read_replica = aws.ec2.SecurityGroupRule(
    "data-in-api-to-aurora-read-replica",
    type="ingress",
    security_group_id=aurora_read_replica_db_security_group_id,
    source_security_group_id=vpc_sg.id,
    protocol="tcp",
    from_port=5432,
    to_port=5432,
    description="Allow Postgres from load API VPC SG",
)


########################################################################
# ECS Express Gateway service
########################################################################

eu_west_1a_public_subnet_id = aws_env_stack.get_output("eu_west_1a_public_subnet_id")
eu_west_1b_public_subnet_id = aws_env_stack.get_output("eu_west_1b_public_subnet_id")
eu_west_1c_public_subnet_id = aws_env_stack.get_output("eu_west_1c_public_subnet_id")


# Task role: the IAM role the *running container* assumes.
ecs_task_role = aws.iam.Role(
    f"{NAME_PREFIX}-ecs-task-role",
    permissions_boundary=f"arn:aws:iam::{account_id}:policy/ci-boundary",
    name=f"{NAME_PREFIX}-ecs-task-role",
    assume_role_policy=aws.iam.get_policy_document(
        statements=[
            aws.iam.GetPolicyDocumentStatementArgs(
                effect="Allow",
                principals=[
                    aws.iam.GetPolicyDocumentStatementPrincipalArgs(
                        type="Service",
                        identifiers=["ecs-tasks.amazonaws.com"],
                    )
                ],
                actions=["sts:AssumeRole"],
            )
        ]
    ).json,
)


# SSM access for any secrets the container reads at runtime. Mirrors
# the App Runner SSM policy.
aws.iam.RolePolicy(
    f"{NAME_PREFIX}-ecs-task-role-ssm-policy",
    role=ecs_task_role.id,
    policy=aws.iam.get_policy_document(
        statements=[
            aws.iam.GetPolicyDocumentStatementArgs(
                effect="Allow",
                actions=["ssm:GetParameters"],
                resources=[
                    f"arn:aws:ssm:eu-west-1:{account_id}:parameter/data-in-api/*"
                ],
            )
        ]
    ).json,
)

aws.iam.RolePolicy(
    f"{NAME_PREFIX}-ecs-task-role-rds-policy",
    role=ecs_task_role.id,
    policy=pulumi.Output.all(
        aurora_cluster_resource_id=aurora_cluster_resource_id,
        db_username=aurora_read_replica_db_username_parameter.value,
    ).apply(
        lambda args: (
            aws.iam.get_policy_document(
                statements=[
                    aws.iam.GetPolicyDocumentStatementArgs(
                        effect="Allow",
                        actions=["rds-db:connect"],
                        resources=[
                            f"arn:aws:rds-db:eu-west-1:{account_id}:dbuser:{args['aurora_cluster_resource_id']}/{args['db_username']}"
                        ],
                    ),
                ]
            ).json
        )
    ),
)

secrets = {
    "DB_URL": aurora_read_replica_db_url_parameter.arn,
    "DB_NAME": aurora_read_replica_db_name_parameter.arn,
    "DB_USERNAME": aurora_read_replica_db_username_parameter.arn,
}

env_vars = {
    "DB_PORT": "5432",
    "AWS_REGION": "eu-west-1",
    "CDN_URL": config.require("cdn-url"),
    "DB_SSLMODE": "require",
}

# Container config
primary_container = ExpressGatewayServicePrimaryContainerArgs(
    image=ecr_repository.aws_ecr_repository.repository_url.apply(
        lambda url: f"{url}:latest"
    ),
    container_port=8080,  # @related: PORT_NUMBER
    environments=[
        ExpressGatewayServicePrimaryContainerEnvironmentArgs(name=k, value=v)
        for k, v in env_vars.items()
    ],
    secrets=[
        ExpressGatewayServicePrimaryContainerSecretArgs(name=k, value_from=v)
        for k, v in secrets.items()
    ],
)


# Task sizing is set per-stack so non-production environments can run smaller.
task_cpu = config.require("task-cpu")
task_memory = config.require("task-memory")
min_task_count = config.require_int("min-task-count")
max_task_count = config.require_int("max-task-count")
auto_scaling_target_value = config.require_int("auto-scaling-target-value")

ecs_express_service = ExpressGatewayService(
    f"{NAME_PREFIX}-ecs-express-service",
    service_name=NAME_PREFIX,
    cluster=ecs_infra.get_output("cluster_arn"),
    execution_role_arn=ecs_infra.get_output("task_execution_role_arn"),
    infrastructure_role_arn=ecs_infra.get_output("infrastructure_role_arn"),
    task_role_arn=ecs_task_role.arn,  # service-specific
    primary_container=primary_container,
    health_check_path="/health",
    cpu=task_cpu,
    memory=task_memory,
    scaling_targets=[
        ExpressGatewayServiceScalingTargetArgs(
            auto_scaling_metric="AVERAGE_CPU",
            auto_scaling_target_value=auto_scaling_target_value,
            min_task_count=min_task_count,
            max_task_count=max_task_count,
        ),
    ],
    network_configurations=[
        ExpressGatewayServiceNetworkConfigurationArgs(
            security_groups=[
                ecs_infra.get_output("alb_security_group_id"),
                vpc_sg.id,
            ],
            subnets=[
                eu_west_1a_public_subnet_id,
                eu_west_1b_public_subnet_id,
                eu_west_1c_public_subnet_id,
            ],
        ),
    ],
)

pulumi.export(
    "ecs_express_service_url",
    ecs_express_service.ingress_paths.apply(
        lambda paths: paths[0].endpoint.removeprefix("https://") if paths else None
    ),
)
