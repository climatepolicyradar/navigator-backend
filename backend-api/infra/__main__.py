"""An AWS Python Pulumi program"""

import sys
from pathlib import Path

import pulumi  # type: ignore
import pulumi_aws as aws  # type: ignore

sys.path.append(str(Path(__file__).parent.parent))

from bastion.main import DEFAULT_TAGS, create_bastion
from pulumi_aws.ecs.express_gateway_service import (
    ExpressGatewayService,
    ExpressGatewayServiceNetworkConfigurationArgs,
    ExpressGatewayServicePrimaryContainerArgs,
    ExpressGatewayServicePrimaryContainerEnvironmentArgs,
    ExpressGatewayServicePrimaryContainerSecretArgs,
    ExpressGatewayServiceScalingTargetArgs,
)

from resources.app_runner_service import (
    AppRunnerConfig,
    AppRunnerService,
    HealthCheckConfig,
    VpcConfig,
)
from resources.ecr_repository import ECRRepository, ECRRepositoryConfig
from resources.github_actions_role import GitHubActionsRole
from resources.util import validate_aws_account, validate_stack_and_branch

validate_aws_account()
validate_stack_and_branch()

RUNTIME = "python3.9"
CONFIG = pulumi.Config()

target_environment = pulumi.get_stack()
project = pulumi.get_project()
NAME_PREFIX = f"{target_environment}-{project}"

account_id = aws.get_caller_identity().account_id


def _create_backend_environment_variables() -> dict[str, str]:
    # Create the environment config required for the backend ecs service, trimmed down variables that are not managed in SSM
    app_domain = CONFIG.require("app_domain")
    BACKEND_ENV: dict[str, str] = {
        "ENABLE_API_DOCS": CONFIG.require("enable_api_docs"),
        "SUPERUSER_EMAIL": CONFIG.require("superuser_email"),
        "CDN_DOMAIN": CONFIG.require("cdn_domain"),
        "PIPELINE_BUCKET": CONFIG.require("pipeline_s3_bucket"),
        "PUBLIC_APP_URL": f"https://{app_domain}",
        # "VESPA_SEARCH_LIMIT": "150",  # default,
        "VESPA_SECRETS_LOCATION": "/secrets",
        "AWS_REGION": "eu-west-1",
        "DEVELOPMENT_MODE": "False",
        "DOCUMENT_CACHE_BUCKET": CONFIG.require("document_cache_bucket"),
        "ENV": pulumi.get_stack(),
        "API_BASE_URL": CONFIG.require("api_url"),
        "VESPA_URL": CONFIG.require("vespa_url"),
    }

    return BACKEND_ENV


def _create_backend_environment() -> dict[str, str]:
    # Create the environment config required for the backend service
    rds_username = CONFIG.require("rds_username")
    rds_password = CONFIG.require("rds_password")
    rds_address = CONFIG.require("rds_address")
    rds_database = CONFIG.require("rds_database")
    app_domain = CONFIG.require("app_domain")
    BACKEND_ENV: dict[str, str] = {
        "DATABASE_URL": f"postgresql://{rds_username}:{rds_password}@{rds_address}:5432/{rds_database}",
        "ENABLE_API_DOCS": CONFIG.require("enable_api_docs"),
        "SUPERUSER_EMAIL": CONFIG.require("superuser_email"),
        "SUPERUSER_PASSWORD": CONFIG.require("superuser_password"),
        "SECRET_KEY": CONFIG.require("backend_secret_key"),
        "TOKEN_SECRET_KEY": CONFIG.require("backend_token_secret_key"),
        "CDN_DOMAIN": CONFIG.require("cdn_domain"),
        "PIPELINE_BUCKET": CONFIG.require("pipeline_s3_bucket"),
        "PUBLIC_APP_URL": f"https://{app_domain}",
        "VESPA_CERT": CONFIG.require("vespa_cert"),
        "VESPA_KEY": CONFIG.require("vespa_key"),
        # "VESPA_SEARCH_LIMIT": "150",  # default
        # "VESPA_SEARCH_MATCHES_PER_DOC": "20", # default
        "VESPA_URL": CONFIG.require("vespa_url"),
        "VESPA_SECRETS_LOCATION": "/secrets",
        "AWS_REGION": "eu-west-1",
        "DEVELOPMENT_MODE": "False",
        "DOCUMENT_CACHE_BUCKET": CONFIG.require("document_cache_bucket"),
        "ENV": pulumi.get_stack(),
        "API_BASE_URL": CONFIG.require("api_url"),
    }

    return BACKEND_ENV


def _create_backend_vpc_connector() -> aws.apprunner.VpcConnector:
    # Create a VPC connector to allow AppRunner instances to access private services
    vpc_connector_tags = dict(DEFAULT_TAGS)
    vpc_connector_tags["Name"] = f"{NAME_PREFIX}-vpc-connector"
    vpc_connector = aws.apprunner.VpcConnector(
        f"{NAME_PREFIX}-vpc-connector",
        vpc_connector_name=vpc_connector_tags["Name"],
        security_groups=[CONFIG.require("vpc_security_group_backend")],
        subnets=[
            CONFIG.require("vpc_private_subnet_1_id"),
            CONFIG.require("vpc_private_subnet_2_id"),
            CONFIG.require("vpc_private_subnet_3_id"),
        ],
        tags=vpc_connector_tags,
    )

    return vpc_connector


def create_new_backend_service(
    vpc_connector: aws.apprunner.VpcConnector, image_identifier
) -> AppRunnerService:
    """Create a new backend service using the AppRunnerService component.

    :return: The created AppRunner service component
    :rtype: AppRunnerService
    """
    # Create config for the new service
    config = AppRunnerConfig(
        max_concurrency=int(CONFIG.require("apprunner_backend_max_concurrency")),
        max_instances=int(CONFIG.require("apprunner_backend_max_instance_count")),
        min_instances=int(CONFIG.require("apprunner_backend_min_instance_count")),
        port=8888,
        cpu="4 vCPU",
        memory="8 GB",
        vpc_config=VpcConfig(
            vpc_connector_arn=vpc_connector.arn,
            security_groups=[CONFIG.require("vpc_security_group_backend")],
            subnets=[
                CONFIG.require("vpc_private_subnet_1_id"),
                CONFIG.require("vpc_private_subnet_2_id"),
                CONFIG.require("vpc_private_subnet_3_id"),
            ],
        ),
        health_check_config=HealthCheckConfig(
            path="/health",
            protocol="HTTP",
        ),
        s3_bucket_access={
            CONFIG.require("pipeline_s3_bucket"): ["PutObject", "ListBucket"],
            CONFIG.require("document_cache_bucket"): ["PutObject", "GetObject"],
        },
        auto_deploy=True,
        ssm_access=True,
    )

    # TODO: https://linear.app/climate-policy-radar/issue/APP-584/standardise-naming-in-infra
    def generate_secret_key(project: str, aws_service: str, name: str):
        return f"/{project}/{aws_service}/{name}"

    backend_api_apprunner_vespa_instance_url = aws.ssm.Parameter(
        "backend-api-apprunner-vespa-instance-url",
        name=generate_secret_key("backend-api", "apprunner", "VESPA_INSTANCE_URL"),
        description="The URL string to connect to the vespa instance",
        type=aws.ssm.ParameterType.SECURE_STRING,
        # This value is managed directly in SSM
        value="PLACEHOLDER",
        opts=pulumi.ResourceOptions(
            # This ignores and changed values in SSM
            ignore_changes=["value"],
        ),
    )

    backend_api_apprunner_vespa_cloud_secret_token = aws.ssm.Parameter(
        "backend-api-apprunner-vespa-cloud-secret-token",
        name=generate_secret_key(
            "backend-api", "apprunner", "VESPA_CLOUD_SECRET_TOKEN"
        ),
        description="The secret token to connect to the vespa cloud instance",
        type=aws.ssm.ParameterType.SECURE_STRING,
        # This value is managed directly in SSM
        value="PLACEHOLDER",
        opts=pulumi.ResourceOptions(
            # This ignores and changed values in SSM
            ignore_changes=["value"],
        ),
    )

    # Create the new service with the same configuration as the old one
    new_backend = AppRunnerService(
        name=NAME_PREFIX,
        config=config,
        image_identifier=image_identifier,
        env_vars=_create_backend_environment(),
        runtime_environment_secrets={
            "VESPA_INSTANCE_URL": backend_api_apprunner_vespa_instance_url.arn,
            "VESPA_CLOUD_SECRET_TOKEN": backend_api_apprunner_vespa_cloud_secret_token.arn,
        },
    )

    return new_backend


########################################################################
# Create ECR repo
########################################################################

ecr_repo = ECRRepository(
    "navigator-backend",
    config=ECRRepositoryConfig(image_scan_on_push=False),
)

# Export the repository URL for use in CI/CD pipelines
pulumi.export("ecr_repository_url", ecr_repo.repository.repository_url)
pulumi.export("ecr_repository_name", ecr_repo.repository.name)

# Get the concrete repository URL value
repository_url = ecr_repo.repository.repository_url.apply(lambda url: url)
repository_url.apply(lambda url: pulumi.info(f"Repository URL: {url}"))
docker_tag = CONFIG.require("docker_tag")
pulumi.info(f"Docker tag: {docker_tag}")
image_identifier = ecr_repo.repository.repository_url.apply(
    lambda url: f"{url}:{docker_tag}"
)
image_identifier.apply(lambda id: pulumi.info(f"Final image identifier: {id}"))


########################################################################
# Create bastion
########################################################################

bastion = create_bastion()

########################################################################
# Create backend service
########################################################################

# Create old service
vpc_connector = _create_backend_vpc_connector()

# Create new service
new_backend_service = create_new_backend_service(vpc_connector, image_identifier)
pulumi.export("apprunner_service_url", new_backend_service.service.service_url)
pulumi.export("new_apprunner_service_url", new_backend_service.service.service_url)

########################################################################
# Create GitHub Actions role
########################################################################

github_actions_role = GitHubActionsRole(
    name="navigator-backend-new-github-actions",
)

########################################################################
# Export bastion security group ID for other stacks
########################################################################

pulumi.export("bastion_security_group_id", CONFIG.require("vpc_security_group_bastion"))


########################################################################
# Reference to shared API services infra
########################################################################

ecs_infra = pulumi.StackReference(f"climatepolicyradar/ecs-infra/{target_environment}")
aws_env_stack = pulumi.StackReference(
    f"climatepolicyradar/aws_env/{target_environment}"
)
eu_west_1a_public_subnet_id = aws_env_stack.get_output("eu_west_1a_public_subnet_id")
eu_west_1b_public_subnet_id = aws_env_stack.get_output("eu_west_1b_public_subnet_id")
eu_west_1c_public_subnet_id = aws_env_stack.get_output("eu_west_1c_public_subnet_id")

# The IAM role that allows the ECS tasks to reach the RDS instance and adds an ingress rule on
# the existing RDS security group is managed in the families-api

########################################################################
# ECS Express Gateway service
########################################################################

ECS_NAME_PREFIX = f"{project}-api-{target_environment}"

# Task role: the IAM role the *running container* assumes.
ecs_task_role = aws.iam.Role(
    f"{ECS_NAME_PREFIX}-ecs-task-role",
    name=f"{ECS_NAME_PREFIX}-ecs-task-role",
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

# SSM access for any secrets the container reads at runtime.
aws.iam.RolePolicy(
    f"{ECS_NAME_PREFIX}-ecs-task-role-ssm-policy",
    role=ecs_task_role.id,
    policy=aws.iam.get_policy_document(
        statements=[
            aws.iam.GetPolicyDocumentStatementArgs(
                effect="Allow",
                actions=["ssm:GetParameters"],
                resources=[
                    f"arn:aws:ssm:eu-west-1:{account_id}:parameter/backend-api/*"
                ],
            )
        ]
    ).json,
)

aws.iam.RolePolicy(
    f"{ECS_NAME_PREFIX}-execution-role-ssm-policy",
    role=ecs_infra.get_output("task_execution_role_name"),
    policy=aws.iam.get_policy_document(
        statements=[
            aws.iam.GetPolicyDocumentStatementArgs(
                effect="Allow",
                actions=["ssm:GetParameters"],
                resources=[
                    f"arn:aws:ssm:eu-west-1:{account_id}:parameter/backend-api/*"
                ],
            )
        ]
    ).json,
)

# S3 access for the ECS task to read/write to the pipeline and document cache buckets.

ecs_s3_access_policy = aws.iam.Policy(
    f"{ECS_NAME_PREFIX}-s3-access-policy",
    policy=aws.iam.get_policy_document(
        statements=[
            aws.iam.GetPolicyDocumentStatementArgs(
                effect="Allow",
                actions=["s3:PutObject"],
                resources=[f"arn:aws:s3:::{CONFIG.require('pipeline_s3_bucket')}/*"],
            ),
            aws.iam.GetPolicyDocumentStatementArgs(
                effect="Allow",
                actions=["s3:ListBucket"],
                resources=[f"arn:aws:s3:::{CONFIG.require('pipeline_s3_bucket')}"],
            ),
            # document_cache_bucket: PutObject + GetObject
            aws.iam.GetPolicyDocumentStatementArgs(
                effect="Allow",
                actions=["s3:PutObject", "s3:GetObject"],
                resources=[f"arn:aws:s3:::{CONFIG.require('document_cache_bucket')}/*"],
            ),
        ]
    ).json,
    description="Policy to allow backend ECS task role to access pipeline and document cache S3 buckets",
)

aws.iam.RolePolicyAttachment(
    f"{ECS_NAME_PREFIX}-ecs-task-role-s3-policy-attachment",
    role=ecs_task_role.name,
    policy_arn=ecs_s3_access_policy.arn,
)

# SSM Parameters for values managed directly by Pulumi config

backend_api_ecs_database_url = aws.ssm.Parameter(
    "backend-api-ecs-database-url",
    name=f"/{project}-api/ECS/DATABASE_URL",
    description="Postgres connection string for the backend service",
    type=aws.ssm.ParameterType.SECURE_STRING,
    value=pulumi.Output.all(
        CONFIG.require("rds_username"),
        CONFIG.require_secret("rds_password"),
        CONFIG.require("rds_address"),
        CONFIG.require("rds_database"),
    ).apply(lambda args: f"postgresql://{args[0]}:{args[1]}@{args[2]}:5432/{args[3]}"),
)

backend_api_ecs_superuser_password = aws.ssm.Parameter(
    "backend-api-ecs-superuser-password",
    name=f"/{project}-api/ECS/SUPERUSER_PASSWORD",
    description="Password for the backend superuser account",
    type=aws.ssm.ParameterType.SECURE_STRING,
    value=CONFIG.require_secret("superuser_password"),
)

backend_api_ecs_secret_key = aws.ssm.Parameter(
    "backend-api-ecs-secret-key",
    name=f"/{project}-api/ECS/SECRET_KEY",
    description="Application secret key",
    type=aws.ssm.ParameterType.SECURE_STRING,
    value=CONFIG.require_secret("backend_secret_key"),
)

backend_api_ecs_token_secret_key = aws.ssm.Parameter(
    "backend-api-ecs-token-secret-key",
    name=f"/{project}-api/ECS/TOKEN_SECRET_KEY",
    description="Application token signing key",
    type=aws.ssm.ParameterType.SECURE_STRING,
    value=CONFIG.require_secret("backend_token_secret_key"),
)


backend_api_ecs_vespa_instance_url = aws.ssm.Parameter(
    "backend-api-ecs-vespa-instance-url",
    name=f"/{project}-api/ECS/VESPA_INSTANCE_URL",
    description="The URL string to connect to the vespa instance",
    type=aws.ssm.ParameterType.SECURE_STRING,
    # This value is managed directly in SSM
    value="PLACEHOLDER",
    opts=pulumi.ResourceOptions(
        # This ignores and changed values in SSM
        ignore_changes=["value"],
    ),
)

backend_api_ecs_vespa_cloud_secret_token = aws.ssm.Parameter(
    "backend-api-ecs-vespa-cloud-secret-token",
    name=f"/{project}-api/ECS/VESPA_CLOUD_SECRET_TOKEN",
    description="The secret token to connect to the vespa cloud instance",
    type=aws.ssm.ParameterType.SECURE_STRING,
    # This value is managed directly in SSM
    value="PLACEHOLDER",
    opts=pulumi.ResourceOptions(
        # This ignores and changed values in SSM
        ignore_changes=["value"],
    ),
)

backend_api_ecs_vespa_cert = aws.ssm.Parameter(
    "backend-api-ecs-vespa-cert",
    name=f"/{project}-api/ECS/VESPA_CERT",
    description="TLS certificate for connecting to Vespa",
    type=aws.ssm.ParameterType.SECURE_STRING,
    value="PLACEHOLDER",
    opts=pulumi.ResourceOptions(ignore_changes=["value"]),
)

backend_api_ecs_vespa_key = aws.ssm.Parameter(
    "backend-api-ecs-vespa-key",
    name=f"/{project}-api/ECS/VESPA_KEY",
    description="TLS private key for connecting to Vespa",
    type=aws.ssm.ParameterType.SECURE_STRING,
    value="PLACEHOLDER",
    opts=pulumi.ResourceOptions(ignore_changes=["value"]),
)

# Container config
primary_container = ExpressGatewayServicePrimaryContainerArgs(
    image=repository_url,
    container_port=8888,  # @related: PORT_NUMBER
    environments=[
        ExpressGatewayServicePrimaryContainerEnvironmentArgs(name=k, value=v)
        for k, v in _create_backend_environment_variables().items()
    ],
    secrets=[
        ExpressGatewayServicePrimaryContainerSecretArgs(
            name="VESPA_INSTANCE_URL",
            value_from=backend_api_ecs_vespa_instance_url.arn,
        ),
        ExpressGatewayServicePrimaryContainerSecretArgs(
            name="VESPA_CLOUD_SECRET_TOKEN",
            value_from=backend_api_ecs_vespa_cloud_secret_token.arn,
        ),
        ExpressGatewayServicePrimaryContainerSecretArgs(
            name="DATABASE_URL",
            value_from=backend_api_ecs_database_url.arn,
        ),
        ExpressGatewayServicePrimaryContainerSecretArgs(
            name="SUPERUSER_PASSWORD",
            value_from=backend_api_ecs_superuser_password.arn,
        ),
        ExpressGatewayServicePrimaryContainerSecretArgs(
            name="SECRET_KEY",
            value_from=backend_api_ecs_secret_key.arn,
        ),
        ExpressGatewayServicePrimaryContainerSecretArgs(
            name="TOKEN_SECRET_KEY",
            value_from=backend_api_ecs_token_secret_key.arn,
        ),
        ExpressGatewayServicePrimaryContainerSecretArgs(
            name="VESPA_CERT",
            value_from=backend_api_ecs_vespa_cert.arn,
        ),
        ExpressGatewayServicePrimaryContainerSecretArgs(
            name="VESPA_KEY",
            value_from=backend_api_ecs_vespa_key.arn,
        ),
    ],
)

ecs_express_service = ExpressGatewayService(
    f"{ECS_NAME_PREFIX}-api-ecs-express-service",
    service_name=ECS_NAME_PREFIX,
    cluster=ecs_infra.get_output("cluster_arn"),
    execution_role_arn=ecs_infra.get_output("task_execution_role_arn"),
    infrastructure_role_arn=ecs_infra.get_output("infrastructure_role_arn"),
    task_role_arn=ecs_task_role.arn,  # service-specific
    primary_container=primary_container,
    health_check_path="/health",
    cpu="4096",
    memory="8192",
    scaling_targets=[
        ExpressGatewayServiceScalingTargetArgs(
            auto_scaling_metric="REQUEST_COUNT_PER_TARGET",
            auto_scaling_target_value=500,
            min_task_count=3 if target_environment == "production" else 2,
            max_task_count=10 if target_environment == "production" else 4,
        ),
    ],
    network_configurations=[
        ExpressGatewayServiceNetworkConfigurationArgs(
            security_groups=[ecs_infra.get_output("alb_security_group_id")],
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
