"""An AWS Python Pulumi program"""

import json
import sys
from pathlib import Path

import pulumi  # type: ignore
import pulumi_aws as aws  # type: ignore

sys.path.append(str(Path(__file__).parent.parent))

from bastion import create_bastion
from util.naming import DEFAULT_TAGS, NAME_PREFIX

from resources.app_runner_service import (
    AppRunnerConfig,
    AppRunnerService,
    HealthCheckConfig,
    VpcConfig,
)
from resources.ecr_repository import ECRRepository, ECRRepositoryConfig, PolicyOptions
from resources.github_actions_role import GitHubActionsRole
from resources.util import validate_aws_account, validate_stack_and_branch

validate_aws_account()
validate_stack_and_branch()

RUNTIME = "python3.9"
CONFIG = pulumi.Config()


_S3_ACCESS_POLICY = {
    "Version": "2012-10-17",
    "Statement": [
        {
            "Action": ["s3:PutObject"],
            "Resource": f"arn:aws:s3:::{CONFIG.require('pipeline_s3_bucket')}/*",
            "Effect": "Allow",
        },
        {
            "Action": ["s3:ListBucket"],
            "Resource": f"arn:aws:s3:::{CONFIG.require('pipeline_s3_bucket')}",
            "Effect": "Allow",
        },
        {
            "Action": ["s3:PutObject", "s3:GetObject"],
            "Resource": f"arn:aws:s3:::{CONFIG.require('document_cache_bucket')}/*",
            "Effect": "Allow",
        },
    ],
}
_ECR_ACCESS_POLICY = {
    "Version": "2012-10-17",
    "Statement": [
        {
            "Effect": "Allow",
            "Action": [
                "ecr:GetDownloadUrlForLayer",
                "ecr:BatchGetImage",
                "ecr:DescribeImages",
                "ecr:GetAuthorizationToken",
                "ecr:BatchCheckLayerAvailability",
            ],
            "Resource": "*",
        }
    ],
}


def _get_apprunner_instance_role() -> aws.iam.Role:
    apprunner_instance_role = aws.iam.Role(
        f"{NAME_PREFIX}-apprunner-instance-role-old",
        assume_role_policy=json.dumps(
            {
                "Version": "2012-10-17",
                "Statement": [
                    {
                        "Action": "sts:AssumeRole",
                        "Effect": "Allow",
                        "Sid": "",
                        "Principal": {
                            "Service": "tasks.apprunner.amazonaws.com",
                        },
                    },
                ],
            }
        ),
        tags=DEFAULT_TAGS,
    )

    s3_access_policy = aws.iam.Policy(
        f"{NAME_PREFIX}-apprunner-s3-access-policy-old",
        policy=json.dumps(_S3_ACCESS_POLICY),
    )
    aws.iam.RolePolicyAttachment(
        f"{NAME_PREFIX}-apprunner-role-policy-attach-s3-access-policy-old",
        role=apprunner_instance_role.name,
        policy_arn=s3_access_policy.arn,
    )

    return apprunner_instance_role


def _get_apprunner_access_role() -> aws.iam.Role:
    apprunner_access_role = aws.iam.Role(
        f"{NAME_PREFIX}-apprunner-access-role-old",
        assume_role_policy=json.dumps(
            {
                "Version": "2012-10-17",
                "Statement": [
                    {
                        "Action": "sts:AssumeRole",
                        "Effect": "Allow",
                        "Sid": "",
                        "Principal": {
                            "Service": "build.apprunner.amazonaws.com",
                        },
                    },
                ],
            }
        ),
        tags=DEFAULT_TAGS,
    )

    ecr_access_policy = aws.iam.Policy(
        f"{NAME_PREFIX}-apprunner-ecr-access-policy",
        policy=json.dumps(_ECR_ACCESS_POLICY),
    )
    aws.iam.RolePolicyAttachment(
        f"{NAME_PREFIX}-apprunner-role-policy-attach-ecr-access-policy",
        role=apprunner_access_role.name,
        policy_arn=ecr_access_policy.arn,
    )

    return apprunner_access_role


def _create_backend_environment() -> dict[str, str]:
    # Create the environment config required for the backend service
    rds_username = CONFIG.require("rds_username")
    rds_password = CONFIG.require("rds_password")
    rds_address = CONFIG.require("rds_address")
    rds_database = CONFIG.require("rds_database")
    app_domain = CONFIG.require("app_domain")
    environment: dict[str, str] = {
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
    }

    return environment


def _create_apprunner_config() -> aws.apprunner.ServiceSourceConfigurationArgs:
    # Create the main config for the backend AppRunner service
    image_identifier = f"{CONFIG.require('ecr_uri')}:{CONFIG.require('docker_tag')}"
    env = _create_backend_environment()

    image_config = (
        aws.apprunner.ServiceSourceConfigurationImageRepositoryImageConfigurationArgs(
            port="8888",
            runtime_environment_variables=env,
        )
    )

    ecr_repo = aws.apprunner.ServiceSourceConfigurationImageRepositoryArgs(
        image_identifier=image_identifier,
        image_repository_type="ECR",
        image_configuration=image_config,
    )

    return aws.apprunner.ServiceSourceConfigurationArgs(
        auto_deployments_enabled=False,
        image_repository=ecr_repo,
        authentication_configuration=aws.apprunner.ServiceSourceConfigurationAuthenticationConfigurationArgs(
            access_role_arn=_get_apprunner_access_role().arn,
        ),
    )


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


def _create_backend_auto_scaling_config() -> (
    aws.apprunner.AutoScalingConfigurationVersion
):
    # Create a scaling configuration based on config
    scaling_config = aws.apprunner.AutoScalingConfigurationVersion(
        f"{NAME_PREFIX}-scaling-cfg",
        auto_scaling_configuration_name=f"{NAME_PREFIX}-scaling-cfg",
        max_concurrency=int(CONFIG.require("apprunner_backend_max_concurrency")),
        max_size=int(CONFIG.require("apprunner_backend_max_instance_count")),
        min_size=int(CONFIG.require("apprunner_backend_min_instance_count")),
        tags={
            "Name": f"{NAME_PREFIX}-scaling-cfg",
        },
    )

    return scaling_config


def create_backend_service(
    vpc_connector: aws.apprunner.VpcConnector,
) -> aws.apprunner.Service:
    auto_scaling_config = _create_backend_auto_scaling_config()

    # Create the backend AppRunner app instance
    app_tags = dict(DEFAULT_TAGS)
    app_tags["Name"] = f"{NAME_PREFIX}-app"
    backend_app = aws.apprunner.Service(
        resource_name=f"{NAME_PREFIX}-app",
        service_name=f"{NAME_PREFIX}-app",
        instance_configuration=aws.apprunner.ServiceInstanceConfigurationArgs(
            cpu="4 vCPU",
            memory="8 GB",
            instance_role_arn=_get_apprunner_instance_role().arn,
        ),
        source_configuration=_create_apprunner_config(),
        network_configuration=aws.apprunner.ServiceNetworkConfigurationArgs(
            egress_configuration=aws.apprunner.ServiceNetworkConfigurationEgressConfigurationArgs(
                egress_type="VPC",
                vpc_connector_arn=vpc_connector.arn,
            ),
        ),
        auto_scaling_configuration_arn=auto_scaling_config.arn,
        health_check_configuration=aws.apprunner.ServiceHealthCheckConfigurationArgs(
            path="/health",
            protocol="HTTP",
        ),
        tags=app_tags,
    )

    return backend_app


def create_new_backend_service(
    vpc_connector: aws.apprunner.VpcConnector,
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
        auto_deploy=False,
    )

    # Create the new service with the same configuration as the old one
    new_backend = AppRunnerService(
        name=NAME_PREFIX,
        config=config,
        image_identifier=f"{CONFIG.require('ecr_uri')}:{CONFIG.require('docker_tag')}",
        env_vars=_create_backend_environment(),
    )

    return new_backend


########################################################################
# Create ECR repo
########################################################################

# Create ECR repo in production account
ecr_repo = ECRRepository(
    "navigator-backend",
    config=ECRRepositoryConfig(
        principal_service=PolicyOptions.APPRUNNER, image_scan_on_push=False
    ),
    opts=pulumi.ResourceOptions(
        import_="navigator-backend" if pulumi.get_stack() == "production" else None
    ),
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
backend_service = create_backend_service(vpc_connector)
pulumi.export("apprunner_service_url", backend_service.service_url)

# Create new service
new_backend_service = create_new_backend_service(vpc_connector)
pulumi.export("new_apprunner_service_url", new_backend_service.service.service_url)

########################################################################
# Create GitHub Actions role
########################################################################

github_actions_role = GitHubActionsRole(
    name="navigator-backend-new-github-actions",
)
