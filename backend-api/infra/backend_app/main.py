import json

import pulumi
import pulumi_aws as aws
from util.naming import DEFAULT_TAGS, NAME_PREFIX

CONFIG = pulumi.config.Config()
_S3_ACCESS_POLICY = {
    "Version": "2012-10-17",
    "Statement": [
        {
            "Action": ["s3:PutObject"],
            "Resource": f"arn:aws:s3:::{CONFIG.require('pipeline_s3_bucket')}/*",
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
        f"{NAME_PREFIX}-apprunner-instance-role",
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
        f"{NAME_PREFIX}-apprunner-s3-access-policy",
        policy=json.dumps(_S3_ACCESS_POLICY),
    )
    aws.iam.RolePolicyAttachment(
        f"{NAME_PREFIX}-apprunner-role-policy-attach-s3-access-policy",
        role=apprunner_instance_role.name,
        policy_arn=s3_access_policy.arn,
    )

    return apprunner_instance_role


def _get_apprunner_access_role() -> aws.iam.Role:
    apprunner_access_role = aws.iam.Role(
        f"{NAME_PREFIX}-apprunner-access-role",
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
        "OPENSEARCH_USER": CONFIG.require("opensearch_user"),
        "OPENSEARCH_PASSWORD": CONFIG.require("opensearch_password"),
        "OPENSEARCH_URL": CONFIG.require("opensearch_url"),
        "OPENSEARCH_INDEX_PREFIX": "navigator",
        "OPENSEARCH_REQUEST_TIMEOUT": "30",
        "OPENSEARCH_USE_SSL": "True",
        "OPENSEARCH_VERIFY_CERTS": "True",
        "OPENSEARCH_SSL_WARNINGS": "True",
        "OPENSEARCH_INDEX_EMBEDDING_DIM": "768",
        "SUPERUSER_EMAIL": CONFIG.require("superuser_email"),
        "SUPERUSER_PASSWORD": CONFIG.require("superuser_password"),
        "SECRET_KEY": CONFIG.require("backend_secret_key"),
        "CDN_DOMAIN": CONFIG.require("cdn_domain"),
        "PIPELINE_BUCKET": CONFIG.require("pipeline_s3_bucket"),
        "PUBLIC_APP_URL": f"https://{app_domain}",
        "VESPA_CERT": CONFIG.require("vespa_cert"),
        "VESPA_KEY": CONFIG.require("vespa_key"),
        # "VESPA_SEARCH_LIMIT": "150",  # default
        # "VESPA_SEARCH_MATCHES_PER_DOC": "20", # default
        "VESPA_URL": CONFIG.require("vespa_url"),
        "AWS_REGION": "eu-west-1",
        "DEVELOPMENT_MODE": "False",
        "DOCUMENT_CACHE_BUCKET": CONFIG.require("document_cache_bucket"),
        "INGEST_CYCLE_START": CONFIG.require("ingest_cycle_start"),
    }

    return environment


def _create_apprunner_config() -> aws.apprunner.ServiceSourceConfigurationArgs:
    # Create the main config for the backend AppRunner service
    account_id = aws.get_caller_identity().account_id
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


def create_backend_service() -> aws.apprunner.Service:
    auto_scaling_config = _create_backend_auto_scaling_config()
    vpc_connector = _create_backend_vpc_connector()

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
