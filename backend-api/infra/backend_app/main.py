import pulumi
import pulumi_aws as aws

from util.naming import NAME_PREFIX, default_tags

CONFIG = pulumi.config.Config()
SMALL_INSTANCE = aws.apprunner.ServiceInstanceConfigurationArgs()
BIG_INSTANCE = aws.apprunner.ServiceInstanceConfigurationArgs(
    cpu="2 vCPU",
    memory="4 GB",
    instance_role_arn=CONFIG.require("apprunner_backend_instance_role_arn"),
)


def _get_ecr_access_role_arn(account_id) -> str:
    # This can be found in IAM -> Roles
    return f"arn:aws:iam::{account_id}:role/service-role/AppRunnerECRAccessRole"


def _create_backend_environment() -> dict[str, str]:
    # Create the environment config required for the backend service
    rds_username = CONFIG.require("rds_username")
    rds_password = CONFIG.require("rds_password")
    rds_address = CONFIG.require("rds_address")
    app_domain = CONFIG.require("app_domain")
    environment: dict[str, str] = {
        "DATABASE_URL": f"postgresql://{rds_username}:{rds_password}@{rds_address}:5432/navigator",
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
        "PASSWORD_RESET_TOKEN_EXPIRY_MINUTES": "30",
        "SENDGRID_ENABLED": CONFIG.require("sendgrid_enabled"),
        "SENDGRID_API_KEY": CONFIG.require("sendgrid_api_key"),
        "SENDGRID_FROM_EMAIL": CONFIG.require("sendgrid_from_email"),
        "CDN_DOMAIN": CONFIG.require("cdn_domain"),
        "PIPELINE_BUCKET": CONFIG.require("pipeline_s3_bucket"),
        "PUBLIC_APP_URL": f"https://{app_domain}",
    }

    return environment


def _create_apprunner_config() -> aws.apprunner.ServiceSourceConfigurationArgs:
    # Create the main config for the backend AppRunner service
    account_id = aws.get_caller_identity().account_id
    image_identifier = CONFIG.require("backend_image_identifier")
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
            access_role_arn=_get_ecr_access_role_arn(account_id),
        ),
    )


def _create_backend_vpc_connector() -> aws.apprunner.VpcConnector:
    # Create a VPC connector to allow AppRunner instances to access private services
    vpc_connector_tags = dict(default_tags)
    vpc_connector_tags["Name"] = f"{NAME_PREFIX}-vpc-connector"
    vpc_connector = aws.apprunner.VpcConnector(
        f"{NAME_PREFIX}-vpc-connector",
        vpc_connector_name=vpc_connector_tags["Name"],
        security_groups=[CONFIG.require("vpc_security_group_backend")],
        subnets=[
            CONFIG.require("vpc_public_subnet_1_id"),
            CONFIG.require("vpc_public_subnet_2_id"),
            CONFIG.require("vpc_public_subnet_3_id"),
        ],
        tags=vpc_connector_tags,
    )

    return vpc_connector


def _create_backend_auto_scaling_config() -> aws.apprunner.AutoScalingConfigurationVersion:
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
    app_tags = dict(default_tags)
    app_tags["Name"] = f"{NAME_PREFIX}-app"
    backend_app = aws.apprunner.Service(
        resource_name=f"{NAME_PREFIX}-app",
        service_name=f"{NAME_PREFIX}-app",
        instance_configuration=BIG_INSTANCE,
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
