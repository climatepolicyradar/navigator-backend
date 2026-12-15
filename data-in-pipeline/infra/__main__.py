from pathlib import Path

import components.aws as components_aws
import pulumi
import pulumi_aws as aws

config = pulumi.Config()
environment = pulumi.get_stack()
name = pulumi.get_project()

ROOT_DIR = Path(__file__).parent.parent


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
