import pulumi
import pulumi_aws as aws

from typing import Mapping, Optional


SMALL_INSTANCE = aws.apprunner.ServiceInstanceConfigurationArgs()
BIG_INSTANCE = aws.apprunner.ServiceInstanceConfigurationArgs(
    cpu="2 vCPU",
    memory="4 GB",
)


def get_ecr_access_role_arn(account_id) -> str:
    # This can be found in IAM -> Roles
    return f"arn:aws:iam::{account_id}:role/service-role/AppRunnerECRAccessRole"


def create_apprunner_config(
    account_id: str,
    image_identifier: str,
    env: Optional[pulumi.Input[Mapping[str, pulumi.Input[str]]]] = None,
) -> aws.apprunner.ServiceSourceConfigurationArgs:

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
            access_role_arn=get_ecr_access_role_arn(account_id),
        ),
    )
