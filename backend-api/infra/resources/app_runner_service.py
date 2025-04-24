"""Pulumi component resources for frontend infrastructure."""

import json
from dataclasses import dataclass
from typing import Dict, Optional

import pulumi  # type: ignore
import pulumi_aws as aws  # type: ignore


@dataclass
class AppRunnerConfig:
    """Configuration for AppRunner service.

    :param max_concurrency: Maximum number of concurrent requests per instance
    :type max_concurrency: int
    :param max_instances: Maximum number of instances
    :type max_instances: int
    :param min_instances: Minimum number of instances
    :type min_instances: int
    :param port: Port to expose, defaults to 8080
    :type port: int
    :param cpu: CPU for the service, defaults to "1 vCPU"
    :type cpu: str
    :param memory: Memory for the service, defaults to "2 GB"
    :type memory: str
    :param region: Region to deploy the service to, defaults to eu-west-1
    :type region: str
    """

    max_concurrency: int
    max_instances: int
    min_instances: int
    port: int = 8080
    cpu: str = "1 vCPU"
    memory: str = "2 GB"
    region: str = "eu-west-1"


class AppRunnerService(pulumi.ComponentResource):
    """A component resource for creating an AppRunner service with associated IAM roles.

    :param name: Unique name for the component
    :type name: str
    :param config: AppRunner configuration settings
    :type config: AppRunnerConfig
    :param image_identifier: Image identifier for the service
    :type image_identifier: str
    :param env_vars: Environment variables for the service
    :type env_vars: Optional[Dict[str, str]]
    :param tags: Resource tags
    :type tags: Optional[Dict[str, str]]
    :param opts: Resource options
    :type opts: Optional[pulumi.ResourceOptions]
    :param auto_scaling_config_arn: Optional ARN for an existing auto scaling configuration
    :type auto_scaling_config_arn: Optional[str]
    """

    _APP_RUNNER_ACCESS_POLICY = {
        "Version": "2012-10-17",
        "Statement": [
            {
                "Action": "sts:AssumeRole",
                "Effect": "Allow",
                "Sid": "",
                "Principal": {"Service": "build.apprunner.amazonaws.com"},
            }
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

    def __init__(
        self,
        name: str,
        config: AppRunnerConfig,
        image_identifier: str,
        env_vars: Optional[Dict[str, str]] = None,
        tags: Optional[Dict[str, str]] = None,
        opts: Optional[pulumi.ResourceOptions] = None,
        auto_scaling_config_arn: Optional[str] = None,
    ):
        super().__init__("pkg:index:AppRunnerService", name, None, opts)

        project = pulumi.get_project()
        self._name = name
        self._name_prefix = self._get_name_prefix()
        self._opts = self._merge_opts(opts)

        # Set default tags
        self.tags = tags or {
            "CPR-Created-By": "pulumi",
            "CPR-Pulumi-Stack-Name": pulumi.get_stack(),
            "CPR-Pulumi-Project-Name": project,
            "CPR-Tag": self._name_prefix,
            "map-migrated": "mig46666",
        }

        # Create auto scaling config
        self.auto_scaling_config_arn = self._get_auto_scaling_config_arn(
            config, auto_scaling_config_arn
        )

        # Create IAM role for AppRunner
        self.access_role = self._create_access_role()

        # Create AppRunner service
        self.service = self._create_service(config, image_identifier, env_vars)

        self.register_outputs(
            {
                "service_name": self.service.service_name,
                "service_url": self.service.service_url,
                "service_arn": self.service.arn,
            }
        )

    def _get_name_prefix(self) -> str:
        """Create the default tag string to be used for any resource."""
        if not self._name.startswith("Navigator-") or self._name.endswith("-app"):
            return self._name

        project = pulumi.get_project()
        match project:
            case "frontend":
                return self._name.split("Navigator-")[-1]
            case "admin-frontend":
                return self._name.split("-app")[0]
            case "admin-backend":
                return self._name.split("-app")[0]
            case "backend":
                return self._name.split("-app")[0]
            case _:
                return self._name.split("-app")[0]

    def _get_auto_scaling_config_arn(
        self, config: AppRunnerConfig, auto_scaling_config_arn: Optional[str]
    ) -> str:
        """Get the appropriate auto scaling configuration ARN.

        For the main frontend (staging/production), creates a new config.
        For custom apps, uses the existing frontend's config ARN.
        """
        if auto_scaling_config_arn is None:
            # Create new scaling config for CPR frontends
            scaling_config = self._create_scaling_config(config)
            return str(scaling_config.arn)
        else:
            # Custom apps use existing frontend scaling config
            return auto_scaling_config_arn

    def _create_scaling_config(
        self, config: AppRunnerConfig
    ) -> aws.apprunner.AutoScalingConfigurationVersion:
        """Create AppRunner auto scaling configuration."""
        name = f"{self._name_prefix}-sc"
        return aws.apprunner.AutoScalingConfigurationVersion(
            name,
            auto_scaling_configuration_name=name,
            max_concurrency=config.max_concurrency,
            max_size=config.max_instances,
            min_size=config.min_instances,
            tags={"Name": name},
            opts=self._opts,
        )

    def _create_access_role(self) -> aws.iam.Role:
        """Create IAM role for AppRunner ECR access."""
        role = aws.iam.Role(
            f"{self._name_prefix}-apprunner-access-role",
            assume_role_policy=json.dumps(self._APP_RUNNER_ACCESS_POLICY),
            tags=self.tags,
            opts=self._opts,
        )

        policy = aws.iam.Policy(
            f"{self._name_prefix}-apprunner-ecr-access-policy",
            policy=json.dumps(self._ECR_ACCESS_POLICY),
            opts=self._opts,
        )

        aws.iam.RolePolicyAttachment(
            f"{self._name_prefix}-apprunner-role-policy-attach-ecr-access-policy",
            role=role.name,
            policy_arn=policy.arn,
            opts=self._opts,
        )

        return role

    def _merge_opts(
        self, opts: Optional[pulumi.ResourceOptions] = None
    ) -> pulumi.ResourceOptions:
        return pulumi.ResourceOptions.merge(
            pulumi.ResourceOptions(
                parent=self,
            ),
            opts or pulumi.ResourceOptions(),
        )

    def _create_service(
        self,
        config: AppRunnerConfig,
        image_identifier: str,
        env_vars: Optional[Dict[str, str]],
    ) -> aws.apprunner.Service:
        """Create AppRunner service."""
        # Create provider for the specific region
        provider = aws.Provider(
            f"{self._name_prefix}-app-runner-provider",
            region=config.region,
        )

        # Set resource options with the provider
        resource_opts = pulumi.ResourceOptions.merge(
            pulumi.ResourceOptions(provider=provider),
            self._opts,
        )

        return aws.apprunner.Service(
            resource_name=f"{self._name}-apprunner",
            service_name=self._name,
            instance_configuration=aws.apprunner.ServiceInstanceConfigurationArgs(
                cpu=config.cpu, memory=config.memory
            ),
            auto_scaling_configuration_arn=self.auto_scaling_config_arn,
            source_configuration=aws.apprunner.ServiceSourceConfigurationArgs(
                auto_deployments_enabled=False,
                image_repository=aws.apprunner.ServiceSourceConfigurationImageRepositoryArgs(
                    image_identifier=image_identifier,
                    image_repository_type="ECR",
                    image_configuration=aws.apprunner.ServiceSourceConfigurationImageRepositoryImageConfigurationArgs(
                        port=str(config.port),
                        runtime_environment_variables=env_vars,
                    ),
                ),
                authentication_configuration=aws.apprunner.ServiceSourceConfigurationAuthenticationConfigurationArgs(
                    access_role_arn=self.access_role.arn
                ),
            ),
            tags=self.tags,
            opts=resource_opts,
        )
