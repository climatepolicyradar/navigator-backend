"""Component resource for ECR repository creation."""

from dataclasses import dataclass
from typing import Any, Dict, Optional

import pulumi  # type: ignore
import pulumi_aws as aws  # type: ignore

from resources.util import PolicyOptions, tag_name


@dataclass
class ECRRepositoryConfig:
    image_scan_on_push: bool = True
    image_tag_mutability: str = "MUTABLE"
    principal_service: PolicyOptions = PolicyOptions.APPRUNNER


class ECRRepository(pulumi.ComponentResource):
    """A component resource for creating an ECR repository with proper permissions.

    :param name: Unique name for the component
    :type name: str
    :param opts: Resource options
    :type opts: Optional[pulumi.ResourceOptions]
    """

    _ECR_REPO_POLICY_APPRUNNER = {
        "Version": "2012-10-17",
        "Statement": [
            {
                "Sid": "CrossAccountPermission",
                "Effect": "Allow",
                "Principal": {"AWS": "arn:aws:iam::281621126254:root"},
                "Action": [
                    "ecr:BatchGetImage",
                    "ecr:GetDownloadUrlForLayer",
                ],
            },
            {
                "Effect": "Allow",
                "Principal": {"Service": "apprunner.amazonaws.com"},
                "Action": [
                    "ecr:BatchGetImage",
                    "ecr:GetDownloadUrlForLayer",
                ],
                "Condition": {
                    "StringLike": {
                        "aws:sourceArn": "arn:aws:apprunner:eu-west-1:281621126254:service/"
                    }
                },
            },
            {
                "Sid": "CrossAccountPermission",
                "Effect": "Allow",
                "Principal": {"AWS": "arn:aws:iam::073457443605:root"},
                "Action": [
                    "ecr:BatchGetImage",
                    "ecr:GetDownloadUrlForLayer",
                ],
            },
            {
                "Effect": "Allow",
                "Principal": {"Service": "apprunner.amazonaws.com"},
                "Action": [
                    "ecr:BatchGetImage",
                    "ecr:GetDownloadUrlForLayer",
                ],
                "Condition": {
                    "StringLike": {
                        "aws:sourceArn": "arn:aws:apprunner:eu-west-1:073457443605:service/"
                    }
                },
            },
        ],
    }
    _ECR_REPO_POLICY_ECS = {
        "Version": "2012-10-17",
        "Statement": [
            {
                "Sid": "CrossAccountPermission",
                "Effect": "Allow",
                "Principal": {"AWS": "arn:aws:iam::281621126254:root"},
                "Action": ["ecr:BatchGetImage", "ecr:GetDownloadUrlForLayer"],
            },
            {
                "Effect": "Allow",
                "Principal": {"Service": "ecs-tasks.amazonaws.com"},
                "Action": ["ecr:BatchGetImage", "ecr:GetDownloadUrlForLayer"],
                "Condition": {
                    "StringLike": {
                        "aws:sourceArn": "arn:aws:ecs:eu-west-1:281621126254:cluster/*"
                    }
                },
            },
            {
                "Sid": "CrossAccountPermission",
                "Effect": "Allow",
                "Principal": {"AWS": "arn:aws:iam::073457443605:root"},
                "Action": ["ecr:BatchGetImage", "ecr:GetDownloadUrlForLayer"],
            },
            {
                "Effect": "Allow",
                "Principal": {"Service": "ecs-tasks.amazonaws.com"},
                "Action": ["ecr:BatchGetImage", "ecr:GetDownloadUrlForLayer"],
                "Condition": {
                    "StringLike": {
                        "aws:sourceArn": "arn:aws:ecs:eu-west-1:073457443605:cluster/*"
                    }
                },
            },
        ],
    }

    def __init__(
        self,
        name: str,
        config: ECRRepositoryConfig,
        tags: Optional[Dict[str, str]] = None,
        opts: Optional[pulumi.ResourceOptions] = None,
    ):
        super().__init__("pkg:index:ECRRepository", name, None, opts)
        self._name = name
        self._name_prefix = tag_name()

        # Set default tags first, then extend/override with user tags if provided
        default_tags = {
            "CPR-Created-By": "pulumi",
            "CPR-Pulumi-Stack-Name": pulumi.get_stack(),
            "CPR-Pulumi-Project-Name": pulumi.get_project(),
            "CPR-Tag": self._name_prefix,
            "map-migrated": "mig46666",
        }

        # If user provided tags, update defaults with them (user tags take precedence)
        self.tags = default_tags | (tags or {})

        # Create ECR Repository
        self.repository = self._create_ecr_repo(config, opts)

        # Set repository policy
        self.repository_policy = self._create_policy(config, opts)

        self.register_outputs(
            {
                "repository_url": self.repository.repository_url,
                "repository_arn": self.repository.arn,
            }
        )

    def _create_ecr_repo(
        self, config: ECRRepositoryConfig, opts: Optional[pulumi.ResourceOptions] = None
    ) -> aws.ecr.Repository:
        # Allow user options to override our defaults.
        resource_opts = pulumi.ResourceOptions.merge(
            pulumi.ResourceOptions(parent=self, protect=True),
            opts or pulumi.ResourceOptions(),
        )
        return aws.ecr.Repository(
            self._name,
            name=self._name,
            image_scanning_configuration=aws.ecr.RepositoryImageScanningConfigurationArgs(
                scan_on_push=config.image_scan_on_push,
            ),
            image_tag_mutability=config.image_tag_mutability,
            opts=resource_opts,
        )

    def _get_ecr_repo_policy(self, principal_service: PolicyOptions) -> Dict[str, Any]:
        if principal_service == PolicyOptions.ECS:
            return self._ECR_REPO_POLICY_ECS
        elif principal_service == PolicyOptions.APPRUNNER:
            return self._ECR_REPO_POLICY_APPRUNNER
        raise ValueError(f"Invalid principal service: {principal_service}")

    def _create_policy(
        self, config: ECRRepositoryConfig, opts: Optional[pulumi.ResourceOptions] = None
    ) -> aws.ecr.RepositoryPolicy:
        # Allow user options to override our defaults.
        resource_opts = pulumi.ResourceOptions.merge(
            pulumi.ResourceOptions(parent=self, protect=True),
            opts or pulumi.ResourceOptions(),
        )
        return aws.ecr.RepositoryPolicy(
            f"{self._name}-policy",
            repository=self.repository.name,
            policy=pulumi.Output.json_dumps(
                self._get_ecr_repo_policy(config.principal_service)
            ),
            opts=resource_opts,
        )
