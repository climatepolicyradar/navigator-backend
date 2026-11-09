from dataclasses import dataclass
from typing import Any, Dict, Optional

import pulumi  # type: ignore
import pulumi_aws as aws  # type: ignore

from resources.util import tag_name


@dataclass
class ECRRepositoryConfig:
    image_scan_on_push: bool = True
    image_tag_mutability: str = "MUTABLE"
    max_tagged_images: int = 30
    expire_untagged_days: int = 1
    enable_lifecycle_policy: bool = True


class ECRRepository(pulumi.ComponentResource):
    """A component resource for creating an ECR repository with proper permissions.

    :param name: Unique name for the component
    :type name: str
    :param opts: Resource options
    :type opts: Optional[pulumi.ResourceOptions]
    """

    def __init__(
        self,
        name: str,
        config: ECRRepositoryConfig,
        tags: Optional[Dict[str, str]] = None,
        opts: Optional[pulumi.ResourceOptions] = None,
    ):
        # The component type string is part of the URN, and children inherit it
        # as a prefix, so renaming it makes Pulumi see every existing repository
        # as a delete plus a create. The repositories are protected, so that
        # surfaces as a failed preview rather than data loss, but it blocks all
        # deployments until state is rewritten. Keep this string as it is.
        super().__init__("pkg:index:ECRRepository", name, None, opts)
        self._name = name
        self._name_prefix = tag_name()

        # Set default tags first, then extend/override with user tags if provided
        default_tags = {
            "CPR-Created-By": "pulumi",
            "CPR-Pulumi-Stack-Name": pulumi.get_stack(),
            "CPR-Pulumi-Project-Name": pulumi.get_project(),
            "CPR-Tag": self._name_prefix,
        }

        # If user provided tags, update defaults with them (user tags take precedence)
        self.tags = default_tags | (tags or {})

        # Create ECR Repository
        self.repository = self._create_ecr_repo(config, opts)

        # Create Standard ECR Lifecycle Policy
        outputs: Dict[str, Any] = {
            "repository_url": self.repository.repository_url,
            "repository_arn": self.repository.arn,
        }

        if config.enable_lifecycle_policy:
            self.lifecycle_policy = self._create_lifecycle_policy(config, opts)
            outputs["lifecycle_policy_id"] = self.lifecycle_policy.id

        self.register_outputs(outputs)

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

    def _create_lifecycle_policy(
        self, config: ECRRepositoryConfig, opts: Optional[pulumi.ResourceOptions] = None
    ) -> aws.ecr.LifecyclePolicy:
        resource_opts = pulumi.ResourceOptions.merge(
            pulumi.ResourceOptions(parent=self),
            opts or pulumi.ResourceOptions(),
        )
        lifecycle_doc = aws.ecr.get_lifecycle_policy_document(
            rules=[
                aws.ecr.GetLifecyclePolicyDocumentRuleArgs(
                    priority=1,
                    description=(
                        f"Expire untagged images older than {config.expire_untagged_days} day(s)"
                    ),
                    selection=aws.ecr.GetLifecyclePolicyDocumentRuleSelectionArgs(
                        tag_status="untagged",
                        count_type="sinceImagePushed",
                        count_unit="days",
                        count_number=config.expire_untagged_days,
                    ),
                    action=aws.ecr.GetLifecyclePolicyDocumentRuleActionArgs(
                        type="expire"
                    ),
                ),
                aws.ecr.GetLifecyclePolicyDocumentRuleArgs(
                    priority=2,
                    description=(
                        f"Retain only the latest {config.max_tagged_images} tagged images"
                    ),
                    selection=aws.ecr.GetLifecyclePolicyDocumentRuleSelectionArgs(
                        tag_status="tagged",
                        tag_pattern_lists=["*"],
                        count_type="imageCountMoreThan",
                        count_number=config.max_tagged_images,
                    ),
                    action=aws.ecr.GetLifecyclePolicyDocumentRuleActionArgs(
                        type="expire"
                    ),
                ),
            ]
        )
        return aws.ecr.LifecyclePolicy(
            f"{self._name}-lifecycle-policy",
            repository=self.repository.name,
            policy=lifecycle_doc.json,
            opts=resource_opts,
        )
