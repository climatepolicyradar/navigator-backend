"""An AWS Python Pulumi program"""

import pulumi  # type: ignore
from bastion.main import create_bastion
from resources.ecr_repository import ECRRepository, ECRRepositoryConfig
from resources.util import validate_aws_account, validate_stack_and_branch

validate_aws_account()
validate_stack_and_branch()

RUNTIME = "python3.9"
CONFIG = pulumi.Config()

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
# Export bastion security group ID for other stacks
########################################################################

pulumi.export("bastion_security_group_id", CONFIG.require("vpc_security_group_bastion"))
