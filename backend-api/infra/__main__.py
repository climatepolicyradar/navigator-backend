"""An AWS Python Pulumi program"""

import pulumi
from backend_app import create_backend_service
from bastion import create_bastion
from util.validate_aws_account import validate_aws_account, validate_stack_and_branch

validate_aws_account()
validate_stack_and_branch()

RUNTIME = "python3.9"
CONFIG = pulumi.Config()

bastion = create_bastion()
backend_service = create_backend_service()

pulumi.export("apprunner_service_url", backend_service.service_url)
pulumi.export("apprunner_service_id", backend_service.service_id)
