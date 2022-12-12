"""An AWS Python Pulumi program"""
import pulumi

from backend_app import create_backend_service
from bastion import create_bastion
from util.validate_aws_account import validate_aws_account


validate_aws_account()
RUNTIME = "python3.9"
CONFIG = pulumi.Config()

bastion = create_bastion()
backend_service = create_backend_service()
