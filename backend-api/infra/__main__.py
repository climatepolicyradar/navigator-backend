"""An AWS Python Pulumi program"""

import pulumi
from util.naming import TAG
from util.validate_aws_account import validate_aws_account

validate_aws_account()

default_tag = {
    "CPR-Created-By": "pulumi",
    "CPR-Pulumi-Stack-Name": pulumi.get_stack(),
    "CPR-Pulumi-Project-Name": pulumi.get_project(),
    "CPR-Tag": TAG,
}

RUNTIME = "python3.9"

