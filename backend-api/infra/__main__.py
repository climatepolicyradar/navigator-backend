"""An AWS Python Pulumi program"""

import pulumi_aws as aws
from bastion import build_bastion
from plumbing import (
    create_rds_security_group,
    create_bastion_security_group,
    create_subnets,
)
from util.validate_aws_account import validate_aws_account

validate_aws_account()
RUNTIME = "python3.9"


# First build a default VPC
default_vpc = aws.ec2.DefaultVpc(
    "default-vpc",
    tags={
        "Name": "Default VPC",
    },
)

# Create a security group for the bastion using the VPC
sg_bastion = create_bastion_security_group(default_vpc)

# Create a security group to the RDS instance
sg_rds = create_rds_security_group(default_vpc, [sg_bastion.id])

# Plonk the bastion in the first availability zone
subnets = create_subnets()
bastion = build_bastion(sg_bastion, subnets[0].id)
