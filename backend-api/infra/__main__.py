"""An AWS Python Pulumi program"""
import pulumi
import pulumi_aws as aws
from pulumi_aws.rds.get_instance import AwaitableGetInstanceResult
from pulumi_aws.rds.get_instance import get_instance as get_rds_instance
from bastion import build_bastion
from plumbing import (
    create_rds_security_group,
    create_bastion_security_group,
    create_subnets,
)
from plumbing.main import create_apps_security_group
from util.naming import TAG
from util.validate_aws_account import validate_aws_account
from apprunner.main import BIG_INSTANCE, create_apprunner_config


default_tag = {
    "CPR-Created-By": "pulumi",
    "CPR-Pulumi-Stack-Name": pulumi.get_stack(),
    "CPR-Pulumi-Project-Name": pulumi.get_project(),
    "CPR-Tag": TAG,
}

validate_aws_account()
RUNTIME = "python3.9"
CONFIG = pulumi.Config()
BACKEND_ENV = {
}

IRELAND_RESOURCE = pulumi.ResourceOptions(
    provider=aws.Provider("eu-west-1", region="eu-west-1")
)


# First build a default VPC
default_vpc = aws.ec2.DefaultVpc(
    "default-vpc",
    tags={
        "Name": "Default VPC",
    },
)

# Create a security group for the bastion using the VPC
sg_bastion = create_bastion_security_group(default_vpc)

create_apps_security_group(default_vpc)

# Create a security group to the RDS instance
sg_rds = create_rds_security_group(default_vpc, [sg_bastion.id])

# Now add the rds instance to the security group
# TODO: Put this in config
database: AwaitableGetInstanceResult = get_rds_instance(db_instance_identifier="testapp-rds-instance")
# FIXME: I think we have to manually do this action above - as the RDS instance is not managed by pulumi
# I've tried to do this to no avail - this works doing it manually on the RDS instance

# Plonk the bastion in the first availability zone
subnets = create_subnets()
bastion = build_bastion(
    sg_bastion, 
    subnets[0].id,
    CONFIG.require("bastion_pub_key"),
)


# backend = aws.apprunner.Service(
#     resource_name=f"apprunner-{TAG}",
#     service_name=f"testapp-{TAG}",
#     opts=IRELAND_RESOURCE,
#     instance_configuration=BIG_INSTANCE,
#     source_configuration=create_apprunner_config(
#         account_id=aws.get_caller_identity().account_id,
#         image_identifier=CONFIG.require("image_identifier"),
#         env=BACKEND_ENV,
#     ),
#     tags=default_tag,
# )

# pulumi.export("backend service name", backend.service_name)
# pulumi.export("backend arn", backend.arn)
