import pulumi
import pulumi_aws as aws
from util.naming import default_tag


def create_bastion_security_group(
    default_vpc: aws.ec2.DefaultVpc,
) -> aws.ec2.SecurityGroup:

    # Security groups control traffic flow between applications running inside our VPC
    return aws.ec2.SecurityGroup(
        "bastion-security-group",
        description="Enable SSH access",
        vpc_id=default_vpc.id,
        ingress=[
            aws.ec2.SecurityGroupIngressArgs(
                protocol="tcp",
                from_port=22,
                to_port=22,
                cidr_blocks=["0.0.0.0/0"],
            )
        ],
        egress=[
            aws.ec2.SecurityGroupEgressArgs(
                protocol="-1",  # -1 means ALL protocols
                from_port=0,
                to_port=0,
                cidr_blocks=["0.0.0.0/0"],
            )
        ],
        tags=default_tag,
    )


def create_apps_security_group(
    default_vpc: aws.ec2.DefaultVpc,
) -> aws.ec2.SecurityGroup:

    # Security groups control traffic flow between applications running inside our VPC
    return aws.ec2.SecurityGroup(
        "navigator-security-group",
        description="Enable HTTP access",
        vpc_id=default_vpc.id,
        ingress=[
            aws.ec2.SecurityGroupIngressArgs(
                protocol="tcp",
                from_port=80,
                to_port=8888,
                cidr_blocks=["0.0.0.0/0"],
            )
        ],
        tags=default_tag,
    )


def create_rds_security_group(
    default_vpc: aws.ec2.DefaultVpc, security_groups: list[pulumi.Output[str]]
) -> aws.ec2.SecurityGroup:
    return aws.ec2.SecurityGroup(
        "vpc-to-rds",
        description="VPC to communicate with postgres RDS instance",
        vpc_id=default_vpc.id,
        ingress=[
            aws.ec2.SecurityGroupIngressArgs(
                from_port=5432,
                to_port=5432,
                protocol="tcp",
                cidr_blocks=[default_vpc.cidr_block],
                security_groups=security_groups,
            )
        ],
        tags=default_tag,
    )


def create_subnets():
    subnet_az1 = aws.ec2.DefaultSubnet(
        "default-az-1",
        availability_zone="eu-west-2a",  # TODO make this dynamic
        tags={
            "Name": "Default subnet for eu-west-2a",
        },
    )

    subnet_az2 = aws.ec2.DefaultSubnet(
        "default-az-2",
        availability_zone="eu-west-2b",  # TODO make this dynamic
        tags={
            "Name": "Default subnet for eu-west-2b",
        },
    )

    subnet_az3 = aws.ec2.DefaultSubnet(
        "default-az-3",
        availability_zone="eu-west-2c",  # TODO make this dynamic
        tags={
            "Name": "Default subnet for eu-west-2c",
        },
    )

    # NOTE: As of moving away from EB we will no longer need
    # to expose subnets and subnet_ids
    subnets = [subnet_az1, subnet_az2, subnet_az3]
    # subnet_ids =
    pulumi.Output.all(subnet_az1.id, subnet_az2.id, subnet_az3.id).apply(
        lambda az: f"{az[0]},{az[1]},{az[2]}"
    )

    return subnets
