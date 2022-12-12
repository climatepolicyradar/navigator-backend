import json
import pathlib

import pulumi
import pulumi_aws as aws

from util.naming import AMAZON_OWNER_ID, NAME_PREFIX, default_tags


CONFIG = pulumi.Config()
_START_SSH_POLICY = json.dumps(
    {
        "Version": "2012-10-17",
        "Statement": [
            {
                "Effect": "Allow",
                "Action": [
                    "ssm:StartSession",
                ],
                "Resource": "arn:aws:ssm:*:*:document/AWS-StartSSHSession",
            },
        ],
    }
)


def _get_bastion_ami() -> aws.ec2.AwaitableGetAmiResult:
    return aws.ec2.get_ami(
        filters=[
            aws.ec2.GetAmiFilterArgs(
                name="name",
                values=["amzn2-ami-hvm-*"],
            ),
        ],
        owners=[AMAZON_OWNER_ID],  # This owner ID is Amazon
        most_recent=True,
    )


def _get_instance_profile_for_bastion() -> aws.iam.InstanceProfile:
    instance_profile_role = aws.iam.Role(
        f"{NAME_PREFIX}-bastion-role",
        assume_role_policy=json.dumps(
            {
                "Version": "2012-10-17",
                "Statement": [
                    {
                        "Action": "sts:AssumeRole",
                        "Effect": "Allow",
                        "Sid": "",
                        "Principal": {
                            "Service": "ec2.amazonaws.com",
                        },
                    },
                ],
            }
        ),
        tags=default_tags,
    )

    policy = aws.iam.Policy(
        "allow-ssh-over-ssm",
        policy=_START_SSH_POLICY,
    )

    # policy attachments for bastion role
    aws.iam.RolePolicyAttachment(
        "bastion-role-policy-attach-AmazonSSMManagedInstanceCore",
        role=instance_profile_role.name,
        policy_arn="arn:aws:iam::aws:policy/AmazonSSMManagedInstanceCore",
    )
    aws.iam.RolePolicyAttachment(
        "bastion-role-policy-attach-allow-ssh-over-ssm",
        role=instance_profile_role.name,
        policy_arn=policy.arn,
    )

    return aws.iam.InstanceProfile(
        "bastion-instance-profile",
        role=instance_profile_role.name,
        tags=default_tags,
    )


def create_bastion() -> aws.ec2.Instance:
    bastion_ami = _get_bastion_ami()
    bastion_profile = _get_instance_profile_for_bastion()
    sg_bastion_id = CONFIG.require("vpc_security_group_bastion")
    subnet_id = CONFIG.require("vpc_public_subnet_1_id")

    bastion_extra = pathlib.Path(__file__) / ".." / "bastion_extra.sh"
    with open(bastion_extra.resolve()) as f:
        user_data = f.read()
        rds_username = CONFIG.require("rds_username")
        rds_password = CONFIG.require("rds_password")
        rds_address = CONFIG.require("rds_address")
        rds_url = f"postgresql://{rds_username}:{rds_password}@{rds_address}:5432/navigator",
        user_data += "echo \"# DO NOT EDIT: WILL BE DESTROYED ON REDEPLOY\" >> /etc/BASTION-ENV\n"
        user_data += "echo \"#\" >> /etc/BASTION-ENV\n"
        user_data += "echo \"# Useful Env Vars:\" >> /etc/BASTION-ENV\n"
        user_data += f"echo \"export RDS_LOCATION={rds_url}\" >> /etc/BASTION-ENV\n"

    bastion_instance_name = f"{NAME_PREFIX}-bastion-server"
    tags = dict(default_tags)
    tags["Name"] = bastion_instance_name
    instance = aws.ec2.Instance(
        bastion_instance_name,
        ami=bastion_ami.id,
        associate_public_ip_address=True,
        instance_type=aws.ec2.InstanceType.T2_NANO,
        vpc_security_group_ids=[sg_bastion_id],
        subnet_id=subnet_id,
        user_data=user_data,
        user_data_replace_on_change=True,  # recreate bastion when setup script changes
        tags=tags,
        iam_instance_profile=bastion_profile.name,
    )

    pulumi.export("bastion.id", instance.id)
    return instance
