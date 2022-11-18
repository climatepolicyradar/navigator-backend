import json
import pathlib
from typing import Optional
import pulumi
import pulumi_aws as aws
from util.naming import AMAZON_OwNER_ID, default_tag


CONFIG = pulumi.Config()

START_SSH_POLICY = json.dumps(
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


def build_bastion(
    sg_bastion: aws.ec2.SecurityGroup,
    subnet_id: Optional[pulumi.Input[str]],
    public_key: str,
):

    return create_bastion_instance(
        get_instance_profile_for_bastion(),
        get_bastion_ami(),
        get_key_pair(public_key),
        sg_bastion,
        subnet_id,
    )


def get_bastion_ami() -> aws.ec2.AwaitableGetAmiResult:
    return aws.ec2.get_ami(
        filters=[
            aws.ec2.GetAmiFilterArgs(
                name="name",
                values=["amzn2-ami-hvm-*"],
            ),
        ],
        owners=[AMAZON_OwNER_ID],  # This owner ID is Amazon
        most_recent=True,
    )


def get_key_pair(public_key: str) -> aws.ec2.KeyPair:
    return aws.ec2.KeyPair(
        "bastion-ssh-key",
        key_name=f"bastion-{pulumi.get_stack()}-ssh-key",
        public_key=public_key,
        tags=default_tag,
    )


def get_instance_profile_for_bastion() -> aws.iam.InstanceProfile:
    instance_profile_role = aws.iam.Role(
        "bastion-role",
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
        tags=default_tag,
    )

    policy = aws.iam.Policy(
        "allow-ssh-over-ssm",
        policy=START_SSH_POLICY,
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
        tags=default_tag,
    )


def create_bastion_instance(
    bastion_profile: aws.iam.InstanceProfile,
    bastion_ami: aws.ec2.AwaitableGetAmiResult,
    keypair: aws.ec2.KeyPair,
    security_group_bastion: aws.ec2.SecurityGroup,
    subnet_id: Optional[pulumi.Input[str]],
):

    bastion_extra = pathlib.Path(__file__) / ".." / "bastion_extra.sh"
    with open(bastion_extra.resolve()) as f:
        user_data = f.read()

    instance = aws.ec2.Instance(
        "bastion-server",
        ami=bastion_ami.id,
        associate_public_ip_address=True,
        instance_type=aws.ec2.InstanceType.T2_NANO,
        key_name=keypair.key_name,
        vpc_security_group_ids=[security_group_bastion.id],
        subnet_id=subnet_id,
        user_data=user_data,
        tags=default_tag,
        iam_instance_profile=bastion_profile.name,
    )

    pulumi.export("bastion.public_dns", instance.public_dns)
    pulumi.export("bastion.public_ip", instance.public_ip)
    pulumi.export("bastion.id", instance.id)
