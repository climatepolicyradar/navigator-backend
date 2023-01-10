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
                "Action": [
                    "ssm:StartSession",
                ],
                "Resource": "arn:aws:ssm:*:*:document/AWS-StartSSHSession",
                "Effect": "Allow",
            },
        ],
    }
)
_S3_ACCESS_POLICY = json.dumps(
    {
        "Version": "2012-10-17",
        "Statement": [
            {
                "Action": ["s3:GetObject"],
                "Resource": f"arn:aws:s3:::{CONFIG.require('pipeline_s3_bucket')}/*",
                "Effect": "Allow",
            },
            {
                "Action": ["s3:ListBucket"],
                "Resource": f"arn:aws:s3:::{CONFIG.require('pipeline_s3_bucket')}",
                "Effect": "Allow",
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

    # Policy attachments for bastion role
    aws.iam.RolePolicyAttachment(
        "bastion-role-policy-attach-AmazonSSMManagedInstanceCore",
        role=instance_profile_role.name,
        policy_arn="arn:aws:iam::aws:policy/AmazonSSMManagedInstanceCore",
    )

    # Allow SSH over SSM
    ssh_over_ssm_policy = aws.iam.Policy(
        "allow-ssh-over-ssm",
        policy=_START_SSH_POLICY,
    )
    aws.iam.RolePolicyAttachment(
        "bastion-role-policy-attach-allow-ssh-over-ssm",
        role=instance_profile_role.name,
        policy_arn=ssh_over_ssm_policy.arn,
    )

    # Allow access to S3 buckets
    s3_access_policy = aws.iam.Policy(
        "allow-s3-access",
        policy=_S3_ACCESS_POLICY,
    )
    aws.iam.RolePolicyAttachment(
        "bastion-role-policy-attach-allow-s3-access",
        role=instance_profile_role.name,
        policy_arn=s3_access_policy.arn,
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

        # Add RDS details to env file
        rds_username = CONFIG.require("rds_username")
        rds_password = CONFIG.require("rds_password")
        rds_address = CONFIG.require("rds_address")
        rds_url = (
            f"postgresql://{rds_username}:{rds_password}@{rds_address}:5432/navigator"
        )

        user_data += (
            'echo "# DO NOT EDIT: WILL BE DESTROYED ON REDEPLOY" >> /etc/BASTION-ENV\n'
        )
        user_data += 'echo "#" >> /etc/BASTION-ENV\n'
        user_data += 'echo "# Useful Env Vars:" >> /etc/BASTION-ENV\n'
        user_data += f'echo "RDS_URL={rds_url}" >> /etc/BASTION-ENV\n'

        # Add Opensearch details to env file
        opensearch_user = CONFIG.require("opensearch_user")
        opensearch_password = CONFIG.require("opensearch_password")
        opensearch_url = CONFIG.require("opensearch_url")

        user_data += f'echo "OPENSEARCH_URL={opensearch_url}" >> /etc/BASTION-ENV\n'
        user_data += f'echo "OPENSEARCH_USER={opensearch_user}" >> /etc/BASTION-ENV\n'
        user_data += (
            f'echo "OPENSEARCH_PASSWORD={opensearch_password}" >> /etc/BASTION-ENV\n'
        )
        user_data += 'echo "OPENSEARCH_INDEX_PREFIX=navigator" >> /etc/BASTION-ENV\n'
        user_data += 'echo "OPENSEARCH_USE_SSL=True" >> /etc/BASTION-ENV\n'
        user_data += 'echo "OPENSEARCH_VERIFY_CERTS=True" >> /etc/BASTION-ENV\n'
        user_data += 'echo "OPENSEARCH_SSL_SHOW_WARN=True" >> /etc/BASTION-ENV\n'

        # Add indexer input details
        pipeline_bucket = CONFIG.require("pipeline_s3_bucket")
        user_data += f'echo "INDEXER_INPUT_PREFIX=s3://{pipeline_bucket}/indexer_input" >> /etc/BASTION-ENV\n'

    bastion_instance_name = f"{NAME_PREFIX}-bastion-server"
    tags = dict(default_tags)
    tags["Name"] = bastion_instance_name
    instance = aws.ec2.Instance(
        bastion_instance_name,
        ami=bastion_ami.id,
        associate_public_ip_address=True,
        instance_type=aws.ec2.InstanceType.M6A_LARGE,  # 2*CPU & 8GB RAM
        vpc_security_group_ids=[sg_bastion_id],
        subnet_id=subnet_id,
        user_data=user_data,
        user_data_replace_on_change=True,  # recreate bastion when setup script changes
        tags=tags,
        iam_instance_profile=bastion_profile.name,
        root_block_device=aws.ec2.InstanceRootBlockDeviceArgs(
            volume_size=32,  # 32G root block device
        ),
    )

    pulumi.export("bastion.id", instance.id)
    return instance
