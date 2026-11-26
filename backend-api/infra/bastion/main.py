import json
import pathlib

import pulumi
import pulumi_aws as aws


def tag_name():
    """Create the default tag name to be used for any resource."""
    target_environment = pulumi.get_stack()
    project = pulumi.get_project()

    return f"{target_environment}-{project}"


NAME_PREFIX = tag_name()
DEFAULT_TAGS = {
    "CPR-Created-By": "pulumi",
    "CPR-Pulumi-Stack-Name": pulumi.get_stack(),
    "CPR-Pulumi-Project-Name": pulumi.get_project(),
    "CPR-Tag": NAME_PREFIX,
}


USEFUL_ENV_VARS = """# DO NOT EDIT: WILL BE DESTROYED ON REDEPLOY
#
# Useful Env Vars:
{environment}_RDS_URL={rds_url}
"""

# TODO: configure target languages
INDEXER_ENV = """# Configured by pulumi, will be overwritten on redeploy
TARGET_LANGUAGES=en
INDEXER_INPUT_PREFIX=s3://{pipeline_bucket}/opensearch_input/
"""

BASHRC_EXTRA = """# Set an appropriate prompt & default to starting in home dir
export PS1=\"[\\$(whoami)@{colour}{environment}\033[0m-bastion]$ \"
cd
cat ~/.motd
"""

AMAZON_OWNER_ID = "137112412989"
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
_ECR_ACCESS_POLICY = json.dumps(
    {
        "Version": "2012-10-17",
        "Statement": [
            {
                "Effect": "Allow",
                "Action": [
                    "ecr:GetDownloadUrlForLayer",
                    "ecr:BatchGetImage",
                    "ecr:DescribeImages",
                    "ecr:GetAuthorizationToken",
                    "ecr:BatchCheckLayerAvailability",
                ],
                "Resource": "*",
            }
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
            # The latest Amazon Linux 2 AMI default to arm64, and our t3.micro instance
            # type is x86_64
            aws.ec2.GetAmiFilterArgs(
                name="architecture",
                values=["x86_64"],
            ),
        ],
        owners=[AMAZON_OWNER_ID],  # This owner ID is Amazon
        most_recent=True,
    )


def _get_instance_profile_for_bastion() -> aws.iam.InstanceProfile:
    account_id = aws.get_caller_identity().account_id
    instance_profile_role = aws.iam.Role(
        f"{NAME_PREFIX}-bastion-role",
        # The CI role from cpr-aws-iam is denied creating a role without the CI boundary.
        permissions_boundary=f"arn:aws:iam::{account_id}:policy/ci-boundary",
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
        tags=DEFAULT_TAGS,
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

    # Allow read-only access to ECR
    ecr_access_policy = aws.iam.Policy(
        "allow-ecr-access",
        policy=_ECR_ACCESS_POLICY,
    )
    aws.iam.RolePolicyAttachment(
        "bastion-role-policy-attach-allow-ecr-access",
        role=instance_profile_role.name,
        policy_arn=ecr_access_policy.arn,
    )

    return aws.iam.InstanceProfile(
        "bastion-instance-profile",
        role=instance_profile_role.name,
        tags=DEFAULT_TAGS,
    )


def create_bastion() -> aws.ec2.Instance:
    bastion_ami = _get_bastion_ami()
    bastion_profile = _get_instance_profile_for_bastion()
    sg_bastion_id = CONFIG.require("vpc_security_group_bastion")
    subnet_id = CONFIG.require("vpc_public_subnet_1_id")

    bastion_extra = pathlib.Path(__file__) / ".." / "bastion_extra.sh"
    with open(bastion_extra.resolve()) as f:
        user_data = f.read()

        # Add useful env files
        rds_username = CONFIG.require("rds_username")
        rds_password = CONFIG.require("rds_password")
        rds_address = CONFIG.require("rds_address")
        rds_url = (
            f"postgresql://{rds_username}:{rds_password}@{rds_address}:5432/navigator"
        )
        pipeline_bucket = CONFIG.require("pipeline_s3_bucket")
        environment = pulumi.get_stack().upper()

        useful_vars = USEFUL_ENV_VARS.format(
            **{
                "environment": environment,
                "rds_url": rds_url,
            }
        )
        user_data += f"cat > /home/ssm-user/BASTION-ENV<< EOF\n{useful_vars}\nEOF\n\n"

        indexer_env = INDEXER_ENV.format(
            **{
                "environment": pulumi.get_stack().upper(),
                "pipeline_bucket": pipeline_bucket,
            }
        )
        user_data += f"cat > /home/ssm-user/INDEXER-ENV<< EOF\n{indexer_env}\nEOF\n\n"

        if environment == "PRODUCTION":
            # Red
            colour = "\033[91m"
        else:
            # Green
            colour = "\033[92m"
        bashrc_extra = BASHRC_EXTRA.format(
            **{"environment": environment, "colour": colour}
        )
        user_data += f"cat >> /home/ssm-user/.bashrc<< EOF\n{bashrc_extra}\nEOF\n\n"

        user_data += "chmod +x /home/ssm-user/bin/populate-index\n"
        user_data += "chown -R ssm-user:ssm-user /home/ssm-user\n"

    bastion_instance_name = f"{NAME_PREFIX}-bastion-server"
    tags = dict(DEFAULT_TAGS)
    tags["Name"] = bastion_instance_name
    instance = aws.ec2.Instance(
        bastion_instance_name,
        ami=bastion_ami.id,
        associate_public_ip_address=True,
        instance_type=aws.ec2.InstanceType.T3_MICRO,  # 2 vCPU & 1GB RAM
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
