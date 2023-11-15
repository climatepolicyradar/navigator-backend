import json
import pathlib

import pulumi
import pulumi_aws as aws

from util.naming import AMAZON_OWNER_ID, NAME_PREFIX, DEFAULT_TAGS

USEFUL_ENV_VARS = """# DO NOT EDIT: WILL BE DESTROYED ON REDEPLOY
#
# Useful Env Vars:
{environment}_RDS_URL={rds_url}

# Add Opensearch details to env file
{environment}_OPENSEARCH_URL={opensearch_url}
{environment}_OPENSEARCH_USER={opensearch_user}
{environment}_OPENSEARCH_PASSWORD={opensearch_password}
"""

# TODO: configure target languages
INDEXER_ENV = """# Configured by pulumi, will be overwritten on redeploy

OPENSEARCH_USER={opensearch_user}
OPENSEARCH_PASSWORD={opensearch_password}
OPENSEARCH_INDEX_PREFIX=navigator
OPENSEARCH_USE_SSL=True
OPENSEARCH_VERIFY_CERTS=True
OPENSEARCH_SSL_SHOW_WARN=True
TARGET_LANGUAGES=en
INDEXER_INPUT_PREFIX=s3://{pipeline_bucket}/opensearch_input/
"""

BASHRC_EXTRA = """# Set an appropriate prompt & default to starting in home dir
export PS1=\"[\\$(whoami)@{colour}{environment}\033[0m-bastion]$ \"
cd
cat ~/.motd
"""

RUN_INDEXER_SCRIPT = """#!/bin/bash
set -euo pipefail

. /home/ssm-user/BASTION-ENV
. /home/ssm-user/INDEXER-ENV

OLD_INDEX_URL=\\$(echo "\\${environment}_OPENSEARCH_URL" | sed 's:/*\\$::')
NEW_INDEX_URL=\\$(echo "\\${{1:?}}" | sed 's:/*\\$::')
NEW_INDEX_INPUT_FILES_FOLDER=\\$(echo "\\${{2:?}}" | sed 's:/*\\$::')

if [[ "\\$OLD_INDEX_URL" == "\\$NEW_INDEX_URL" ]]; then
  echo "The given index to populate is the same as the current running {environment} index!"
  exit 2
fi

if [[ ! -d "/home/ssm-user/data" ]]; then
  mkdir /home/ssm-user/data
fi

# Log into ECR
echo "Logging into ECR"
aws ecr get-login-password --region eu-west-1 \
  | docker login --username AWS \
    --password-stdin {indexer_ecr_uri_base}

# Pull docker image
echo "Pulling indexer search index"
docker pull {indexer_ecr_uri}

# Download up-to-date indexer input
echo "Syncing index data"
docker run --entrypoint aws \
    --env-file=/home/ssm-user/INDEXER-ENV \
    -e OPENSEARCH_URL=\\$NEW_INDEX_URL \
    -v /home/ssm-user/data:/app/data \
    {indexer_ecr_uri} \
    s3 sync "\\${{INDEXER_INPUT_PREFIX}}\\${{NEW_INDEX_INPUT_FILES_FOLDER}}" /app/data/indexer_input

# Populate the search index
echo "Populating the index"
docker run --entrypoint python \
    --network=host \
    --env-file=/home/ssm-user/INDEXER-ENV \
    -e OPENSEARCH_URL=\\$NEW_INDEX_URL \
    -v /home/ssm-user/data:/app/data \
    {indexer_ecr_uri} -m cli.index_data /app/data/indexer_input

echo "Waiting for indices"
sleep 10

echo "Warming index caches"
INDICES=\\$(curl -u "\\${environment}_OPENSEARCH_USER:\\${environment}_OPENSEARCH_PASSWORD" \
    -H "Accept: application/json" \
    \\${{NEW_INDEX_URL}}/_cat/indices?v \
  | jq -r '.[].index' \
  | grep navigator \
  | tr "\\n" "," \
  | sed 's/,\\$/\\n/')
curl -u "\\${environment}_OPENSEARCH_USER:\\${environment}_OPENSEARCH_PASSWORD" \
    \\${{NEW_INDEX_URL}}/_plugins/_knn/warmup/\\${{INDICES}}?pretty

echo "Successfully populated the new index"
"""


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
        indexer_docker_tag = CONFIG.require("indexer_docker_tag")
        rds_url = (
            f"postgresql://{rds_username}:{rds_password}@{rds_address}:5432/navigator"
        )
        opensearch_user = CONFIG.require("opensearch_user")
        opensearch_password = CONFIG.require("opensearch_password")
        opensearch_url = CONFIG.require("opensearch_url")
        pipeline_bucket = CONFIG.require("pipeline_s3_bucket")
        environment = pulumi.get_stack().upper()

        # TODO: configure this properly
        indexer_ecr_uri_base = CONFIG.require("ecr_uri").replace("/navigator-backend", "")
        indexer_ecr_uri = f"{indexer_ecr_uri_base}/navigator-search-indexer:{indexer_docker_tag}"

        useful_vars = USEFUL_ENV_VARS.format(
            **{
                "environment": environment,
                "rds_url": rds_url,
                "opensearch_user": opensearch_user,
                "opensearch_password": opensearch_password,
                "opensearch_url": opensearch_url,
            }
        )
        user_data += (f"cat > /home/ssm-user/BASTION-ENV<< EOF\n{useful_vars}\nEOF\n\n")

        indexer_env = INDEXER_ENV.format(
            **{
                "environment": pulumi.get_stack().upper(),
                "opensearch_user": opensearch_user,
                "opensearch_password": opensearch_password,
                "pipeline_bucket": pipeline_bucket,
            }
        )
        user_data += (f"cat > /home/ssm-user/INDEXER-ENV<< EOF\n{indexer_env}\nEOF\n\n")

        update_script = RUN_INDEXER_SCRIPT.format(
            **{
                "environment": environment,
                "indexer_ecr_uri": indexer_ecr_uri,
                "indexer_ecr_uri_base": indexer_ecr_uri_base,
            }
        )
        user_data += (f"cat > /home/ssm-user/bin/populate-index<< EOF\n{update_script}\nEOF\n\n")

        if environment == "PRODUCTION":
            # Red
            colour = "\033[91m"
        else:
            # Green
            colour = "\033[92m"
        bashrc_extra = BASHRC_EXTRA.format(
            **{
                "environment": environment,
                "colour": colour
            }
        )
        user_data += (f"cat >> /home/ssm-user/.bashrc<< EOF\n{bashrc_extra}\nEOF\n\n")

        user_data += f"chmod +x /home/ssm-user/bin/populate-index\n"
        user_data += f"chown -R ssm-user:ssm-user /home/ssm-user\n"

    bastion_instance_name = f"{NAME_PREFIX}-bastion-server"
    tags = dict(DEFAULT_TAGS)
    tags["Name"] = bastion_instance_name
    instance = aws.ec2.Instance(
        bastion_instance_name,
        ami=bastion_ami.id,
        associate_public_ip_address=True,
        instance_type=aws.ec2.InstanceType.R5A_X_LARGE,  # 4*CPU & 32GB RAM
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
