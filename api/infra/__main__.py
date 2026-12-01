import pulumi
import pulumi_aws as aws

account_id = aws.get_caller_identity().account_id


# TODO: https://linear.app/climate-policy-radar/issue/APP-584/standardise-naming-in-infra
def generate_secret_key(project: str, aws_service: str, name: str):
    return f"/{project}/{aws_service}/{name}"


stack = pulumi.get_stack()
geographies_api_stack = pulumi.StackReference(
    f"climatepolicyradar/geographies-api/{stack}"
)
families_api_stack = pulumi.StackReference(f"climatepolicyradar/families-api/{stack}")
concepts_api_stack = pulumi.StackReference(f"climatepolicyradar/concepts-api/{stack}")
data_in_api_stack = pulumi.StackReference(f"climatepolicyradar/data-in-api/{stack}")

# search has a production stack only
search_stack = None
if stack == "production":
    search_stack = pulumi.StackReference(f"climatepolicyradar/search/{stack}")

# URLs
config = pulumi.Config()
url = config.require("url")

# as climatepolicyradar.org is still managed in the cpr AWS account
# we need to create a whole new record for it as opposed to just an ALIAS

if stack == "production":
    api_route53_zone = aws.route53.Zone(url, name=url)
    api_route53_zone_id = api_route53_zone.zone_id
else:
    aws_env_stack = pulumi.StackReference(f"climatepolicyradar/aws_env/{stack}")
    api_route53_zone_id = aws_env_stack.get_output("root_zone_id")
    # create an alias record

# explicit providers do not inherit the stack's aws:defaultTags, so the same
# defaults have to be passed in for us-east-1 resources to be tagged too
default_tags = pulumi.Config("aws").require_object("defaultTags")

us_east_1 = aws.Provider(
    "us-east-1",
    region="us-east-1",
    default_tags=aws.ProviderDefaultTagsArgs(tags=default_tags["tags"]),
)

api_certificate = aws.acm.Certificate(
    "api-climatepolicyradar-org-cert",
    domain_name=url,
    validation_method="DNS",
    opts=pulumi.ResourceOptions(provider=us_east_1),
)

# We are fine to use the first in the list as we know this will be a DNS validation from the certificate generated above
api_certificate_validation_dns_record = aws.route53.Record(
    "api-climatepolicyradar-org-cert-validation-dns-record",
    zone_id=api_route53_zone_id,
    name=api_certificate.domain_validation_options[0].resource_record_name,
    type=api_certificate.domain_validation_options[0].resource_record_type,
    records=[api_certificate.domain_validation_options[0].resource_record_value],
    ttl=60,  # 1 minute
)

api_cache_policy = aws.cloudfront.CachePolicy(
    "api-climatepolicyradar-org-cache-policy",
    name="api-cache-policy",
    default_ttl=3600,
    max_ttl=86400,
    min_ttl=0,
    parameters_in_cache_key_and_forwarded_to_origin={
        "enable_accept_encoding_gzip": True,
        "enable_accept_encoding_brotli": True,
        "cookies_config": {
            "cookie_behavior": "none",
        },
        "headers_config": {
            "header_behavior": "whitelist",
            "headers": {"items": ["Origin"]},
        },
        "query_strings_config": {
            "query_string_behavior": "all",
        },
    },
)


# Create the origin request policy directly with pulumi_aws
api_cors_policy = aws.cloudfront.OriginRequestPolicy(
    "api-cors-policy",
    comment="API Origin Request Policy (no use of x-forwarded-host header)",
    name="api-cors-policy",
    headers_config={
        "header_behavior": "whitelist",
        "headers": {
            "items": [
                "Origin",
                "Accept",
                "Access-Control-Request-Method",
                "Access-Control-Request-Headers",
                "Access-Control-Allow-Origin",
            ]
        },
    },
    cookies_config={
        "cookie_behavior": "whitelist",
        "cookies": {"items": ["feature_flags"]},
    },
    query_strings_config={"query_string_behavior": "all"},
)

# For the MCP route, which needs every header passed through and no caching.
caching_disabled_policy = aws.cloudfront.get_cache_policy(
    name="Managed-CachingDisabled"
)
all_viewer_except_host_policy = aws.cloudfront.get_origin_request_policy(
    name="Managed-AllViewerExceptHostHeader"
)

# Only prod has the MCP route, so only prod needs the WAF.
api_web_acl_arn = None
if search_stack:
    # CloudFront web ACLs have to live in us-east-1.
    api_web_acl = aws.wafv2.WebAcl(
        "api-web-acl",
        name="api-web-acl",
        scope="CLOUDFRONT",
        default_action={"allow": {}},
        visibility_config={
            "cloudwatch_metrics_enabled": True,
            "metric_name": "api-web-acl",
            "sampled_requests_enabled": True,
        },
        # Rules are managed as separate WebAclRule resources.
        opts=pulumi.ResourceOptions(provider=us_east_1, ignore_changes=["rules"]),
    )
    aws.wafv2.WebAclRule(
        "mcp-rate-limit",
        name="mcp-rate-limit",
        web_acl_arn=api_web_acl.arn,
        priority=0,
        # Count only. claude.ai users share a few IPs, so blocking hits all.
        action={"count": {}},
        statement={
            "rate_based_statement": {
                "limit": 1_000,
                "evaluation_window_sec": 300,
                "aggregate_key_type": "IP",
                "scope_down_statement": {
                    "byte_match_statement": {
                        "search_string": "/search/mcp",
                        "positional_constraint": "STARTS_WITH",
                        "field_to_match": {"uri_path": {}},
                        "text_transformations": [
                            {"priority": 0, "type": "URL_DECODE"},
                            {"priority": 1, "type": "NORMALIZE_PATH"},
                        ],
                    }
                },
            }
        },
        visibility_config={
            "cloudwatch_metrics_enabled": True,
            "metric_name": "mcp-rate-limit",
            "sampled_requests_enabled": True,
        },
        opts=pulumi.ResourceOptions(provider=us_east_1),
    )
    api_web_acl_arn = api_web_acl.arn


api_cloudfront_distribution = aws.cloudfront.Distribution(
    url,
    comment="API",
    web_acl_id=api_web_acl_arn,
    origins=[
        aws.cloudfront.DistributionOriginArgs(
            domain_name=families_api_stack.get_output("ecs_express_service_url"),
            origin_id="families-api-ecs-express",
            custom_origin_config=aws.cloudfront.DistributionOriginCustomOriginConfigArgs(
                http_port=80,
                https_port=443,
                origin_protocol_policy="https-only",
                origin_ssl_protocols=["TLSv1.2"],
            ),
        ),
        aws.cloudfront.DistributionOriginArgs(
            domain_name=geographies_api_stack.get_output("ecs_express_service_url"),
            origin_id="geographies-api-ecs-express",
            custom_origin_config=aws.cloudfront.DistributionOriginCustomOriginConfigArgs(
                http_port=80,
                https_port=443,
                origin_protocol_policy="https-only",
                origin_ssl_protocols=["TLSv1.2"],
            ),
        ),
        aws.cloudfront.DistributionOriginArgs(
            domain_name=concepts_api_stack.get_output("ecs_express_service_url"),
            origin_id="concepts-api-ecs-express",
            custom_origin_config=aws.cloudfront.DistributionOriginCustomOriginConfigArgs(
                http_port=80,
                https_port=443,
                origin_protocol_policy="https-only",
                origin_ssl_protocols=["TLSv1.2"],
            ),
        ),
        aws.cloudfront.DistributionOriginArgs(
            domain_name=data_in_api_stack.get_output("ecs_express_service_url"),
            origin_id="data-in-api-ecs-express",
            custom_origin_config=aws.cloudfront.DistributionOriginCustomOriginConfigArgs(
                http_port=80,
                https_port=443,
                origin_protocol_policy="https-only",
                origin_ssl_protocols=["TLSv1.2"],
            ),
        ),
    ]
    + (
        [
            aws.cloudfront.DistributionOriginArgs(
                # ECS give the full URL
                domain_name=search_stack.get_output("ecs_express_service_url").apply(
                    lambda url: url.removeprefix("https://")
                ),
                origin_id="search-ecs-express",
                custom_origin_config=aws.cloudfront.DistributionOriginCustomOriginConfigArgs(
                    http_port=80,
                    https_port=443,
                    origin_protocol_policy="https-only",
                    origin_ssl_protocols=["TLSv1.2"],
                ),
            )
        ]
        if search_stack
        else []
    ),
    enabled=True,
    is_ipv6_enabled=True,
    aliases=[
        url,
    ],
    default_cache_behavior={
        "allowed_methods": [
            "HEAD",
            "GET",
            "OPTIONS",
        ],
        "cached_methods": [
            "HEAD",
            "GET",
            "OPTIONS",
        ],
        "target_origin_id": "concepts-api-ecs-express",
        "viewer_protocol_policy": "redirect-to-https",
        "cache_policy_id": api_cache_policy.id,
        "compress": True,
    },
    ordered_cache_behaviors=(
        [
            aws.cloudfront.DistributionOrderedCacheBehaviorArgs(
                path_pattern="/concepts/*",
                allowed_methods=[
                    "HEAD",
                    "GET",
                    "OPTIONS",
                ],
                cached_methods=[
                    "HEAD",
                    "GET",
                    "OPTIONS",
                ],
                target_origin_id="concepts-api-ecs-express",
                viewer_protocol_policy="redirect-to-https",
                cache_policy_id=api_cache_policy.id,
                origin_request_policy_id=api_cors_policy.id,
                compress=True,
            ),
            aws.cloudfront.DistributionOrderedCacheBehaviorArgs(
                path_pattern="/families/*",
                allowed_methods=[
                    "HEAD",
                    "GET",
                    "OPTIONS",
                ],
                cached_methods=[
                    "HEAD",
                    "GET",
                    "OPTIONS",
                ],
                target_origin_id="families-api-ecs-express",
                viewer_protocol_policy="redirect-to-https",
                cache_policy_id=api_cache_policy.id,
                origin_request_policy_id=api_cors_policy.id,
                compress=True,
            ),
            aws.cloudfront.DistributionOrderedCacheBehaviorArgs(
                path_pattern="/geographies/*",
                allowed_methods=[
                    "HEAD",
                    "GET",
                    "OPTIONS",
                ],
                cached_methods=[
                    "HEAD",
                    "GET",
                    "OPTIONS",
                ],
                target_origin_id="geographies-api-ecs-express",
                viewer_protocol_policy="redirect-to-https",
                cache_policy_id=api_cache_policy.id,
                origin_request_policy_id=api_cors_policy.id,
                compress=True,
            ),
            aws.cloudfront.DistributionOrderedCacheBehaviorArgs(
                path_pattern="/data-in/*",
                allowed_methods=[
                    "HEAD",
                    "GET",
                    "OPTIONS",
                ],
                cached_methods=[
                    "HEAD",
                    "GET",
                    "OPTIONS",
                ],
                target_origin_id="data-in-api-ecs-express",
                viewer_protocol_policy="redirect-to-https",
                cache_policy_id=api_cache_policy.id,
                origin_request_policy_id=api_cors_policy.id,
                compress=True,
            ),
        ]
        + (
            [
                # Must come before `/search/*`, which only allows GET.
                aws.cloudfront.DistributionOrderedCacheBehaviorArgs(
                    path_pattern="/search/mcp*",
                    allowed_methods=[
                        "HEAD",
                        "GET",
                        "OPTIONS",
                        "PUT",
                        "POST",
                        "PATCH",
                        "DELETE",
                    ],
                    cached_methods=["HEAD", "GET"],
                    target_origin_id="search-ecs-express",
                    viewer_protocol_policy="https-only",
                    cache_policy_id=caching_disabled_policy.id,
                    origin_request_policy_id=all_viewer_except_host_policy.id,
                ),
                aws.cloudfront.DistributionOrderedCacheBehaviorArgs(
                    path_pattern="/search/*",
                    allowed_methods=[
                        "HEAD",
                        "GET",
                        "OPTIONS",
                    ],
                    cached_methods=[
                        "HEAD",
                        "GET",
                        "OPTIONS",
                    ],
                    target_origin_id="search-ecs-express",
                    viewer_protocol_policy="redirect-to-https",
                    cache_policy_id=api_cache_policy.id,
                    origin_request_policy_id=api_cors_policy.id,
                    compress=True,
                ),
            ]
            if search_stack
            else []
        )
    ),
    restrictions={
        "geo_restriction": {
            "restriction_type": "none",
        }
    },
    viewer_certificate={
        "acm_certificate_arn": api_certificate.arn,
        "ssl_support_method": "sni-only",
        "minimum_protocol_version": "TLSv1.2_2021",
    },
)

# region CloudFront logs
api_cloudfront_logs_bucket = aws.s3.Bucket(
    "api-cloudfront-logs-bucket",
    bucket=f"cpr-{stack}-api-cloudfront-logs",
)

aws.s3.BucketPublicAccessBlock(
    "api-cloudfront-logs-bucket-public-access-block",
    bucket=api_cloudfront_logs_bucket.id,
    block_public_acls=True,
    block_public_policy=True,
    ignore_public_acls=True,
    restrict_public_buckets=True,
)

aws.s3.BucketLifecycleConfiguration(
    "api-cloudfront-logs-bucket-lifecycle",
    bucket=api_cloudfront_logs_bucket.id,
    rules=[
        aws.s3.BucketLifecycleConfigurationRuleArgs(
            id="expire-logs-30d",
            status="Enabled",
            # empty prefix so the rule covers the whole bucket
            filter=aws.s3.BucketLifecycleConfigurationRuleFilterArgs(prefix=""),
            expiration=aws.s3.BucketLifecycleConfigurationRuleExpirationArgs(
                days=30,
            ),
        ),
    ],
)

api_cloudfront_logs_bucket_policy = aws.s3.BucketPolicy(
    "api-cloudfront-logs-bucket-policy",
    bucket=api_cloudfront_logs_bucket.id,
    policy=api_cloudfront_logs_bucket.arn.apply(
        lambda bucket_arn: aws.iam.get_policy_document(
            statements=[
                aws.iam.GetPolicyDocumentStatementArgs(
                    sid="AWSLogDeliveryWrite",
                    actions=["s3:PutObject"],
                    effect="Allow",
                    principals=[
                        aws.iam.GetPolicyDocumentStatementPrincipalArgs(
                            type="Service",
                            identifiers=["delivery.logs.amazonaws.com"],
                        )
                    ],
                    resources=[f"{bucket_arn}/AWSLogs/{account_id}/*"],
                    conditions=[
                        aws.iam.GetPolicyDocumentStatementConditionArgs(
                            test="StringEquals",
                            variable="s3:x-amz-acl",
                            values=["bucket-owner-full-control"],
                        ),
                        aws.iam.GetPolicyDocumentStatementConditionArgs(
                            test="StringEquals",
                            variable="aws:SourceAccount",
                            values=[account_id],
                        ),
                        aws.iam.GetPolicyDocumentStatementConditionArgs(
                            test="ArnLike",
                            variable="aws:SourceArn",
                            values=[
                                f"arn:aws:logs:us-east-1:{account_id}:delivery-source:*"
                            ],
                        ),
                    ],
                )
            ]
        ).json
    ),
)

api_cloudfront_logs_delivery_source = aws.cloudwatch.LogDeliverySource(
    "api-cloudfront-logs-delivery-source",
    name="api-cloudfront-access-logs",
    log_type="ACCESS_LOGS",
    resource_arn=api_cloudfront_distribution.arn,
    opts=pulumi.ResourceOptions(provider=us_east_1),
)

api_cloudfront_logs_delivery_destination = aws.cloudwatch.LogDeliveryDestination(
    "api-cloudfront-logs-delivery-destination",
    name="api-cloudfront-access-logs",
    # w3c keeps the on-disk format the same tab separated layout the legacy
    # logs used. This cannot be changed after creation - switching format
    # means replacing the destination.
    output_format="w3c",
    delivery_destination_configuration=aws.cloudwatch.LogDeliveryDestinationDeliveryDestinationConfigurationArgs(
        # no prefix on the ARN, so CloudFront uses its default
        # `AWSLogs/<account>/CloudFront/` path - which is what the bucket policy
        # above grants PutObject on
        destination_resource_arn=api_cloudfront_logs_bucket.arn,
    ),
    opts=pulumi.ResourceOptions(provider=us_east_1),
)

aws.cloudwatch.LogDelivery(
    "api-cloudfront-logs-delivery",
    delivery_source_name=api_cloudfront_logs_delivery_source.name,
    delivery_destination_arn=api_cloudfront_logs_delivery_destination.arn,
    field_delimiter="\t",
    # record_fields is left unset so we get CloudFront's full default field
    # set, which includes cache-behavior-path-pattern - that records which
    # cache behaviour matched, so requests can be attributed back to an API
    s3_delivery_configurations=[
        aws.cloudwatch.LogDeliveryS3DeliveryConfigurationArgs(
            enable_hive_compatible_path=False,
            suffix_path="{DistributionId}/{yyyy}/{MM}/{dd}/{HH}",
        )
    ],
    opts=pulumi.ResourceOptions(
        provider=us_east_1,
        # the bucket policy has to grant PutObject before the first delivery
        depends_on=[api_cloudfront_logs_bucket_policy],
    ),
)


api_alias_dns_record = aws.route53.Record(
    "api-climatepolicyradar-org-alias",
    zone_id=api_route53_zone_id,
    name=url,
    type="A",
    aliases=[
        {
            "name": api_cloudfront_distribution.domain_name,
            "zone_id": api_cloudfront_distribution.hosted_zone_id,
            "evaluate_target_health": False,
        }
    ],
)

# deployment
navigator_backend_github_actions_deploy = aws.iam.Role(
    "navigator-backend-github-actions-deploy",
    assume_role_policy=aws.iam.get_policy_document(
        statements=[
            aws.iam.GetPolicyDocumentStatementArgs(
                actions=["sts:AssumeRoleWithWebIdentity"],
                conditions=[
                    aws.iam.GetPolicyDocumentStatementConditionArgs(
                        test="StringEquals",
                        variable="token.actions.githubusercontent.com:aud",
                        values=["sts.amazonaws.com"],
                    ),
                    aws.iam.GetPolicyDocumentStatementConditionArgs(
                        test="StringLike",
                        variable="token.actions.githubusercontent.com:sub",
                        values=["repo:climatepolicyradar/*"],
                    ),
                ],
                effect="Allow",
                principals=[
                    aws.iam.GetPolicyDocumentStatementPrincipalArgs(
                        type="Federated",
                        identifiers=[
                            f"arn:aws:iam::{account_id}:oidc-provider/token.actions.githubusercontent.com"
                        ],
                    )
                ],
            )
        ]
    ).json,
    inline_policies=[
        aws.iam.RoleInlinePolicyArgs(
            name="navigator-backend-github-actions-deploy",
            policy=aws.iam.get_policy_document(
                statements=[
                    aws.iam.GetPolicyDocumentStatementArgs(
                        actions=["ecr:*"],
                        effect="Allow",
                        resources=["*"],
                    ),
                    aws.iam.GetPolicyDocumentStatementArgs(
                        actions=[
                            "ssm:GetParameter",
                            "ssm:GetParameters",
                            "ssm:PutParameter",
                            "ssm:DeleteParameter",
                            "ssm:DeleteParameters",
                        ],
                        effect="Allow",
                        resources=[
                            f"arn:aws:ssm:*:{account_id}:parameter/data-in-pipeline/*",
                            f"arn:aws:ssm:*:{account_id}:parameter/data-in-pipeline-load-api/*",
                            f"arn:aws:ssm:*:{account_id}:parameter/data-in-api/*",
                            f"arn:aws:ssm:*:{account_id}:parameter/families-api/*",
                            f"arn:aws:ssm:*:{account_id}:parameter/concepts-api/*",
                            f"arn:aws:ssm:*:{account_id}:parameter/geographies-api/*",
                        ],
                    ),
                    aws.iam.GetPolicyDocumentStatementArgs(
                        actions=["s3:ListBucket"],
                        effect="Allow",
                        resources=[f"arn:aws:s3:::cpr-{stack}-document-cache"],
                        conditions=[
                            aws.iam.GetPolicyDocumentStatementConditionArgs(
                                test="StringLike",
                                variable="s3:prefix",
                                values=["concepts/*"],
                            )
                        ],
                    ),
                    aws.iam.GetPolicyDocumentStatementArgs(
                        actions=["s3:GetObject"],
                        effect="Allow",
                        resources=[
                            f"arn:aws:s3:::cpr-{stack}-document-cache/concepts/*"
                        ],
                    ),
                    aws.iam.GetPolicyDocumentStatementArgs(
                        actions=["ssm:DescribeParameters"],
                        effect="Allow",
                        resources=["*"],
                    ),
                    aws.iam.GetPolicyDocumentStatementArgs(
                        actions=[
                            "rds:ModifyDBCluster",
                            "rds:ModifyDBInstance",
                            "rds:Describe*",
                            "rds:ListTagsForResource",
                            "rds:AddTagsToResource",
                            "rds:RemoveTagsFromResource",
                            "rds:EnableHttpEndpoint",
                            "rds:DisableHttpEndpoint",
                        ],
                        effect="Allow",
                        resources=["*"],
                    ),
                    aws.iam.GetPolicyDocumentStatementArgs(
                        actions=[
                            "iam:PassRole",
                            "iam:CreateRole",
                            "iam:DeleteRole",
                            "iam:GetRole",
                            "iam:UpdateRole",
                            "iam:AttachRolePolicy",
                            "iam:DetachRolePolicy",
                            "iam:GetRolePolicy",
                            "iam:PutRolePolicy",
                            "iam:DeleteRolePolicy",
                            "iam:ListAttachedRolePolicies",
                            "iam:ListInstanceProfilesForRole",
                            "iam:ListRolePolicies",
                            "iam:ListRoleTags",
                            "iam:TagRole",
                            "iam:UntagRole",
                        ],
                        effect="Allow",
                        resources=[
                            f"arn:aws:iam::{account_id}:role/data-in-pipeline-*",
                            f"arn:aws:iam::{account_id}:role/prefect-data-in-pipeline-*",
                            f"arn:aws:iam::{account_id}:role/data-in-api-*",
                            f"arn:aws:iam::{account_id}:role/families-api-*",
                            f"arn:aws:iam::{account_id}:role/concepts-api-*",
                            f"arn:aws:iam::{account_id}:role/geographies-api-*",
                        ],
                    ),
                    aws.iam.GetPolicyDocumentStatementArgs(
                        actions=[
                            "iam:CreatePolicy",
                            "iam:CreatePolicyVersion",
                            "iam:DeletePolicy",
                            "iam:DeletePolicyVersion",
                            "iam:GetPolicy",
                            "iam:GetPolicyVersion",
                            "iam:ListPolicyTags",
                            "iam:ListPolicyVersions",
                            "iam:TagPolicy",
                            "iam:UntagPolicy",
                        ],
                        effect="Allow",
                        resources=[
                            f"arn:aws:iam::{account_id}:policy/data-in-pipeline-*",
                            f"arn:aws:iam::{account_id}:policy/data-in-api-*",
                            f"arn:aws:iam::{account_id}:policy/families-api-*",
                            f"arn:aws:iam::{account_id}:policy/concepts-api-*",
                            f"arn:aws:iam::{account_id}:policy/geographies-api-*",
                            f"arn:aws:iam::{account_id}:policy/data-in-pipeline-load-api-*",
                        ],
                    ),
                    aws.iam.GetPolicyDocumentStatementArgs(
                        actions=[
                            "ssm:ListTagsForResource",
                            "ssm:AddTagsToResource",
                            "ssm:RemoveTagsFromResource",
                        ],
                        effect="Allow",
                        resources=[
                            f"arn:aws:ssm:*:{account_id}:parameter/data-in-pipeline/*",
                            f"arn:aws:ssm:*:{account_id}:parameter/data-in-api/*",
                            f"arn:aws:ssm:*:{account_id}:parameter/families-api/*",
                            f"arn:aws:ssm:*:{account_id}:parameter/concepts-api/*",
                            f"arn:aws:ssm:*:{account_id}:parameter/geographies-api/*",
                            f"arn:aws:ssm:*:{account_id}:parameter/data-in-pipeline-load-api/*",
                        ],
                    ),
                    aws.iam.GetPolicyDocumentStatementArgs(
                        actions=[
                            "ec2:DescribeSecurityGroups",
                            "ec2:DescribeSecurityGroupRules",
                            "ec2:DescribeTags",
                            "ec2:DescribeVpcEndpoints",
                        ],
                        effect="Allow",
                        resources=[
                            "*"
                        ],  # Describe actions do not support resource-level permissions, so they must be in a separate statement without resource scoping. https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/iam-policies-for-amazon-ec2.html
                    ),
                    aws.iam.GetPolicyDocumentStatementArgs(
                        actions=[
                            "ec2:AuthorizeSecurityGroupIngress",
                            "ec2:RevokeSecurityGroupIngress",
                            "ec2:AuthorizeSecurityGroupEgress",
                            "ec2:RevokeSecurityGroupEgress",
                        ],
                        effect="Allow",
                        resources=[
                            f"arn:aws:ec2:eu-west-1:{account_id}:security-group/*",
                        ],
                    ),
                    aws.iam.GetPolicyDocumentStatementArgs(
                        actions=[
                            "ec2:CreateSecurityGroup",
                            "ec2:DeleteSecurityGroup",
                        ],
                        effect="Allow",
                        resources=[
                            f"arn:aws:ec2:eu-west-1:{account_id}:security-group/*",
                            f"arn:aws:ec2:eu-west-1:{account_id}:vpc/*",
                        ],
                    ),
                    aws.iam.GetPolicyDocumentStatementArgs(
                        actions=[
                            "ec2:CreateTags",
                            "ec2:DeleteTags",
                        ],
                        effect="Allow",
                        resources=[
                            f"arn:aws:ec2:eu-west-1:{account_id}:security-group/*",
                            f"arn:aws:ec2:eu-west-1:{account_id}:vpc-endpoint/*",
                        ],
                    ),
                    aws.iam.GetPolicyDocumentStatementArgs(
                        actions=[
                            "ecs:CreateService",
                            "ecs:UpdateService",
                            "ecs:DeleteService",
                            "ecs:CreateExpressGatewayService",
                            "ecs:UpdateExpressGatewayService",
                            "ecs:DeleteExpressGatewayService",
                            "ecs:ListTagsForResource",
                            "ecs:TagResource",
                            "ecs:UntagResource",
                        ],
                        effect="Allow",
                        resources=[
                            f"arn:aws:ecs:eu-west-1:{account_id}:service/api-services-*/*",
                            f"arn:aws:ecs:eu-west-1:{account_id}:service/data-in-pipeline-load-api-*/*",
                            f"arn:aws:ecs:eu-west-1:{account_id}:express-gateway-service/api-services-*/*",
                            f"arn:aws:ecs:eu-west-1:{account_id}:express-gateway-service/data-in-pipeline-load-api-*/*",
                        ],
                    ),
                    aws.iam.GetPolicyDocumentStatementArgs(
                        actions=[
                            "ecs:CreateCluster",
                            "ecs:DeleteCluster",
                            "ecs:DescribeClusters",
                            "ecs:ListTagsForResource",
                            "ecs:TagResource",
                            "ecs:UntagResource",
                        ],
                        effect="Allow",
                        resources=[
                            f"arn:aws:ecs:eu-west-1:{account_id}:cluster/data-in-pipeline-load-api-*",
                            f"arn:aws:ecs:eu-west-1:{account_id}:cluster/api-services-*",
                        ],
                    ),
                    aws.iam.GetPolicyDocumentStatementArgs(
                        actions=[
                            "ecs:ListServiceDeployments",
                            "ecs:DescribeServiceDeployments",
                            "ecs:DescribeServices",
                            "ecs:DescribeExpressGatewayService",
                            "ecs:RegisterTaskDefinition",
                            "ecs:DeregisterTaskDefinition",
                            "ecs:DescribeTaskDefinition",
                            "ecs:ListTaskDefinitions",
                        ],
                        effect="Allow",
                        resources=["*"],
                    ),
                    aws.iam.GetPolicyDocumentStatementArgs(
                        actions=[
                            "iam:PassRole",
                            "iam:PutRolePolicy",
                            "iam:GetRolePolicy",
                            "iam:DeleteRolePolicy",
                            "iam:ListRolePolicies",
                            "iam:GetRole",
                            "iam:ListRoleTags",
                        ],
                        effect="Allow",
                        resources=[
                            f"arn:aws:iam::{account_id}:role/api-services-*-task-execution-role",
                            f"arn:aws:iam::{account_id}:role/api-services-*-infrastructure-role",
                        ],
                    ),
                ]
            ).json,
        )
    ],
    managed_policy_arns=["arn:aws:iam::aws:policy/AWSAppRunnerFullAccess"],
    name="navigator-backend-github-actions-deploy",
)
