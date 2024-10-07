#!/bin/bash

# Usage - Ensure your aws environment is set up, then it will list all the apprunner services and their versions
#
# --------------------------------------------------------------------------------
#
set -ou pipefail

get_versions() {
	aws apprunner describe-service --service-arn "$2" --region "$1" | jq -r ".Service.SourceConfiguration.ImageRepository.ImageIdentifier" |
		while read -r version; do
			echo "Service ARN: $2"
			echo "Image Tag  : ${version}"
			echo "---------------------------------"
		done
}

get_services() {
	aws apprunner list-services --region "$1" | jq -r ".ServiceSummaryList[] | .ServiceArn" |
		while read -r service; do
			get_versions "$1" "${service}"
		done
}

get_services eu-west-1
