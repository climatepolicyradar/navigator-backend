#!/bin/bash

function write_error {
  echo "$*" >&2
}

function retry {
  local n=1
  local max=5
  local delay=20
  while [ "$n" -le "$max" ]; do
    "$@" && break
    if [[ $n -eq $max ]]; then
        write_error "The command '$*' has failed after $n attempts."
    else
        echo "Command '$*' failed on attempt $n/$max."
        sleep $delay;
    fi
    ((n++))
  done
}


amazon-linux-extras install -y postgresql14
yum install -y socat
yum install -y git
yum install -y docker

systemctl enable docker
systemctl start docker

retry usermod -a -G docker ec2-user
retry usermod -a -G docker ssm-user
