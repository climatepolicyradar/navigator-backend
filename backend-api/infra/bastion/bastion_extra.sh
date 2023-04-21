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


# Configure SSM User (we need to manually add the ssm-user)
adduser -m ssm-user

## setup sudo access
tee /etc/sudoers.d/ssm-agent-users <<EOF
# User rules for ssm-user
ssm-user ALL=(ALL) NOPASSWD:ALL
EOF
chmod 440 /etc/sudoers.d/ssm-agent-users

# Install & configure software
amazon-linux-extras install -y postgresql14
yum install -y socat
yum install -y git
yum install -y docker
yum install -y jq
yum install -y tmux

systemctl enable docker
systemctl start docker

## access to docker
retry usermod -aG docker ssm-user

## make sure a useful message is available to display
tee /home/ssm-user/.motd <<'EOF'

 ________  ________  ________          ________  ________  ________  _________  ___  ________  ________
|\   ____\|\   __  \|\   __  \        |\   __  \|\   __  \|\   ____\|\___   ___\\  \|\   __  \|\   ___  \
\ \  \___|\ \  \|\  \ \  \|\  \       \ \  \|\ /\ \  \|\  \ \  \___|\|___ \  \_\ \  \ \  \|\  \ \  \\ \  \
 \ \  \    \ \   ____\ \   _  _\       \ \   __  \ \   __  \ \_____  \   \ \  \ \ \  \ \  \\\  \ \  \\ \  \
  \ \  \____\ \  \___|\ \  \\  \|       \ \  \|\  \ \  \ \  \|____|\  \   \ \  \ \ \  \ \  \\\  \ \  \\ \  \
   \ \_______\ \__\    \ \__\\ _\        \ \_______\ \__\ \__\____\_\  \   \ \__\ \ \__\ \_______\ \__\\ \__\
    \|_______|\|__|     \|__|\|__|        \|_______|\|__|\|__|\_________\   \|__|  \|__|\|_______|\|__| \|__|
                                                             \|_________|

Useful scripts can be found in /home/ssm-user/bin
Useful environment variables can be found in /home/ssm-user/BASTION-ENV

EOF

mkdir /home/ssm-user/bin
tee /home/ssm-user/.bashrc <<EOF
export PATH=/home/ssm-user/bin:$PATH
EOF
