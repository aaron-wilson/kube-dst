#!/usr/bin/env bash
# Runs the conformance spec against a throwaway single-node Kubernetes (k3s) on
# one small EC2 instance. Needs only the AWS CLI (with credentials) and ssh.
# Nothing listens publicly but SSH from your current IP: the API proxy binds to
# the instance's 127.0.0.1 and is reached through an SSH tunnel.
#
#   scripts/conformance-ec2.sh [--dry-run] [--region REGION] up|test|down|all
#
#   up    create key pair, security group and instance; wait for k3s (idempotent)
#   test  open the tunnel, run the conformance checks, close the tunnel
#   down  terminate the instance and delete the security group and key pair
#   all   up, test, then down even if the tests fail
#
# Environment: AWS_REGION (or --region; default us-east-1), INSTANCE_TYPE
# (default t4g.small, an arm64 burstable type), CONFORMANCE_PORT (default 8001).
# Everything created is tagged Project=kube-dst-conformance.
set -euo pipefail

PROJECT="kube-dst-conformance"
REGION="${AWS_REGION:-us-east-1}"
TYPE="${INSTANCE_TYPE:-t4g.small}"
PORT="${CONFORMANCE_PORT:-8001}"
KEY_FILE="${HOME}/.ssh/${PROJECT}.pem"
AMI_PARAM="/aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-arm64"
DRY_RUN=0
TUNNEL_PID=""

usage() {
  sed -n '2,17p' "$0" | sed 's/^# \{0,1\}//'
  exit 2
}

run() {
  if [[ "$DRY_RUN" == 1 ]]; then
    printf '+ %s\n' "$*"
  else
    "$@"
  fi
}

aws_() { aws --region "$REGION" --output text "$@"; }

instance_id() {
  aws_ ec2 describe-instances \
    --filters "Name=tag:Project,Values=${PROJECT}" \
      "Name=instance-state-name,Values=pending,running" \
    --query 'Reservations[].Instances[].InstanceId' | awk '{print $1}'
}

group_id() {
  aws_ ec2 describe-security-groups --filters "Name=group-name,Values=${PROJECT}" \
    --query 'SecurityGroups[0].GroupId' 2>/dev/null | grep -v None || true
}

public_ip() {
  aws_ ec2 describe-instances --instance-ids "$1" \
    --query 'Reservations[0].Instances[0].PublicIpAddress'
}

# Installs k3s without its add-ons and runs the API proxy on localhost:$PORT.
user_data() {
  cat <<EOF
#!/bin/bash
set -euo pipefail
curl -sfL https://get.k3s.io | INSTALL_K3S_EXEC="server --disable traefik --disable servicelb --disable metrics-server --disable local-storage" sh -
cat >/etc/systemd/system/kube-api-proxy.service <<UNIT
[Unit]
After=k3s.service
Requires=k3s.service
[Service]
Environment=KUBECONFIG=/etc/rancher/k3s/k3s.yaml
ExecStart=/usr/local/bin/k3s kubectl proxy --address=127.0.0.1 --port=${PORT}
Restart=always
RestartSec=2
[Install]
WantedBy=multi-user.target
UNIT
systemctl daemon-reload
systemctl enable --now kube-api-proxy
EOF
}

up() {
  if [[ ! -f "$KEY_FILE" ]]; then
    run aws_ ec2 delete-key-pair --key-name "$PROJECT" >/dev/null 2>&1 || true
    if [[ "$DRY_RUN" == 1 ]]; then
      run aws_ ec2 create-key-pair --key-name "$PROJECT" "> $KEY_FILE"
    else
      mkdir -p "$(dirname "$KEY_FILE")"
      aws_ ec2 create-key-pair --key-name "$PROJECT" --query KeyMaterial \
        --tag-specifications "ResourceType=key-pair,Tags=[{Key=Project,Value=${PROJECT}}]" \
        >"$KEY_FILE"
      chmod 600 "$KEY_FILE"
    fi
  fi

  local group
  group="$(group_id)"
  if [[ -z "$group" ]]; then
    if [[ "$DRY_RUN" == 1 ]]; then
      run aws_ ec2 create-security-group --group-name "$PROJECT" --description "$PROJECT"
      group="sg-dry-run"
    else
      group="$(aws_ ec2 create-security-group --group-name "$PROJECT" \
        --description "SSH only, for ${PROJECT}" \
        --tag-specifications "ResourceType=security-group,Tags=[{Key=Project,Value=${PROJECT}}]" \
        --query GroupId)"
    fi
  fi
  local my_ip
  my_ip="$(curl -s https://checkip.amazonaws.com | tr -d '[:space:]')"
  run aws_ ec2 authorize-security-group-ingress --group-id "$group" \
    --protocol tcp --port 22 --cidr "${my_ip}/32" >/dev/null 2>&1 || true

  local id
  id="$(instance_id)"
  if [[ -n "$id" ]]; then
    echo "instance $id already exists"
  else
    local ami
    ami="$(aws_ ssm get-parameter --name "$AMI_PARAM" --query Parameter.Value)"
    local data
    data="$(mktemp)"
    user_data >"$data"
    if [[ "$DRY_RUN" == 1 ]]; then
      run aws_ ec2 run-instances --image-id "$ami" --instance-type "$TYPE" \
        --key-name "$PROJECT" --security-group-ids "$group" --user-data "file://$data"
      rm -f "$data"
      return
    fi
    id="$(aws_ ec2 run-instances --image-id "$ami" --instance-type "$TYPE" \
      --key-name "$PROJECT" --security-group-ids "$group" \
      --user-data "file://$data" \
      --instance-initiated-shutdown-behavior terminate \
      --tag-specifications "ResourceType=instance,Tags=[{Key=Project,Value=${PROJECT}},{Key=Name,Value=${PROJECT}}]" \
      --query 'Instances[0].InstanceId')"
    rm -f "$data"
    echo "started $id"
  fi
  [[ "$DRY_RUN" == 1 ]] && return
  aws_ ec2 wait instance-running --instance-ids "$id"
  local ip
  ip="$(public_ip "$id")"
  echo "waiting for k3s on $ip (a few minutes on first boot)"
  for _ in $(seq 1 60); do
    if ssh_ "$ip" "curl -sf http://127.0.0.1:${PORT}/readyz" >/dev/null 2>&1; then
      echo "ready: ${ip}"
      return
    fi
    sleep 10
  done
  echo "k3s did not become ready; inspect with: ssh -i $KEY_FILE ec2-user@$ip" >&2
  exit 1
}

ssh_() {
  local ip="$1"
  shift
  ssh -i "$KEY_FILE" -o StrictHostKeyChecking=accept-new -o ConnectTimeout=10 \
    "ec2-user@${ip}" "$@"
}

conformance() {
  local id ip
  id="$(instance_id)"
  if [[ -z "$id" ]]; then
    echo "no instance: run '$0 up' first" >&2
    exit 1
  fi
  ip="$(public_ip "$id")"
  if [[ "$DRY_RUN" == 1 ]]; then
    run ssh -i "$KEY_FILE" -N -L "${PORT}:127.0.0.1:${PORT}" "ec2-user@${ip}"
    run env KUBE_DST_CONFORMANCE="http://127.0.0.1:${PORT}" \
      cargo test -p kube-dst --test real_cluster -- --ignored
    return
  fi
  ssh -i "$KEY_FILE" -o StrictHostKeyChecking=accept-new -o ExitOnForwardFailure=yes \
    -N -L "${PORT}:127.0.0.1:${PORT}" "ec2-user@${ip}" &
  TUNNEL_PID=$!
  trap '[[ -n "$TUNNEL_PID" ]] && kill "$TUNNEL_PID" 2>/dev/null || true' EXIT
  sleep 3
  KUBE_DST_CONFORMANCE="http://127.0.0.1:${PORT}" \
    cargo test -p kube-dst --test real_cluster -- --ignored
}

down() {
  local id group
  id="$(instance_id)"
  if [[ -n "$id" ]]; then
    run aws_ ec2 terminate-instances --instance-ids "$id" >/dev/null
    [[ "$DRY_RUN" == 0 ]] && aws_ ec2 wait instance-terminated --instance-ids "$id"
  fi
  group="$(group_id)"
  [[ -n "$group" ]] && run aws_ ec2 delete-security-group --group-id "$group"
  run aws_ ec2 delete-key-pair --key-name "$PROJECT" >/dev/null 2>&1 || true
  run rm -f "$KEY_FILE"
  echo "removed everything tagged Project=${PROJECT} in ${REGION}"
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --dry-run) DRY_RUN=1; shift ;;
    --region) REGION="$2"; shift 2 ;;
    up) up; exit ;;
    test) conformance; exit ;;
    down) down; exit ;;
    all)
      up
      status=0
      (conformance) || status=$?
      down
      exit "$status"
      ;;
    *) usage ;;
  esac
done
usage
