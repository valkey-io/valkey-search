#!/bin/bash

# Find the workspace root (parent of .devcontainer). The container mounts it at
# the same absolute path as on the host, so paths recorded by the build (e.g.
# compile_commands.json) are valid for host tools such as clangd.
SCRIPT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
WORKSPACE_DIR=$(cd "$SCRIPT_DIR/.." && pwd)

# Get the current user's UID and GID to avoid permission mismatch issues
USER_UID=$(id -u)
USER_GID=$(id -g)
USER_NAME=$(id -un)
USER_GNAME=$(id -gn)

# Determine the command to run
COMMAND=("$@")
if [ ${#COMMAND[@]} -eq 0 ]; then
  COMMAND=("bash")
fi

# Detect if running in an interactive terminal (TTY)
INTERACTIVE_FLAGS=""
if [ -t 0 ] && [ -t 1 ]; then
  INTERACTIVE_FLAGS="-it"
fi

CREATED_CONTAINER=false
DOCKER_PID=""

cleanup() {
  local was_created="${CREATED_CONTAINER}"
  CREATED_CONTAINER=false
  if [ "$was_created" = "true" ] && [ -n "$CONTAINER_ID" ]; then
    docker rm -f "$CONTAINER_ID" >/dev/null 2>&1 || true
  fi
  if [ -n "$DOCKER_PID" ]; then
    kill "$DOCKER_PID" >/dev/null 2>&1 || true
    wait "$DOCKER_PID" >/dev/null 2>&1 || true
    DOCKER_PID=""
  fi
  if [ "$was_created" = "true" ] && [ -n "$CONTAINER_ID" ]; then
    docker rm -f "$CONTAINER_ID" >/dev/null 2>&1 || true
  fi
}
# Register cleanup traps
trap cleanup EXIT
trap 'cleanup; exit 130' INT
trap 'cleanup; exit 143' TERM

# Search for a running devcontainer for this workspace
CONTAINER_ID=$(docker ps --filter "label=devcontainer.local_folder=$WORKSPACE_DIR" -q | head -n 1)

# Run a docker client in the background and wait for it, so INT/TERM traps fire
# promptly while it runs. The client keeps the caller's stdin through fd 3,
# because Bash points stdin of background jobs at /dev/null. A closed stdin
# falls back to /dev/null; only -it reads stdin, and -it needs a TTY on fd 0.
run_docker_client() {
  { exec 3<&0; } 2>/dev/null || exec 3</dev/null
  "$@" <&3 3<&- &
  DOCKER_PID=$!
  exec 3<&-
  local rc=0
  wait "$DOCKER_PID" || rc=$?
  DOCKER_PID=""
  return "$rc"
}

# Reuse a running devcontainer only when it has this checkout mounted at the
# host path. The image creates /workspace itself, so a bare directory check
# can match an older container that mounts the checkout elsewhere.
if [ -n "$CONTAINER_ID" ] && docker exec "$CONTAINER_ID" test -f "$WORKSPACE_DIR/.devcontainer/run_in_docker.sh" 2>/dev/null; then
  # Running container found! 
  
  copy_to_container() {
    local src="$1"
    local dst="$2"
    local mode="$3"
    local tmp="${dst}.tmp.$$"
    if docker cp "$src" "$CONTAINER_ID:$tmp"; then
      docker exec -u root "$CONTAINER_ID" sh -c \
        'chown "$1:$2" "$3" && chmod "$4" "$3" && mv -f "$3" "$5" || { rm -f "$3"; exit 1; }' \
        _ "$USER_UID" "$USER_GID" "$tmp" "$mode" "$dst"
    else
      docker exec -u root "$CONTAINER_ID" rm -f "$tmp" >/dev/null 2>&1 || true
    fi
  }

  # Copy .gitconfig from host if it exists to ensure git settings are available inside
  if [ -f "$HOME/.gitconfig" ]; then
    copy_to_container "$HOME/.gitconfig" "/home/$USER_NAME/.gitconfig" 644
  fi

  # Copy non-secret SSH configuration from host if it exists (never private keys)
  if [ -d "$HOME/.ssh" ]; then
    docker exec -u "$USER_NAME" "$CONTAINER_ID" sh -c 'mkdir -p "$1" && chmod 700 "$1"' _ "/home/$USER_NAME/.ssh" 2>/dev/null || true
    for item in config known_hosts known_hosts2; do
      if [ -f "$HOME/.ssh/$item" ]; then
        copy_to_container "$HOME/.ssh/$item" "/home/$USER_NAME/.ssh/$item" 600
      fi
    done
  fi
  
  # Execute inside the container
  ENV_FLAGS=("-e" "TERM=$TERM" "-e" "BUILD_DIR_SUFFIX=-container")

  # Killing the client on a signal leaves the reused devcontainer, and the
  # command inside it, running: docker exec does not forward signals.
  DOCKER_EXIT=0
  run_docker_client docker exec $INTERACTIVE_FLAGS "${ENV_FLAGS[@]}" -u "$USER_NAME" -w "$WORKSPACE_DIR" "$CONTAINER_ID" "${COMMAND[@]}" || DOCKER_EXIT=$?
  exit "$DOCKER_EXIT"
else
  # Fallback: Build and run a new container
  CONTAINER_ID=""
  IMAGE_NAME="valkey-search-dev"
  
  # Build/update the docker image using the Dockerfile from .devcontainer
  if ! docker build -q -t "$IMAGE_NAME" \
    --build-arg USER_UID="$USER_UID" \
    --build-arg USER_NAME="$USER_NAME" \
    --build-arg USER_GID="$USER_GID" \
    --build-arg USER_GNAME="$USER_GNAME" \
    -f "$WORKSPACE_DIR/.devcontainer/Dockerfile" \
    "$WORKSPACE_DIR/.devcontainer" >/dev/null; then
    echo "Error: Failed to build Docker image '$IMAGE_NAME'." >&2
    exit 1
  fi

  # Mount .gitconfig if it exists on the host
  GITCONFIG_MOUNT=()
  if [ -f "$HOME/.gitconfig" ]; then
    GITCONFIG_MOUNT=("-v" "$HOME/.gitconfig:/home/$USER_NAME/.gitconfig:ro")
  fi

  # Mount non-secret SSH config files if they exist on the host (never private keys)
  SSH_MOUNTS=()
  if [ -f "$HOME/.ssh/config" ]; then
    SSH_MOUNTS+=("-v" "$HOME/.ssh/config:/home/$USER_NAME/.ssh/config:ro")
  fi
  if [ -f "$HOME/.ssh/known_hosts" ]; then
    SSH_MOUNTS+=("-v" "$HOME/.ssh/known_hosts:/home/$USER_NAME/.ssh/known_hosts:ro")
  fi

  # Mount .ccache if it exists on the host, or create it
  CCACHE_MOUNT=()
  if [ ! -d "$HOME/.ccache-valkey-devcontainer" ]; then
    mkdir -p "$HOME/.ccache-valkey-devcontainer"
  fi
  CCACHE_MOUNT=("-v" "$HOME/.ccache-valkey-devcontainer:/home/$USER_NAME/.ccache")

  ENV_FLAGS=("-e" "TERM=$TERM" "-e" "BUILD_DIR_SUFFIX=-container")
  CONTAINER_ID="valkey-search-runner-$$"
  CREATED_CONTAINER=true

  DOCKER_RUN_ARGS=(
    --rm
    --name "$CONTAINER_ID"
    -v "$WORKSPACE_DIR":"$WORKSPACE_DIR"
    -w "$WORKSPACE_DIR"
    -u "$USER_UID:$USER_GID"
    "${GITCONFIG_MOUNT[@]}"
    "${SSH_MOUNTS[@]}"
    "${CCACHE_MOUNT[@]}"
    --network host
    --security-opt seccomp=unconfined
    --cap-add SYS_PTRACE
    "${ENV_FLAGS[@]}"
    "$IMAGE_NAME"
    "${COMMAND[@]}"
  )

  DOCKER_EXIT=0
  run_docker_client docker run $INTERACTIVE_FLAGS "${DOCKER_RUN_ARGS[@]}" || DOCKER_EXIT=$?
  exit "$DOCKER_EXIT"
fi
