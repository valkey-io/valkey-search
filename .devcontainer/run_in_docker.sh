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

resolve_physical_abs_path() {
  local p="$1"
  if [[ "${p}" != /* ]] || [[ "${p}" == *$'\n'* || "${p}" == *$'\r'* ]]; then
    return 1
  fi
  if command -v realpath >/dev/null 2>&1; then
    local rp
    if rp=$(realpath -m -- "${p}" 2>/dev/null && printf x); then
      rp="${rp%x}"
      rp="${rp%$'\n'}"
      if [[ "${rp}" == *$'\n'* || "${rp}" == *$'\r'* ]]; then
        return 1
      fi
      printf '%s' "${rp}"
      return 0
    fi
  fi
  # Portable fallback without GNU realpath -m: walk component by component,
  # resolving every existing component physically before collapsing '..'.
  local IFS='/'
  local -a parts=()
  local part cur="/" next resolved
  read -r -d '' -a parts < <(printf '%s\0' "${p}")
  for part in "${parts[@]}"; do
    case "${part}" in
      ""|".")
        ;;
      "..")
        if [ "${cur}" != "/" ]; then
          cur="${cur%/*}"
          cur="${cur:-/}"
        fi
        ;;
      *)
        next="${cur%/}/${part}"
        if [ -d "${next}" ] && resolved=$(cd -P -- "${next}" 2>/dev/null && { pwd -P && printf x; }); then
          resolved="${resolved%x}"
          resolved="${resolved%$'\n'}"
          if [[ "${resolved}" == *$'\n'* || "${resolved}" == *$'\r'* ]]; then
            return 1
          fi
          cur="${resolved:-/}"
        elif [ -e "${next}" ] && command -v readlink >/dev/null 2>&1 && resolved=$(readlink -f -- "${next}" 2>/dev/null && printf x); then
          resolved="${resolved%x}"
          resolved="${resolved%$'\n'}"
          if [[ "${resolved}" == *$'\n'* || "${resolved}" == *$'\r'* ]]; then
            return 1
          fi
          cur="${resolved:-/}"
        else
          cur="${next}"
        fi
        ;;
    esac
  done
  printf '%s' "${cur}"
}

docker_csv_quote() {
  local v="$1"
  printf '"%s"' "${v//\"/\"\"}"
}

# Resolve host ccache root:
#   1. VALKEY_SEARCH_CCACHE_ROOT env var
#   2. trimmed single-line $WORKSPACE_DIR/.ccache-root
#   3. $HOME/.ccache-valkey-devcontainer (default)
DEFAULT_HOST_CCACHE_ROOT="$HOME/.ccache-valkey-devcontainer"
HOST_CCACHE_ROOT=""
if [ -n "${VALKEY_SEARCH_CCACHE_ROOT:-}" ]; then
  HOST_CCACHE_ROOT="${VALKEY_SEARCH_CCACHE_ROOT}"
elif [ -f "$WORKSPACE_DIR/.ccache-root" ] && [ ! -d "$WORKSPACE_DIR/.ccache-root" ]; then
  # Trust .ccache-root only when git confirms it is an untracked local file
  # (ls-files exit 1), so a value committed to the repo, or one git can't
  # verify, cannot choose a host directory to bind-mount read-write.
  if command -v git >/dev/null 2>&1 \
    && git -C "$WORKSPACE_DIR" rev-parse --is-inside-work-tree >/dev/null 2>&1 \
    && { git -C "$WORKSPACE_DIR" ls-files --error-unmatch .ccache-root >/dev/null 2>&1; [ $? -eq 1 ]; }; then
    HOST_CCACHE_ROOT=$(head -n 1 "$WORKSPACE_DIR/.ccache-root" | tr -d '\r' | sed 's/^[[:space:]]*//;s/[[:space:]]*$//')
  else
    echo "Warning: ignoring '$WORKSPACE_DIR/.ccache-root' because git can't confirm it is untracked; using default ccache root." >&2
  fi
fi
if [ -z "$HOST_CCACHE_ROOT" ]; then
  HOST_CCACHE_ROOT="$DEFAULT_HOST_CCACHE_ROOT"
fi
HOST_CCACHE_ROOT_RAW="${HOST_CCACHE_ROOT}"
HOST_CCACHE_ROOT=$(resolve_physical_abs_path "${HOST_CCACHE_ROOT_RAW}" 2>/dev/null || true)
DEFAULT_HOST_CCACHE_ROOT_NORM=$(resolve_physical_abs_path "${DEFAULT_HOST_CCACHE_ROOT}" 2>/dev/null || true)
HOME_NORM=""
if [ -n "${HOME:-}" ]; then
  HOME_NORM=$(resolve_physical_abs_path "${HOME}" 2>/dev/null || true)
fi
if [ -z "${HOST_CCACHE_ROOT}" ] || [ "${HOST_CCACHE_ROOT}" = "/" ] || { [ -n "${HOME_NORM}" ] && [ "${HOST_CCACHE_ROOT}" = "${HOME_NORM}" ]; }; then
  echo "Error: invalid ccache root '${HOST_CCACHE_ROOT_RAW}': must be an absolute path other than '/' or HOME." >&2
  exit 2
fi
CONTAINER_CCACHE_ROOT="/home/$USER_NAME/.ccache-valkey-search"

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

# Only reuse a running devcontainer when using the default host ccache root.
CONTAINER_ID=""
CCACHE_MOUNT_VERIFIED=false
if [ "$HOST_CCACHE_ROOT" = "$DEFAULT_HOST_CCACHE_ROOT_NORM" ]; then
  CONTAINER_ID=$(docker ps --filter "label=devcontainer.local_folder=$WORKSPACE_DIR" -q | head -n 1)
  if [ -n "$CONTAINER_ID" ]; then
    if ! LIVE_CCACHE_SRC=$(docker inspect --format "{{range .Mounts}}{{if eq .Destination \"$CONTAINER_CCACHE_ROOT\"}}{{.Source}}{{end}}{{end}}" "$CONTAINER_ID" 2>/dev/null); then
      echo "Note: failed to inspect running devcontainer mounts; starting ephemeral container." >&2
      CONTAINER_ID=""
    elif [ -n "$LIVE_CCACHE_SRC" ]; then
      LIVE_CCACHE_SRC_PHYS=$(resolve_physical_abs_path "$LIVE_CCACHE_SRC")
      if [ "$LIVE_CCACHE_SRC_PHYS" != "$HOST_CCACHE_ROOT" ]; then
        echo "Note: running devcontainer mounts ccache from '${LIVE_CCACHE_SRC_PHYS}' (expected '${HOST_CCACHE_ROOT}'); starting ephemeral container." >&2
        CONTAINER_ID=""
      else
        CCACHE_MOUNT_VERIFIED=true
      fi
    fi
  fi
else
  echo "Note: custom ccache root '${HOST_CCACHE_ROOT}' set; starting ephemeral container instead of reusing running devcontainer." >&2
fi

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
  
  EXEC_CCACHE_ROOT="/home/$USER_NAME/.ccache"
  if [ "$CCACHE_MOUNT_VERIFIED" = "true" ] && docker exec "$CONTAINER_ID" mountpoint -q "$CONTAINER_CCACHE_ROOT" 2>/dev/null; then
    EXEC_CCACHE_ROOT="$CONTAINER_CCACHE_ROOT"
  fi

  # Execute inside the container
  ENV_FLAGS=(
    "-e" "TERM=$TERM"
    "-e" "BUILD_DIR_SUFFIX=-container"
    "-e" "VALKEY_SEARCH_CCACHE_ROOT=$EXEC_CCACHE_ROOT"
  )
  if [ -n "${VALKEY_SEARCH_JOBS:-}" ]; then
    ENV_FLAGS+=("-e" "VALKEY_SEARCH_JOBS=${VALKEY_SEARCH_JOBS}")
  fi
  if [ -n "${VALKEY_SEARCH_BUILD_PROFILE:-}" ]; then
    ENV_FLAGS+=("-e" "VALKEY_SEARCH_BUILD_PROFILE=${VALKEY_SEARCH_BUILD_PROFILE}")
  fi

  # Killing the client on a signal leaves the reused devcontainer, and the
  # command inside it, running: docker exec does not forward signals.
  DOCKER_EXIT=0
  run_docker_client docker exec $INTERACTIVE_FLAGS "${ENV_FLAGS[@]}" -u "$USER_NAME" -w "$WORKSPACE_DIR" "$CONTAINER_ID" "${COMMAND[@]}" || DOCKER_EXIT=$?
  exit "$DOCKER_EXIT"
else
  # Fallback: Build and run a new container using a Dockerfile + user-identity content hash
  CONTAINER_ID=""
  _hash_input() {
    cat "$WORKSPACE_DIR/.devcontainer/Dockerfile"
    printf '\n%s:%s:%s:%s\n' "$USER_UID" "$USER_GID" "$USER_NAME" "$USER_GNAME"
  }
  if command -v sha256sum >/dev/null 2>&1; then
    DOCKERFILE_HASH=$(_hash_input | sha256sum | cut -c1-12)
  elif command -v shasum >/dev/null 2>&1; then
    DOCKERFILE_HASH=$(_hash_input | shasum -a 256 | cut -c1-12)
  else
    echo "Error: neither sha256sum nor shasum found to hash Dockerfile." >&2
    exit 1
  fi
  if [ -z "$DOCKERFILE_HASH" ]; then
    echo "Error: failed to compute Dockerfile hash." >&2
    exit 1
  fi
  IMAGE_NAME="valkey-search-dev-${DOCKERFILE_HASH}"
  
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

  # Mount host ccache root into container-side path using --mount so paths
  # containing colons or commas are preserved literally.
  mkdir -p -- "$HOST_CCACHE_ROOT"
  CCACHE_MOUNT=("--mount" "type=bind,$(docker_csv_quote "source=$HOST_CCACHE_ROOT"),$(docker_csv_quote "target=$CONTAINER_CCACHE_ROOT")")

  ENV_FLAGS=(
    "-e" "TERM=$TERM"
    "-e" "BUILD_DIR_SUFFIX=-container"
    "-e" "VALKEY_SEARCH_CCACHE_ROOT=$CONTAINER_CCACHE_ROOT"
  )
  if [ -n "${VALKEY_SEARCH_JOBS:-}" ]; then
    ENV_FLAGS+=("-e" "VALKEY_SEARCH_JOBS=${VALKEY_SEARCH_JOBS}")
  fi
  if [ -n "${VALKEY_SEARCH_BUILD_PROFILE:-}" ]; then
    ENV_FLAGS+=("-e" "VALKEY_SEARCH_BUILD_PROFILE=${VALKEY_SEARCH_BUILD_PROFILE}")
  fi
  CONTAINER_ID="valkey-search-runner-$$-${RANDOM}-$(date +%s)"
  CREATED_CONTAINER=true

  DOCKER_RUN_ARGS=(
    --init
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
