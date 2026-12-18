# Use Ubuntu 24.04 as the base image
FROM ubuntu:noble

# Set non-interactive mode for APT
ENV DEBIAN_FRONTEND=noninteractive

# memtier_benchmark 2.6.2. To upgrade, update both values together.
ARG MEMTIER_COMMIT=ffcaed71e557d033b7c798577198025cbffd3ae5
ARG MEMTIER_SHA256=7df5a76c9dffe66041f42cf9e414fea0b77245fc2a504183f5be982a875346a8

# Combine all apt operations into fewer layers
RUN apt update && \
    apt install -y --no-install-recommends \
        ca-certificates \
        lsb-release \
        curl \
        gpg \
        sudo \
        wget && \
    # Install all packages in one command
    apt install -y --no-install-recommends \
        libssl-dev \
        build-essential \
        git \
        vim \
        bash \
        gdb \
        cmake \
        ninja-build \
        bash-completion \
        entr \
        coreutils \
        libsystemd-dev \
        python3-pip \
        python3.12-venv \
        locales-all \
        locales \
        clang-tidy \
        clang-format \
        clangd \
        jq \
        ccache \
        lld \
        mold \
        lcov \
        autoconf \
        automake \
        pkg-config \
        libevent-dev \
        zlib1g-dev && \
    # Build memtier_benchmark from a pinned, checksummed source release
    curl -fsSL --retry 3 --retry-all-errors "https://github.com/RedisLabs/memtier_benchmark/archive/${MEMTIER_COMMIT}.tar.gz" -o /tmp/memtier.tar.gz && \
    echo "${MEMTIER_SHA256}  /tmp/memtier.tar.gz" | sha256sum -c - && \
    mkdir /tmp/memtier && \
    tar -xzf /tmp/memtier.tar.gz -C /tmp/memtier --strip-components=1 && \
    (cd /tmp/memtier && autoreconf -ivf && ./configure && make -j"$(nproc)" && make install) && \
    # Install precompiled dependencies for fast builds
    ARCH=$(dpkg --print-architecture) && \
    wget -q "https://github.com/valkey-io/valkey-search/releases/download/1.0.0-rc1/valkey-search-deps-ubuntu-noble-${ARCH}.deb" -O /tmp/valkey-search-deps.deb && \
    dpkg -i /tmp/valkey-search-deps.deb && \
    rm -f /tmp/valkey-search-deps.deb && \
    # Update certificates
    update-ca-certificates && \
    # Clean up apt cache to reduce image size
    apt clean && \
    rm -rf /var/lib/apt/lists/* /tmp/* /var/tmp/*

# /usr/local/bin should always come before /usr/bin in the PATH
ENV PATH="/usr/local/bin:$PATH"

# Set working directory
WORKDIR /workspace

ARG USER_UID=1000
ENV USER_UID=${USER_UID}
ARG USER_NAME=ubuntu
ENV USER_NAME=${USER_NAME}
ARG USER_GID=1000
ENV USER_GID=${USER_GID}
ARG USER_GNAME=ubuntu
ENV USER_GNAME=${USER_GNAME}

# Check if the target group name exists and has a different GID. If so, delete it.
RUN EXISTING_GID=$(getent group $USER_GNAME | cut -d: -f3 || true); \
    if [ ! -z "$EXISTING_GID" ] && [ "$EXISTING_GID" != "$USER_GID" ]; then \
    echo "Deleting existing group '$USER_GNAME' (GID $EXISTING_GID) to avoid conflict with target GID $USER_GID."; \
    groupdel $USER_GNAME; \
    fi

RUN if getent group $USER_GID > /dev/null; then \
    CURRENT_GROUP_NAME=$(getent group $USER_GID | cut -d: -f1); \
    if [ "$CURRENT_GROUP_NAME" != "$USER_GNAME" ]; then \
    groupmod -n $USER_GNAME $CURRENT_GROUP_NAME; \
    fi; \
    elif getent group $USER_GNAME > /dev/null; then \
    GROUP_CURRENT_GID=$(getent group $USER_GNAME | cut -d: -f3); \
    if [ "$GROUP_CURRENT_GID" != "$USER_GID" ]; then \
    groupmod -g $USER_GID $USER_GNAME; \
    fi; \
    else \
    groupadd -g $USER_GID $USER_GNAME; \
    fi
RUN if getent passwd $USER_UID > /dev/null; then \
    CURRENT_USER_NAME=$(getent passwd $USER_UID | cut -d: -f1); \
    if [ "$CURRENT_USER_NAME" != "$USER_NAME" ]; then \
    rm -rf /home/$USER_NAME || true; \
    usermod -l $USER_NAME -g $USER_GID -d /home/$USER_NAME -m $USER_UID; \
    fi; \
    elif getent passwd $USER_NAME > /dev/null; then \
    CURRENT_USER_ID=$(getent passwd $USER_NAME | cut -d: -f3); \
    if [ "$CURRENT_USER_ID" != "$USER_UID" ]; then \
    rm -rf /home/$USER_NAME || true; \
    usermod -u $USER_UID -d /home/$USER_NAME $USER_NAME; \
    fi; \
    else \
    useradd -ms /bin/bash -u $USER_UID -g $USER_GID $USER_NAME; \
    fi
RUN echo "$USER_NAME ALL=(ALL) NOPASSWD:ALL" >> /etc/sudoers || true;

USER $USER_NAME
ENV HOME=/home/$USER_NAME

# Add an alias for 'vi' to point to 'vim' if 'vi' doesn't exist, and set a
# distinct prompt so interactive shells clearly indicate the devcontainer.
RUN echo 'if ! command -v vi &> /dev/null; then alias vi="vim"; fi' >> /home/$USER_NAME/.bashrc && \
    printf '%s\n' 'PS1="\[\033[01;35m\][devcontainer]\[\033[00m\] \[\033[01;36m\]\u@\h\[\033[00m\]:\[\033[01;34m\]\w\[\033[00m\]\$ "' >> /home/$USER_NAME/.bashrc

# Ensure the history file exists and configure permissions
RUN touch /home/$USER_NAME/.bash_history && \
    chmod 600 /home/$USER_NAME/.bash_history

# Default shell
SHELL ["/bin/bash", "-c"]

