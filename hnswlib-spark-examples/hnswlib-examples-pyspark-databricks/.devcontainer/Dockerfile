FROM mcr.microsoft.com/devcontainers/python:1-3.12-bookworm
# Re-import the Yarn GPG key and update the sources entry to use signed-by,
# preventing apt-get update failures when building devcontainer features.
RUN curl -fsSL https://dl.yarnpkg.com/debian/pubkey.gpg \
      | gpg --dearmor -o /usr/share/keyrings/yarn-keyring.gpg \
    && echo "deb [signed-by=/usr/share/keyrings/yarn-keyring.gpg] https://dl.yarnpkg.com/debian/ stable main" \
      > /etc/apt/sources.list.d/yarn.list

# Install Databricks CLI
RUN curl -fsSL https://raw.githubusercontent.com/databricks/setup-cli/v1.31.0/install.sh | sh

# Install uv
RUN curl -LsSf https://astral.sh/uv/0.13.15/install.sh | env UV_INSTALL_DIR="/usr/local/bin" sh
