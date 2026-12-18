FROM mcr.microsoft.com/devcontainers/java:1-17-bookworm
# Re-import the Yarn GPG key and update the sources entry to use signed-by,
# preventing apt-get update failures when building devcontainer features.
RUN curl -fsSL https://dl.yarnpkg.com/debian/pubkey.gpg \
      | gpg --dearmor -o /usr/share/keyrings/yarn-keyring.gpg \
    && echo "deb [signed-by=/usr/share/keyrings/yarn-keyring.gpg] https://dl.yarnpkg.com/debian/ stable main" \
      > /etc/apt/sources.list.d/yarn.list

# Install sbt
RUN su vscode -c ". /usr/local/sdkman/bin/sdkman-init.sh && sdk install sbt 1.13.2"

ENV PATH="/usr/local/sdkman/candidates/sbt/current/bin:${PATH}"
