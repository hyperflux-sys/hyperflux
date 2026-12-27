# List what is missing; builds and changes nothing
check:
  @scripts/setup-dev-env.sh --check

# Install what is missing (Ubuntu and Debian)
install:
  @scripts/setup-dev-env.sh --install
