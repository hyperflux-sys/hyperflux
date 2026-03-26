set shell := ["bash", "-euo", "pipefail", "-c"]

repo_root := justfile_directory()
workspace_dir := repo_root + "/hyperflux"
kflux_dir := workspace_dir + "/kflux"
bootstrap_script := workspace_dir + "/scripts/setup-dev-env.sh"

default:
  @just --list

# Fresh-machine bootstrap
bootstrap-check:
  {{ bootstrap_script }} --check

bootstrap-install:
  {{ bootstrap_script }} --install

bootstrap-verify:
  {{ bootstrap_script }} --check --verify-build

bootstrap-install-verify:
  {{ bootstrap_script }} --install --verify-build

# Rust workspace build and test
build:
  cd {{ workspace_dir }} && cargo build --release

build-debug:
  cd {{ workspace_dir }} && cargo build

test:
  cd {{ workspace_dir }} && cargo test -- --test-threads=1

vmm-test:
  cd {{ workspace_dir }} && cargo test -p hyperflux-vmm -- --test-threads=1

vmm-test-no-run:
  cd {{ workspace_dir }} && cargo test -p hyperflux-vmm --no-run -- --test-threads=1

fmt:
  cd {{ workspace_dir }} && cargo fmt --all

# Kernel module
kflux-build:
  cd {{ kflux_dir }} && make
