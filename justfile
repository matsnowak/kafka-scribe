# Development tasks. Run `just` to list them.

default:
    @just --list

# Format, lint and run the unit tests; needs no broker
check:
    cargo fmt --all --check
    cargo clippy --all-targets -- -D warnings
    cargo test

# Reformat the code
fmt:
    cargo fmt --all

# Run CI's lint and test steps before commits that touch code (this clone only;
# replaces a global core.hooksPath here)
hooks:
    git config core.hooksPath .githooks

# Check dependencies for advisories, license and source policy
deny:
    cargo deny check

# Start a single-node Kafka on localhost:19092
kafka-up:
    docker compose up -d --wait

# Stop Kafka and delete its data
kafka-down:
    docker compose down -v

# Run the end-to-end tests against the broker from `kafka-up`
e2e:
    cargo test --test e2e -- --ignored

# Everything CI runs
ci: check deny kafka-up e2e kafka-secured-up e2e-secured

# Produce sample orders, then capture, summarize and replay them
demo:
    scripts/demo.sh

# Install kscribe from this checkout
install:
    cargo install --path . --locked

# Start the SASL and ACL broker on localhost:19093 (beside the plain one)
kafka-secured-up:
    docker compose -f docker-compose.secured.yml up -d --wait

# Stop the secured broker and delete its data
kafka-secured-down:
    docker compose -f docker-compose.secured.yml down -v

# Run the secured end-to-end tests against the broker from `kafka-secured-up`
e2e-secured:
    cargo test --test e2e_secured -- --ignored
