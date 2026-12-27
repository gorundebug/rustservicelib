.PHONY: api api-check test test-postgresql fmt lint

api:
	./scripts/api-docker.sh sync_api.sh

api-check:
	./scripts/api-docker.sh check_api.sh

test:
	./scripts/test.sh

# Transactions and queries on a disposable PostgreSQL.
test-postgresql:
	./scripts/test-postgresql.sh

fmt:
	bash -c 'source scripts/dependency-proxy-env.sh; docker build --build-arg "DEPENDENCY_DOCKER_REGISTRY=$${DEPENDENCY_DOCKER_REGISTRY:-docker.io}" --target fmt --tag rustservicelib-fmt . && docker run --rm -v "$(CURDIR):/workspace" rustservicelib-fmt'

lint:
	bash -c 'source scripts/dependency-proxy-env.sh; docker build --build-arg "DEPENDENCY_DOCKER_REGISTRY=$${DEPENDENCY_DOCKER_REGISTRY:-docker.io}" --target lint --tag rustservicelib-lint .'
