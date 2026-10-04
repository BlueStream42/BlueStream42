test:
	poetry run pytest -v

fmt:
	poetry run ruff check --fix
	
check:
	poetry run pyright

docker-test: build-docker-test
	docker run -v /var/run/docker.sock:/var/run/docker.sock bluestream42-test

build-docker-test:
	docker build . --target test --tag bluestream42-test

PHONY: test fmt check docker-test build-docker-test
