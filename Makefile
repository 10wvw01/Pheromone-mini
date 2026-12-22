.PHONY: build test deploy e2e
build:
	bash scripts/v150/build.sh
test:
	go test -count=1 ./...
	go test -race -count=1 ./...
deploy: build
	bash scripts/v150/deploy.sh
e2e:
	python3 tests/e2e/v150/e2e.py
