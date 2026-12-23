.PHONY: check test lint bench
check: test lint
	go vet ./...
	sh smoke.sh
test:
	@test -n "$$TEST_DATABASE_URL" || (echo 'Set TEST_DATABASE_URL'; exit 1)
	go test -race -count=1 -cover ./...
lint:
	golangci-lint run
bench:
	@test -n "$$TEST_DATABASE_URL"
	go test -run '^$$' -bench . -benchmem -count 3 .
