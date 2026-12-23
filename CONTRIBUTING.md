# Contributing

Use a feature branch and open a pull request. Install Go 1.25+, PostgreSQL client tools and golangci-lint v2.16.0. Follow the README to start a disposable database. Export TEST_DATABASE_URL using that database's connection string. Run gofmt, make check and make bench for performance changes. Tests create and drop isolated schemas. Plain go test skips database cases without TEST_DATABASE_URL.

Include a regression test and describe any changes to delivery semantics. Add a new numbered migration for future schema changes and extend the migration runner. Never include private payloads or connection strings in reports.
