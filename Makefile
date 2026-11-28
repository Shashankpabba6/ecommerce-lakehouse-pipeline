.PHONY: build demo run report test clean

build:
	docker compose build

demo: build            ## 3 weeks of data, then an incremental top-up
	docker compose run --rm generate
	docker compose run --rm pipeline
	docker compose run --rm pipeline generate --start 2026-09-22 --days 7
	docker compose run --rm pipeline
	docker compose run --rm report

run:
	docker compose run --rm pipeline

report:
	docker compose run --rm report

test: build
	docker compose run --rm tests

clean:
	rm -rf data
