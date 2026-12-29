.PHONY: up down test loadtest race latency demo graphs

up:        ## start 3 apps, nginx and Redis
	docker compose --progress quiet up -d --build --wait

down:
	docker compose down

test:      ## unit tests with the race detector, against a throwaway Redis
	@id=$$(docker run -d --rm -p 127.0.0.1::6379 redis:8-alpine) && \
	trap "docker stop $$id >/dev/null" EXIT && \
	addr=$$(docker port $$id 6379) && \
	REDIS_ADDR=$$addr LIMIT_REDIS_ADDR=$$addr go test -race -count=1 ./...

loadtest:  ## does one limit hold across three instances?
	docker compose --progress quiet run --rm loadtest

race:      ## atomic script vs naive read-then-write
	docker compose --progress quiet run --rm loadtest race -csv /data/race.csv

latency:   ## what the limiter adds to a request
	docker compose --progress quiet run --rm loadtest latency -csv /data/latency.csv

demo:      ## load test, with Redis killed and restarted during it
	./demo.sh

graphs:    ## redraw docs/*.svg from docs/data/*.csv
	go run ./cmd/graphs
