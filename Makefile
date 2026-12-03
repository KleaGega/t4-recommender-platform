# T4-A task runner (Linux / macOS / Git Bash with make). Windows PowerShell: .\t4a.ps1 <target>
DC   = docker compose
RUN  = $(DC) exec workbench python -m t4a

.PHONY: help build up down demo synthetic download batch stream stop-stream test bench validate handover sample clean logs

help:
	@echo "build up demo synthetic download batch stream stop-stream test bench validate handover sample logs down clean"

build:            ## build the image
	$(DC) build workbench

up:               ## Kafka + Kafka UI + workbench (one command environment)
	$(DC) up -d kafka kafka-init kafka-ui workbench

demo: up synthetic batch stream   ## full demo on synthetic data in one command

synthetic: up     ## synthetic raw data (no download needed)
	$(RUN) synthetic

download: up      ## real Amazon Reviews 2023 data for conf/pipeline.yaml categories
	$(RUN) download

batch: up         ## bronze -> silver -> gold -> features -> optimize -> training set -> population -> replay
	$(RUN) batch

stream: up        ## streaming app + click simulator + review replay + feedback simulator
	$(DC) --profile stream up -d streaming simulator review-replay feedback

stop-stream:
	$(DC) --profile stream stop streaming simulator review-replay feedback

test: up
	$(DC) exec workbench pytest -q tests

bench: up         ## layout benchmark (batch) + ingestion benchmark (needs `make stream`)
	$(RUN) bench-layout
	$(RUN) bench-ingest

validate: up
	$(RUN) validate

handover: up      ## full export for T4-B / T4-C
	$(RUN) handover

sample: up        ## 5% user sample for T4-B / T4-C
	$(RUN) handover --sample-permille 50

logs:
	$(DC) --profile stream logs -f --tail 50 streaming simulator review-replay feedback

down:
	$(DC) --profile stream down

clean:            ## WARNING: deletes Kafka data and the lake volume
	$(DC) --profile stream down -v
