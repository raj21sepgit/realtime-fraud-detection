.PHONY: up down logs submit dashboard ps clean rebuild

up:
	docker compose up -d --build
	@echo ""
	@echo "Stack starting. URLs:"
	@echo "  Flink UI    : http://localhost:8081"
	@echo "  Kafka UI    : http://localhost:8080"
	@echo "  Grafana     : http://localhost:3000  (admin / admin)"
	@echo ""
	@echo "Wait ~30s, then run: make submit"

submit:
	# Dev mode runs Beam DoFn rule logic via kafka-python (no JVM expansion service required).
	docker compose exec pipeline python -m fraud_pipeline --dev-mode

submit-flink:
	# Submit the same pipeline to the Flink runner via the Beam Job Server.
	# Requires the optional `beam-job-server` profile to be running.
	docker compose --profile flink up -d beam-job-server
	docker compose exec pipeline python -m fraud_pipeline \
		--runner=PortableRunner \
		--job_endpoint=beam-job-server:8099 \
		--environment_type=LOOPBACK \
		--streaming

logs:
	docker compose logs -f generator pipeline

ps:
	docker compose ps

dashboard:
	@command -v xdg-open >/dev/null 2>&1 && xdg-open http://localhost:3000 || \
	 command -v open >/dev/null 2>&1 && open http://localhost:3000 || \
	 echo "Open http://localhost:3000 in your browser"

down:
	docker compose down

clean:
	docker compose down -v

rebuild:
	docker compose build --no-cache
