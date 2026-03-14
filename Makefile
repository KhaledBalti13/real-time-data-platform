.PHONY: up down logs ps clean rebuild

up:
	cd app && docker compose up -d --build

down:
	cd app && docker compose down

logs:
	cd app && docker compose logs -f --tail 200

ps:
	cd app && docker compose ps

rebuild:
	cd app && docker compose build --no-cache

clean:
	rm -rf data/raw data/clean data/gold
	mkdir -p data/raw data/clean data/gold
