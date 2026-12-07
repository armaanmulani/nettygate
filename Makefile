.PHONY: build test up build-up down logs clean

build:
	./mvnw clean package -DskipTests

test:
	./mvnw test

up:
	docker compose -f deploy/docker-compose.yml up -d

build-up:
	./mvnw clean package -DskipTests
	docker compose -f deploy/docker-compose.yml up -d --build

down:
	docker compose -f deploy/docker-compose.yml down -v

logs:
	docker compose -f deploy/docker-compose.yml logs -f

clean:
	./mvnw clean