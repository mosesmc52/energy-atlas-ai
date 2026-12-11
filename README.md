# Energy Atlas AI

Energy Atlas AI is a Chainlit assistant for exploring and analyzing U.S. natural-gas data from EIA and official outlook sources.

## Requirements

- Python 3.12
- Poetry
- Docker and Docker Compose (optional)

## Setup

Create a local environment file and add your API credentials:

```bash
cp .example.env .env
poetry install
```

At minimum, set `OPENAI_API_KEY` and `EIA_API_KEY` in `.env`.

## Run locally

```bash
poetry run chainlit run chainlit/app.py -w
```

The Chainlit application is in `chainlit/app.py`. Its static assets and browser customizations are under `public/`, and its configuration is in `.chainlit/config.toml`.

## Run with Docker

```bash
make build
make up
```

Useful targets:

```bash
make upd
make logs-chainlit
make shell-chainlit
make down
```

The Compose stack contains Chainlit, Caddy, and a scheduler that refreshes EIA report inputs. Caddy exposes Chainlit on port 80 locally.

## Tests

```bash
poetry run pytest
```

## Deployment

Terraform configuration is under `infra/terraform/`, and deployment scripts are under `scripts/`.

For a production deployment:

```bash
cp .example.env .env.production
# Fill in production values, including APP_DOMAIN.
make tf-init
make tf-apply
make bootstrap-prod
```

For routine updates:

```bash
make update-prod
```

Production Compose runs Chainlit behind Caddy with automatic HTTPS and retains the shared `data/` volume used by Chainlit and the EIA scheduler.
