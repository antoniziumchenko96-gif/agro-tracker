# Agro Tracker

Greenhouse operations panel for daily measurements, fertilizer recipes, stock, and climate.

This repository is a public demo with sample figures. It is not connected to a working farm.

## Try the demo

https://demo.185-70-196-178.sslip.io

- Email: `demo@example.com`
- Password: `Demo1234!`

Registration is closed. The login on the page is the account to use.

## Stack

- FastAPI and PostgreSQL
- Docker Compose
- One web interface served by the API

## Run locally

```bash
cp .env.example .env
```

Set `POSTGRES_PASSWORD`, `SECRET_KEY`, and `ADMIN_INVITE_CODE` in `.env`, then:

```bash
docker compose up --build
```

Open http://127.0.0.1:8001 and sign in with the demo account. On startup the app creates that account and the sample sections.
