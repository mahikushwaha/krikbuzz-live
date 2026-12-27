# Krikbuzz Live

A live cricket match centre with AI.

- Live: https://krikbuzz-live-iry3.onrender.com
- Design notes: [ARCHITECTURE.md](ARCHITECTURE.md)

## Features
Sign up and login (fan and admin), ball-by-ball feed and scorecard, WebSocket updates with replay,
over predictions with a leaderboard, moderated fan chat, AI commentary, "Ask the match",
innings summary, offline scorecard, voice questions, wicket alerts, and a real-matches search.
The demo match (`demo`) is simulated.

## Run locally
Needs Node 20+, a Postgres database and a Groq API key.

```
npm install
node --env-file=.env server.js
```

| `.env` name | Purpose |
|---|---|
| DATABASE_URL, JWT_SECRET | Required |
| GROQ_API_KEY | AI commentary, moderation, question matching |
| ADMIN_EMAIL, ADMIN_PASSWORD | Creates the admin account |
| CRICKET_API_KEY | Optional: real matches (cricketdata.org) |
| REDIS_URL | Optional: run 2 instances |

## API
`GET /api/health`, `POST /api/auth/signup`, `POST /api/auth/login`, `GET /api/matches`,
`GET /api/matches/demo/balls?since=<seq>`, `WS /ws?matchId=demo&since=<seq>`,
`POST .../predictions`, `GET .../leaderboard`, `POST .../chat`, `POST .../ask`, `POST .../simulate` (admin).

## Rules
Overs are numbered from 1. Only the next over is open for prediction. 10 points for the right bucket, 3 for a neighbouring one.

## Limits
The last 5000 balls are kept for replay. With one instance, the simulator rests after 10 minutes with no visitors.
Ask answers a fixed set of questions about the current innings.

## Test
`npm test` (set `BASE_URL` to include the live contract test)

## Built with
Developed with AI assistance (Claude).
