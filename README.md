# Krikbuzz Live
## Deploy (Render web service + Neon Postgres)
Build `npm install`, start `npm start`. Env: DATABASE_URL, JWT_SECRET (long random), GROQ_API_KEY,
ADMIN_EMAIL, ADMIN_PASSWORD, optional LLM_MODEL. Set REDIS_URL to run 2 instances.
## Design
- A ball is saved, then broadcast. `seq` increases by one. Reconnect sends `since`; replay and subscribe happen synchronously.
- Overs are 1-based in the API. Only the next over is open; it locks when its first delivery starts.
- Scoring: 10 exact, 3 neighbouring bucket.
- AI: the model classifies questions; code writes the numbers. Commentary with unknown numbers is dropped.
## Limits
All balls are held in memory; at scale, cap the replay buffer.
## Test
`npm test` (set BASE_URL for the live contract test)

## Two instances
Same DATABASE_URL, JWT_SECRET and REDIS_URL; start one with PORT=3000 and one with PORT=3001.
One takes the Redis leader lock and bowls; if it dies the other takes over in about 10 s.
