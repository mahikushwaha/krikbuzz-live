# Architecture

Browser (`public/index.html`) ⇄ HTTP and WebSocket ⇄ Node server (`server.js`, Express + ws) ⇄ Postgres. Groq provides the LLM. Redis is optional.

## Life of a ball
1. The simulator creates a ball every 2.5 s and computes the new match state.
2. The ball and state are saved to `balls`, keyed by an increasing `seq`.
3. It is added to the in-memory replay buffer and sent to every socket.
4. After an over, predictions are scored (10 exact, 3 neighbouring bucket).
5. AI commentary is requested in batches every 9 s. A plain line shows until it arrives.

## Reconnect
The client sends its last `seq`. The server sends all later balls and then subscribes the socket, synchronously, so no live ball can slip between.

## Predictions
Only the next over is accepted; it locks when that over's first delivery starts. A primary key on user, game, innings and over prevents duplicates.

## AI guardrails
- Ask: the model only picks a question type. Code writes every number from stored balls.
- Commentary and summaries with a number not in their input are rejected. This checks numbers, not every claim.
- Chat: a word list plus LLM moderation. If the LLM is unavailable, only the word list applies.

## Auth
Passwords are hashed with bcrypt. JWT bearer tokens carry the role. `simulate` is checked for `admin` on the server.

## Scaling and limits
- With `REDIS_URL`, one instance holds a leader lock and bowls; all instances fan out through pub/sub.
- Replay keeps the last 5000 balls. A single instance rests when unwatched for 10 minutes.
- At 100,000 fans, fan-out from each Node process breaks first: add instances behind a load balancer and cap chat fan-out.

## Built with
Developed with AI assistance (Claude).
