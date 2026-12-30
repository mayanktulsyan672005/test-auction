# Test Cricket Auction multiplayer room server

Node.js 20+ / Express / Socket.IO backend and a working room lobby at `/multiplayer.html`.

## Room features implemented
- Create/join with six-character room code; max 10 human identities per room.
- Host can toggle AI Teams ON/OFF, kick participants, start/end room.
- Kicked identities are retained outside the active roster; the same player identity can rejoin later if a slot is available.
- A disconnected host does not end the room; the same host identity regains host controls when reconnecting with the saved browser identity.
- Ready state and team name sync live.

## Run locally
`npm install` then `npm start`; open `http://localhost:3000/multiplayer.html` in multiple browsers/devices on the same reachable host.

## Current scope
The original `index.html` remains the existing single-device auction. The new `multiplayer.html` is a functional room/lobby. `host:start` changes the room status, but the existing Test Auction bidding engine, player pool, AI bidding, purse and squad updates are **not yet synchronized between clients**. Do not advertise live multiplayer bidding until that integration is completed.

## Render
Create a Node Web Service from this folder/repository. Build command: `npm install`; Start command: `npm start`. The lobby URL will be `/multiplayer.html` and health endpoint `/health`.

Room state currently lives in server memory; service restarts clear active rooms. Use one service instance until shared persistence/adapters are added.
