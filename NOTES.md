# Lab 2 notes

**Team:** Diana Dauletzhan

## How to run the image

From the repository checkout at the commit you want to run, use this after the GitHub Actions publish job for that commit succeeds:

```sh
image="ghcr.io/gdof-darin/cdc-lab2:$(git rev-parse HEAD)"
docker pull "$image"
IMAGE="$image" docker compose up -d
curl http://localhost:8001/health
curl http://localhost:8002/health
curl http://localhost:8003/health
```

You should see replies identifying `node-a`, `node-b`, and `node-c`. Use `docker compose down` to stop the nodes.

## One design decision

I used a separate first-in, first-out queue and background worker for each peer. Each worker sends messages to its peer in the order they were queued. If a peer is unreachable, its worker keeps trying while the other workers continue. The receiver remembers message IDs so a retry cannot add the same message twice while that node is running.

## One bug and how I found it

During a Docker test, the containers stopped at startup. The logs showed a Python `NameError`. A shell command had accidentally been pasted into `node.py`. I removed the extra lines and reran the test suite. All 14 tests passed locally.

[Commit that fixed the startup bug](https://github.com/gdof-darin/cdc-lab2/commit/3bb302ca0bc2e476c13df59a3b5e806091f23b02)
