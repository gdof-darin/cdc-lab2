Notes
Team: Diana Dauletzhan
How to run my image
The Docker image is published on GitHub Container Registry.
To start the three nodes using the published image, run:
IMAGE=ghcr.io/gdof-darin/cdc-lab2:3bb302ca0bc2e476c13df59a3b5e806091f23b02 docker compose up -d
The three servers are available on ports 8001, 8002 and 8003.
To check that they are running, use:
curl http://localhost:8001/health
curl http://localhost:8002/health
curl http://localhost:8003/health
To stop the servers, run:
docker compose down
One design decision and why
I used a separate FIFO message queue and background worker for each peer. This allows messages to be delivered in order to each server and retried when a server is temporarily unavailable. It also prevents a network problem with one peer from blocking requests to the other peers.
One bug I had, how I found it, and a link to the commit that fixed it
During the first Docker test, the server containers stopped immediately. I checked the container logs and found a NameError because a shell command had accidentally been included in the Python file. I inspected the beginning and end of the file, removed the extra lines, and ran the complete test suite again. All 14 tests passed after the correction.
Commit that fixed the issue: https://github.com/gdof-darin/cdc-lab2/commit/3bb302ca0bc2e476c13df59a3b5e806091f23b02 
