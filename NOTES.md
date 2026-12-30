# Notes

Team: Diar Telgarin, Kuantaev Ayan

**How to run our image:**
On main, run: `DOCKER_DEFAULT_PLATFORM=linux/amd64 IMAGE=ghcr.io/diartelgarin/cdc-lab2:$(git rev-parse HEAD) docker compose up`
The nodes listen on localhost ports 8001, 8002 and 8003.

**One design decision and why:**
Each peer has one outgoing queue and one sender thread. This keeps every channel FIFO, so a snapshot marker cannot overtake a money transfer sent before it. A failed send is retried, and message ids stop duplicates from being applied twice.

**One bug I had, how I found it, and a link to the commit that fixed it:**
BUG
