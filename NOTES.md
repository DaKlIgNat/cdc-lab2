# Lab 2 · Logical clocks

**Team** — Danil Mozhayev, Sayat Serikkali

## Run the three replicas

From a checkout of the published commit, run these commands with Docker Compose.

```sh
export IMAGE="ghcr.io/daklignat/cdc-lab2:$(git rev-parse HEAD)"
docker pull "$IMAGE"
docker compose up -d
curl -fsS http://127.0.0.1:8001/health
```

The nodes listen on ports 8001, 8002 and 8003. Run `docker compose down` to stop them.

## Why each peer has a queue

Every outgoing link has one worker. If A loses its connection to C, A can still reply to a client and send data to B. The worker retries the same sequence number until it gets an acknowledgment. If the original reply was lost, the receiver acknowledges the retry without adding another log entry or advancing its clocks. This ordering also keeps a snapshot marker behind every earlier transfer on its link.

## A reply appeared before its question

The [causal-order test](tests/test_part3_causal.py) cut the A–C link. B received A’s question and sent a reply. C displayed the reply immediately because the two messages came through different queues. The test failed while the link was still down.

The [fix](https://github.com/DaKlIgNat/cdc-lab2/commit/81a76bf11c4954183aab5183d599f034e76fc21f) sends the number of messages already visible from each sender. C waits until its own log covers those counts. Only then does it update both clocks and display the reply. After the link recovered, the test observed the question first.
