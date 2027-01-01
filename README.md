# Aaro

A distributed job scheduler in Go. If a machine dies, its job moves to another one.

Named after _àáró_, the Yoruba tradition of farmers taking turns to work on each other's farms.

**Status:** early development. One coordinator and any number of workers run today. Running three coordinators that agree through Raft, and saving jobs to disk, are planned but not built yet.

## What works now

- Submit a command as a job, then look up its state, exit code and output.
- Submitting the same `request_id` again returns the existing job instead of creating a second one.
- Each job has a timeout, 60 seconds by default.
- A job that fails or times out is tried again, up to 3 attempts in total.
- A worker holds a job on a 15 second lease and renews it with a heartbeat every 5 seconds.
- If a worker goes silent, its lease ends and the job goes back to the queue for another worker.
- A worker that loses its job stops the command, and a late result from an old attempt is refused.

## Run it

You need the Go version in `go.mod`, or newer.

Start the coordinator. It listens on `localhost:8080`:

```sh
go run ./cmd/coordinator
```

Start one or more workers, each in its own terminal and with its own ID:

```sh
go run ./cmd/worker -id w1
```

Submit a job:

```sh
curl -X POST localhost:8080/jobs \
  -d '{"request_id": "hello-1", "command": "echo", "args": ["hello"], "timeout_seconds": 30}'
```

```json
{"id":1}
```

Look it up:

```sh
curl localhost:8080/jobs/1
```

```json
{"id":1,"state":"succeeded","attempt":1,"exit_code":0,"output":"hello\n"}
```

A job is `pending`, `running`, `succeeded` or `failed`.

## Endpoints

| Endpoint | Used by | What it does |
| --- | --- | --- |
| `POST /jobs` | client | submit a job |
| `GET /jobs/{id}` | client | look up a job |
| `POST /work` | worker | ask for a job |
| `POST /jobs/{id}/heartbeat` | worker | renew the lease on a job |
| `POST /jobs/{id}/result` | worker | report how a job ended |
| `GET /health` | anyone | check that the coordinator is up |

The `postman` folder has a request for each of them.

## Limits

- **Jobs are only in memory.** Stopping the coordinator loses all of them.
- **A command can run more than once.** A worker may do part of the work before it loses its job, so jobs should be safe to repeat.
- **There is no login, and workers run any command they are given.** Keep it on your own machine.

## Layout

| Folder | What's in it |
| --- | --- |
| `job` | the rules for how a job changes state |
| `api` | the messages between the coordinator and the workers |
| `cmd/coordinator` | the HTTP server, the leases and the queue |
| `cmd/worker` | the program that runs the commands |

## Tests

```sh
go test -race ./...
```
