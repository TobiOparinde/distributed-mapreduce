# Distributed MapReduce

> A fault-tolerant distributed MapReduce implementation in Elixir, using concurrent processes and asynchronous message passing.

![Elixir](https://img.shields.io/badge/Elixir-1.14-4B275F?style=flat-square&logo=elixir&logoColor=white)
![Erlang](https://img.shields.io/badge/Erlang-OTP_25-A90533?style=flat-square&logo=erlang&logoColor=white)

---

## Overview

A great university project that allowed me to experiment with MapReduce and practically implement distributed systems concepts.

---

## Features

- **Sequential and distributed MapReduce**
- **Dynamic task scheduling** — tasks assigned to available workers
- **Crash recovery** — automatic detection and reassignment of failed tasks
- **Straggler detection** — reassignment of slow-running tasks
- **Duplicate completion handling** — preserving the first completed result
- **Configurable workers, reducers and hash functions**

---

## Project Structure

```
├── mrseq.ex     — Sequential MapReduce
├── master.ex    — Task coordination and fault tolerance
├── worker.ex    — Map and reduce task execution
└── README.md
```

---

## Testing

64 successful automated test cases covering small and large datasets, different worker configurations, custom hash functions and empty reducers.

Additional testing covered worker crashes, stragglers and duplicate task executions.

---

*Built using Elixir + Erlang/OTP — exploring distributed systems in practice.*
