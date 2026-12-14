# Flotilla design notes

Plain-language reasons for the main decisions. Each entry is updated in the same commit as the change it explains.

## Simulated network (`labnet/`)

Raft bugs show up when messages are lost, late or out of order, and they are hard to reproduce on a real network. Tests therefore run every node in one process and route RPCs through `labnet`, which can drop, delay and cut off traffic on purpose.

**Calls, not raw messages.** A `Call(from, to, method, args)` blocks until the reply arrives or the call is lost, much like a real RPC with a timeout. Raft is written in terms of RPCs, so this keeps the Raft code the same whether it runs on `labnet` or, later, on gRPC.

**Deterministic faults without a global clock.** A single seeded random generator would hand out numbers in whatever order goroutines happen to reach it, so two runs with the same seed could inject different faults. Instead, each decision is a hash of the seed, the link (sender, receiver) and how many messages that link has already carried. Replaying the same calls on a link gives the same drops and delays no matter what other links are doing. Timing between goroutines is still real, so the seed fixes the faults, not the whole schedule.

**Reordering comes from delay.** Each delivered message gets a random delay up to `MaxDelay`, so concurrent calls finish in a shuffled order. That covers reordering without a separate mechanism.

**Request and reply fail separately.** A lost reply means the handler ran but the caller never heard back. That is the case that makes duplicate detection in the KV service necessary, so the network has to produce it.
