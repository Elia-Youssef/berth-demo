// Package journal stores and verifies berth's append-only command history.
//
// Journals are self-contained streams of accepted core commands and their
// outcomes. Recovery re-applies every command and rejects a stream whose
// recorded result diverges from the deterministic core transition.
package journal
