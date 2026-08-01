package engine

import "github.com/Elia-Youssef/berth-demo/internal/core"

// Metadata carries process-local scenario annotations that never enter core state or journal data.
type Metadata struct {
	Beat string
	Note string
}

// Submission binds an ingress sequence to one immutable core command and optional metadata.
type Submission struct {
	Seq  uint64
	Cmd  core.Command
	Meta Metadata
}
