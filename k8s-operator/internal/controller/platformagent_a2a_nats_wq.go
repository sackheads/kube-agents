/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package controller

import (
	"cmp"
	"encoding/json"
	"fmt"
	"io"
	"slices"
)

// Whether every replica of each work-queue stream on the bus holds the same
// messages (#8252, part of the cumulative bus upgrade, #8031). From
// nats-server 2.14 only a stream's leader proposes deleting the messages a
// work-queue consumer acked, so while an older server leads during a
// mixed-version roll its newer followers keep messages it has deleted. Their
// replicas still report as current. Each server's own stream state shows it:
// the replicas disagree on the message count and the first sequence. The
// check reads that state from every server's own
// /jsz?streams=true&config=true, which the caller fetches; nothing here reads
// or holds anything.

// a2aBusWorkQueuePolicy is a work-queue stream's retention in a stream
// config's JSON.
const a2aBusWorkQueuePolicy = "workqueue"

// a2aBusWorkQueueView is one server's own state of the work-queue streams it
// holds a replica of.
type a2aBusWorkQueueView struct {
	Pod     string
	Streams []a2aBusWorkQueueServerStream
}

// a2aBusWorkQueueServerStream is one work-queue stream as one server holds
// it.
type a2aBusWorkQueueServerStream struct {
	Account  string
	Stream   string
	Replicas int
	Leader   string
	Messages uint64
	FirstSeq uint64
}

// a2aBusWorkQueueReplica is one server's numbers for a stream.
type a2aBusWorkQueueReplica struct {
	Pod      string
	Messages uint64
	FirstSeq uint64
}

// a2aBusWorkQueueStream is a work-queue stream the verdict names, with every
// server's numbers for it, in pod order. Leader is the leader the first
// server in pod order that names one reports.
type a2aBusWorkQueueStream struct {
	Account  string
	Stream   string
	Replicas int
	Leader   string
	States   []a2aBusWorkQueueReplica
}

// a2aBusWorkQueueVerdict is what the views say about the work-queue streams.
// Disagree lists the streams whose replicas differ in message count or first
// sequence. Incomplete lists those seen on fewer servers than their replica
// count, so not every replica could be compared; a stream in both is listed
// in both. Each list is in account, then stream, order.
//
// The views are a snapshot. A follower still applying the leader's last
// entries reads as disagreeing, so a caller gating on this reads again
// before it calls a disagreement settled.
type a2aBusWorkQueueVerdict struct {
	Disagree   []a2aBusWorkQueueStream
	Incomplete []a2aBusWorkQueueStream
}

// Agree is whether every replica of every work-queue stream was compared and
// none differ.
func (v a2aBusWorkQueueVerdict) Agree() bool {
	return len(v.Disagree) == 0 && len(v.Incomplete) == 0
}

// decodeA2ABusWorkQueueStreams reads one server's /jsz?streams=true&config=true
// body into its work-queue streams. A stream detail without its config is an
// error rather than a stream skipped: without config=true no stream can be
// told a work queue, and skipping them all would read as agreement.
func decodeA2ABusWorkQueueStreams(pod string, body io.Reader) (a2aBusWorkQueueView, error) {
	var jsz struct {
		Accounts []struct {
			Name    string `json:"name"`
			Streams []struct {
				Name    string `json:"name"`
				Cluster *struct {
					Leader string `json:"leader"`
				} `json:"cluster"`
				Config *struct {
					Retention string `json:"retention"`
					Replicas  int    `json:"num_replicas"`
				} `json:"config"`
				State struct {
					Messages uint64 `json:"messages"`
					FirstSeq uint64 `json:"first_seq"`
				} `json:"state"`
			} `json:"stream_detail"`
		} `json:"account_details"`
	}
	view := a2aBusWorkQueueView{Pod: pod}
	if err := json.NewDecoder(body).Decode(&jsz); err != nil {
		return view, fmt.Errorf("decoding %s's /jsz streams: %w", pod, err)
	}
	for _, acct := range jsz.Accounts {
		for _, s := range acct.Streams {
			if s.Config == nil {
				return view, fmt.Errorf("%s's /jsz lists stream %s in account %s without its config (read with config=true)", pod, s.Name, acct.Name)
			}
			if s.Config.Retention != a2aBusWorkQueuePolicy {
				continue
			}
			st := a2aBusWorkQueueServerStream{Account: acct.Name, Stream: s.Name, Replicas: max(s.Config.Replicas, 1),
				Messages: s.State.Messages, FirstSeq: s.State.FirstSeq}
			if s.Cluster != nil {
				st.Leader = s.Cluster.Leader
			}
			view.Streams = append(view.Streams, st)
		}
	}
	return view, nil
}

// judgeA2ABusWorkQueueReplicas compares, for each work-queue stream any view
// holds, every server's message count and first sequence. The result doesn't
// depend on the order of the views.
func judgeA2ABusWorkQueueReplicas(views []a2aBusWorkQueueView) a2aBusWorkQueueVerdict {
	type key struct{ account, stream string }
	byStream := map[key]*a2aBusWorkQueueStream{}
	sorted := slices.SortedFunc(slices.Values(views), func(a, b a2aBusWorkQueueView) int { return cmp.Compare(a.Pod, b.Pod) })
	for _, v := range sorted {
		for _, s := range v.Streams {
			k := key{s.Account, s.Stream}
			st := byStream[k]
			if st == nil {
				st = &a2aBusWorkQueueStream{Account: s.Account, Stream: s.Stream}
				byStream[k] = st
			}
			st.Replicas = max(st.Replicas, s.Replicas)
			if st.Leader == "" {
				st.Leader = s.Leader
			}
			st.States = append(st.States, a2aBusWorkQueueReplica{Pod: v.Pod, Messages: s.Messages, FirstSeq: s.FirstSeq})
		}
	}
	var verdict a2aBusWorkQueueVerdict
	keys := slices.SortedFunc(func(yield func(key) bool) {
		for k := range byStream {
			if !yield(k) {
				return
			}
		}
	}, func(a, b key) int { return cmp.Or(cmp.Compare(a.account, b.account), cmp.Compare(a.stream, b.stream)) })
	for _, k := range keys {
		st := byStream[k]
		first := st.States[0]
		for _, r := range st.States[1:] {
			if r.Messages != first.Messages || r.FirstSeq != first.FirstSeq {
				verdict.Disagree = append(verdict.Disagree, *st)
				break
			}
		}
		if len(st.States) < st.Replicas {
			verdict.Incomplete = append(verdict.Incomplete, *st)
		}
	}
	return verdict
}
