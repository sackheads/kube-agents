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
	"fmt"
	"reflect"
	"strings"
	"testing"
)

// jszStreams is a server's /jsz?streams=true&config=true body holding the
// given stream details for account A2A.
func jszStreams(details ...string) string {
	return fmt.Sprintf(`{"server_id":"x","streams":%d,"account_details":[{"name":"A2A","id":"A2A","stream_detail":[%s]}]}`,
		len(details), strings.Join(details, ","))
}

// streamDetail is one stream's detail as a server reports it.
func streamDetail(name, retention string, replicas int, leader string, msgs, firstSeq uint64) string {
	return fmt.Sprintf(`{"name":%q,"cluster":{"leader":%q},"config":{"name":%q,"retention":%q,"num_replicas":%d},"state":{"messages":%d,"first_seq":%d,"last_seq":1100}}`,
		name, leader, name, retention, replicas, msgs, firstSeq)
}

func decodeWQ(t *testing.T, pod, body string) a2aBusWorkQueueView {
	t.Helper()
	v, err := decodeA2ABusWorkQueueStreams(pod, strings.NewReader(body))
	if err != nil {
		t.Fatalf("decode %s: %v", pod, err)
	}
	return v
}

// The replicas of a work-queue stream disagree when an older server leads
// and the newer followers keep messages it has deleted: the leader holds
// 750 from seq 351, each follower 800 from seq 301. The check names the
// stream and every server's numbers.
func TestWorkQueueReplicasThatDisagreeAreReported(t *testing.T) {
	views := []a2aBusWorkQueueView{
		decodeWQ(t, "bus-0", jszStreams(streamDetail("TASKS", "workqueue", 3, "bus-1", 800, 301))),
		decodeWQ(t, "bus-1", jszStreams(streamDetail("TASKS", "workqueue", 3, "bus-1", 750, 351))),
		decodeWQ(t, "bus-2", jszStreams(streamDetail("TASKS", "workqueue", 3, "bus-1", 800, 301))),
	}
	got := judgeA2ABusWorkQueueReplicas(views)
	want := a2aBusWorkQueueVerdict{Disagree: []a2aBusWorkQueueStream{{
		Account: "A2A", Stream: "TASKS", Replicas: 3, Leader: "bus-1",
		States: []a2aBusWorkQueueReplica{
			{Pod: "bus-0", Messages: 800, FirstSeq: 301},
			{Pod: "bus-1", Messages: 750, FirstSeq: 351},
			{Pod: "bus-2", Messages: 800, FirstSeq: 301},
		},
	}}}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("verdict\n got %+v\nwant %+v", got, want)
	}
	if got.Agree() {
		t.Error("Agree() is true for replicas that disagree")
	}
}

// Replicas that hold the same messages from the same first sequence agree,
// and so does a stream with one replica.
func TestWorkQueueReplicasThatAgreeAreNotReported(t *testing.T) {
	views := []a2aBusWorkQueueView{
		decodeWQ(t, "bus-0", jszStreams(streamDetail("TASKS", "workqueue", 3, "bus-0", 750, 351), streamDetail("SOLO", "workqueue", 1, "bus-0", 4, 9))),
		decodeWQ(t, "bus-1", jszStreams(streamDetail("TASKS", "workqueue", 3, "bus-0", 750, 351))),
		decodeWQ(t, "bus-2", jszStreams(streamDetail("TASKS", "workqueue", 3, "bus-0", 750, 351))),
	}
	got := judgeA2ABusWorkQueueReplicas(views)
	if !got.Agree() || len(got.Disagree) != 0 || len(got.Incomplete) != 0 {
		t.Errorf("verdict %+v, want agreement", got)
	}
}

// The count and the first sequence are each checked: replicas that differ
// in one only still disagree.
func TestOneDifferingFieldIsADisagreement(t *testing.T) {
	for name, other := range map[string][2]uint64{"messages": {749, 351}, "first seq": {750, 352}} {
		t.Run(name, func(t *testing.T) {
			views := []a2aBusWorkQueueView{
				decodeWQ(t, "bus-0", jszStreams(streamDetail("TASKS", "workqueue", 2, "bus-0", 750, 351))),
				decodeWQ(t, "bus-1", jszStreams(streamDetail("TASKS", "workqueue", 2, "bus-0", other[0], other[1]))),
			}
			if got := judgeA2ABusWorkQueueReplicas(views); len(got.Disagree) != 1 {
				t.Errorf("verdict %+v, want TASKS disagreeing", got)
			}
		})
	}
}

// Only work-queue streams are judged: replicas of a limits or interest
// stream that differ are not this check's concern.
func TestOnlyWorkQueueStreamsAreJudged(t *testing.T) {
	views := []a2aBusWorkQueueView{
		decodeWQ(t, "bus-0", jszStreams(streamDetail("KV_x", "limits", 2, "bus-0", 10, 1), streamDetail("EV", "interest", 2, "bus-0", 3, 1))),
		decodeWQ(t, "bus-1", jszStreams(streamDetail("KV_x", "limits", 2, "bus-0", 12, 1), streamDetail("EV", "interest", 2, "bus-0", 5, 2))),
	}
	if got := judgeA2ABusWorkQueueReplicas(views); !got.Agree() {
		t.Errorf("verdict %+v for non-work-queue streams, want agreement", got)
	}
}

// A work-queue stream seen on fewer servers than its replica count can't be
// called in agreement: it is incomplete, with the servers that did report
// it, whatever their numbers.
func TestAStreamSeenOnFewerServersThanItsReplicasIsIncomplete(t *testing.T) {
	views := []a2aBusWorkQueueView{
		decodeWQ(t, "bus-0", jszStreams(streamDetail("TASKS", "workqueue", 3, "bus-0", 750, 351))),
		decodeWQ(t, "bus-1", jszStreams(streamDetail("TASKS", "workqueue", 3, "bus-0", 750, 351))),
		decodeWQ(t, "bus-2", jszStreams()),
	}
	got := judgeA2ABusWorkQueueReplicas(views)
	if got.Agree() || len(got.Incomplete) != 1 || got.Incomplete[0].Stream != "TASKS" || len(got.Incomplete[0].States) != 2 {
		t.Errorf("verdict %+v, want TASKS incomplete with two states", got)
	}
}

// The same stream name in two accounts is two streams.
func TestStreamsAreKeyedByAccount(t *testing.T) {
	body := func(msgsA, msgsB uint64) string {
		return fmt.Sprintf(`{"account_details":[{"name":"A","stream_detail":[%s]},{"name":"B","stream_detail":[%s]}]}`,
			streamDetail("TASKS", "workqueue", 2, "bus-0", msgsA, 1), streamDetail("TASKS", "workqueue", 2, "bus-0", msgsB, 1))
	}
	views := []a2aBusWorkQueueView{decodeWQ(t, "bus-0", body(5, 7)), decodeWQ(t, "bus-1", body(5, 7))}
	if got := judgeA2ABusWorkQueueReplicas(views); !got.Agree() {
		t.Errorf("verdict %+v, want agreement per account", got)
	}
}

// A stream detail without its config can't be told a work queue or not: the
// read must ask for config=true, and the decode refuses one that didn't.
// A body that isn't JSON is refused too.
func TestABodyTheCheckCantJudgeIsAnError(t *testing.T) {
	for name, body := range map[string]string{
		"no config": `{"account_details":[{"name":"A2A","stream_detail":[{"name":"TASKS","state":{"messages":1,"first_seq":1}}]}]}`,
		"not json":  `<html>`,
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := decodeA2ABusWorkQueueStreams("bus-0", strings.NewReader(body)); err == nil || !strings.Contains(err.Error(), "bus-0") {
				t.Errorf("err %v, want an error naming bus-0", err)
			}
		})
	}
}

// The verdict's order follows the account and stream names and the pods,
// whatever order the views come in.
func TestTheVerdictOrderIsStable(t *testing.T) {
	a := decodeWQ(t, "bus-1", jszStreams(streamDetail("ZQ", "workqueue", 2, "bus-0", 1, 1), streamDetail("AQ", "workqueue", 2, "bus-0", 1, 1)))
	b := decodeWQ(t, "bus-0", jszStreams(streamDetail("AQ", "workqueue", 2, "bus-0", 2, 1), streamDetail("ZQ", "workqueue", 2, "bus-0", 2, 1)))
	got1 := judgeA2ABusWorkQueueReplicas([]a2aBusWorkQueueView{a, b})
	got2 := judgeA2ABusWorkQueueReplicas([]a2aBusWorkQueueView{b, a})
	if !reflect.DeepEqual(got1, got2) {
		t.Fatalf("verdict depends on view order:\n%+v\n%+v", got1, got2)
	}
	if len(got1.Disagree) != 2 || got1.Disagree[0].Stream != "AQ" || got1.Disagree[0].States[0].Pod != "bus-0" {
		t.Errorf("verdict %+v, want AQ then ZQ, pods in order", got1)
	}
}
