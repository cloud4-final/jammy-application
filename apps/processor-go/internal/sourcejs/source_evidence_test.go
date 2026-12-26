package sourcejs

import (
	"testing"

	pb "github.com/cloud4-final/jammy-application/libs/go/pb/jammyv1"
)

func TestSourceEventsEvidence(t *testing.T) {
	first := &pb.Event{EventId: "a", Payload: []byte("power")}
	second := &pb.Event{EventId: "id-2", Payload: []byte("load")}
	const expected = "44dc243c72ac74b464fdd6825fae0c2677c9b65d8da7d64a9c163e866a43dc53"
	if sourceEventsSHA256([]*pb.Event{first, second}) != expected || sourceEventsSHA256([]*pb.Event{second, first}) != expected {
		t.Fatal("the evidence must match archive order-independent hashing")
	}
	if sourceEventsSHA256([]*pb.Event{first}) == expected || sourceEventsSHA256([]*pb.Event{first, second, second}) == expected {
		t.Fatal("the evidence must cover each original event")
	}
	second.Payload[0] = 'L'
	if sourceEventsSHA256([]*pb.Event{first, second}) == expected || sourceEventsSHA256(nil) != "" {
		t.Fatal("changed payloads must change the evidence, and empty inputs have no evidence")
	}
}
