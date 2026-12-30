// A local codec fixture, not an assignment authority. Only synthetic
// requests from the encrypted SDK tests reach this process.
package main

import (
	"io"
	"os"

	p "github.com/tinklehq/tinkle-proto/tinkle/v1"
	"google.golang.org/protobuf/proto"
)

func main() {
	data, err := io.ReadAll(io.LimitReader(os.Stdin, 4097))
	var request p.ApplyBoostsRequest
	if err != nil || len(data) > 4096 || len(os.Args) != 2 || proto.Unmarshal(data, &request) != nil ||
		request.RequestId == "" || request.ExpectedRevision == 0 ||
		(request.GetTarget() == nil && request.GetRelease() == nil) {
		os.Exit(2)
	}
	var reply p.ApplyBoostsResponse
	switch os.Args[1] {
	case "reject":
		reply.StaleFirstExecution = &p.ApplyBoostsStaleFirstExecution{
			RequestId: request.RequestId, ExpectedRevision: request.ExpectedRevision,
		}
	case "accept":
		reply.AcceptedRevision = request.ExpectedRevision + 1
		if reply.AcceptedRevision == 0 {
			os.Exit(2)
		}
		reply.MyBoosts = &p.MyBoosts{
			Revision: reply.AcceptedRevision,
			Slot:     &p.BoostSlot{Target: request.GetTarget(), ExpiresAt: 4102444800},
		}
	default:
		os.Exit(2)
	}
	wire, err := proto.Marshal(&reply)
	if err != nil {
		os.Exit(1)
	}
	if _, err := os.Stdout.Write(wire); err != nil {
		os.Exit(1)
	}
}
