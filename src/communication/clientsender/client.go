package clientsender

import (
	"bytes"
	"context"
	"fmt"
	"log"
	"sleepy-hotstuff/src/communication"
	"sleepy-hotstuff/src/config"
	"sleepy-hotstuff/src/consensus"
	"sleepy-hotstuff/src/cryptolib"
	logging "sleepy-hotstuff/src/logging"
	"sleepy-hotstuff/src/message"
	pb "sleepy-hotstuff/src/proto/communication"
	"sleepy-hotstuff/src/utils"
	"sync"
	"time"

	"google.golang.org/grpc"
)

var clientTimer int
var verbose bool
var dialOpt []grpc.DialOption // tls dial option
var connections communication.AddrConnMap
var wg sync.WaitGroup
var id int64
var err error
var pbftClientView int
var pbftClientViewMu sync.Mutex

type requestReply struct {
	nodeID string
	msg    []byte
	result bool
	err    error
}

func BuildConnection(ctx context.Context, nid string, address string) bool {
	p := fmt.Sprintf("[Client Sender] builidng a connection with %v", nid)
	logging.PrintLog(verbose, logging.NormalLog, p)

	conn, err := grpc.DialContext(ctx, address, dialOpt...)
	if err != nil {
		p := fmt.Sprintf("[Client Sender] failed to bulid a connection with %v", err)
		logging.PrintLog(true, logging.ErrorLog, p)
		return false
	}
	c := pb.NewSendClient(conn)

	connections.Insert(address, c)
	return true
}

func SendRequest(rtype pb.MessageType, t1 int64, op []byte, address string) {
	reply := sendRequestToReplica(rtype, op, address)
	logClientReply(reply)
	wg.Done()
}

func sendRequestToReplica(rtype pb.MessageType, op []byte, address string) requestReply {
	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(clientTimer)*time.Millisecond)
	defer cancel()

	nid := config.FetchReplicaID(address)
	reply := requestReply{nodeID: nid}
	//v, err := utils.StringToInt64(nid)

	if config.SplitPorts() {
		address = communication.UpdateAddress(address)
	}

	c, built := connections.Get(address)
	if !built || c == nil {
		suc := BuildConnection(ctx, nid, address)
		if !suc {
			requestErr := fmt.Errorf("could not connect to node %s", nid)
			p := fmt.Sprintf("[Client Sender Error] did not connect to node %s, set it to notlive: %v", nid, requestErr)
			logging.PrintLog(true, logging.ErrorLog, p)
			communication.NotLive(nid)
			clientTimer = clientTimer * 2

			//CatchSendRequestError(v, op, rtype, t1)
			reply.err = requestErr
			return reply
		} else {
			c, _ = connections.Get(address)
		}
	}

	var r *pb.RawMessage
	r, err = c.SendRequest(ctx, &pb.Request{Type: rtype, Request: op, Version: requestProtocolVersion()})

	if err != nil {
		p := fmt.Sprintf("[Client Sender Error] could not get reply from node %s, %v", nid, err)
		logging.PrintLog(true, logging.ErrorLog, p)
		//CatchSendRequestError(v, op, rtype, t1)
		connections.Insert(address, nil)
		reply.err = err
		return reply
	}

	reply.msg = r.GetMsg()
	reply.result = r.GetResult()
	return reply
}

func logClientReply(reply requestReply) {
	if reply.err != nil {
		return
	}
	if parsed, _, err := message.DeserializeSignedClientReply(reply.msg); err == nil && parsed.Protocol != "" {
		log.Printf("Got a %s reply from replica %s: %s", parsed.Protocol, reply.nodeID, parsed.Status)
		return
	}
	if parsed, err := message.DeserializeClientReply(reply.msg); err == nil && parsed.Protocol != "" {
		log.Printf("Got a %s reply from replica %s: %s", parsed.Protocol, reply.nodeID, parsed.Status)
		return
	}
	log.Printf("Got a reply %s", string(reply.msg))
}

func requestProtocolVersion() string {
	return fmt.Sprintf("consensus=%d", config.Consensus())
}

func BroadcastRequest(rtype pb.MessageType, op []byte) {
	if consensus.ConsensusType(config.Consensus()) == consensus.PBFT {
		broadcastPBFTRequest(rtype, op)
		return
	}
	broadcastAckRequest(rtype, op)
}

func broadcastAckRequest(rtype pb.MessageType, op []byte) {
	t1 := utils.MakeTimestamp()

	nodes := communication.FetchNodesFromConfig()

	for i := 0; i < len(nodes); i++ {
		nid := nodes[i]
		if communication.IsNotLive(nid) {
			p := fmt.Sprintf("[Client Sender] Replica %s is not live, not sending any message to it", nid)
			logging.PrintLog(verbose, logging.NormalLog, p)
			continue
		}
		wg.Add(1)
		p := fmt.Sprintf("[Client Sender] Send a %v Request to Replica %v", rtype, nid)
		logging.PrintLog(verbose, logging.NormalLog, p)

		go SendRequest(rtype, t1, op, config.FetchAddress(nid))

	}

	wg.Wait()
}

func broadcastPBFTRequest(rtype pb.MessageType, op []byte) {
	nodes := PBFTPrimaryFirstTargets(communication.FetchNodesFromConfig(), currentPBFTClientView())
	required := RequiredClientReplies(config.Consensus(), len(nodes), config.FetchNumOfMal())
	matches := make(map[string]map[int64]bool)

	if len(nodes) == 0 {
		log.Printf("[Client Sender] no replicas configured for the PBFT request")
		return
	}
	if collectPBFTRepliesFromTargets(rtype, op, nodes[:1], required, matches) {
		return
	}
	if !collectPBFTRepliesFromTargets(rtype, op, nodes[1:], required, matches) {
		log.Printf("[Client Sender] PBFT committed reply quorum not reached")
	}
}

func collectPBFTRepliesFromTargets(rtype pb.MessageType, op []byte, nodes []string, required int, matches map[string]map[int64]bool) bool {
	if len(nodes) == 0 {
		return false
	}
	replies := make(chan requestReply, len(nodes))
	sent := 0
	for _, nid := range nodes {
		if communication.IsNotLive(nid) {
			p := fmt.Sprintf("[Client Sender] Replica %s is not live, not sending any message to it", nid)
			logging.PrintLog(verbose, logging.NormalLog, p)
			continue
		}
		p := fmt.Sprintf("[Client Sender] Send a %v Request to Replica %v", rtype, nid)
		logging.PrintLog(verbose, logging.NormalLog, p)
		sent++
		go func(address string) {
			replies <- sendRequestToReplica(rtype, op, address)
		}(config.FetchAddress(nid))
	}
	if sent == 0 {
		return false
	}
	timeout := time.NewTimer(time.Duration(clientTimer) * time.Millisecond)
	defer timeout.Stop()
	for completed := 0; completed < sent; {
		select {
		case reply := <-replies:
			completed++
			logClientReply(reply)
			if reply.err != nil {
				continue
			}
			key, replicaID, ok := PBFTCommittedReplyKeyAndReplica(reply.msg, op)
			if !ok {
				log.Printf("[Client Sender] ignoring non-matching PBFT reply from replica %s", reply.nodeID)
				continue
			}
			if parsed, _, err := message.DeserializeSignedClientReply(reply.msg); err == nil {
				rememberPBFTClientView(parsed.View)
			}
			if matches[key] == nil {
				matches[key] = make(map[int64]bool)
			}
			matches[key][replicaID] = true
			if len(matches[key]) >= required {
				log.Printf("[Client Sender] PBFT committed reply quorum reached: %d/%d", len(matches[key]), required)
				return true
			}
		case <-timeout.C:
			log.Printf("[Client Sender] timed out waiting for PBFT committed replies")
			return false
		}
	}
	return false
}

func PBFTPrimaryFirstTargets(nodes []string, view int) []string {
	if len(nodes) == 0 {
		return nil
	}
	primaryIndex := view % len(nodes)
	if primaryIndex < 0 {
		primaryIndex += len(nodes)
	}
	primary := utils.IntToString(primaryIndex)
	targets := make([]string, 0, len(nodes))
	for _, node := range nodes {
		if node == primary {
			targets = append(targets, node)
			break
		}
	}
	for _, node := range nodes {
		if node != primary {
			targets = append(targets, node)
		}
	}
	return targets
}

func currentPBFTClientView() int {
	pbftClientViewMu.Lock()
	defer pbftClientViewMu.Unlock()
	return pbftClientView
}

func rememberPBFTClientView(view int) {
	pbftClientViewMu.Lock()
	defer pbftClientViewMu.Unlock()
	if view > pbftClientView {
		pbftClientView = view
	}
}

func RequiredClientReplies(consensusID int, numReplicas int, faults int) int {
	if consensus.ConsensusType(consensusID) != consensus.PBFT {
		return 1
	}
	if faults < 0 {
		faults = 0
	}
	needed := faults + 1
	if numReplicas > 0 && needed > numReplicas {
		return numReplicas
	}
	return needed
}

func PBFTCommittedReplyKey(replyBytes []byte, request []byte) (string, bool) {
	key, _, ok := PBFTCommittedReplyKeyAndReplica(replyBytes, request)
	return key, ok
}

func PBFTCommittedReplyKeyAndReplica(replyBytes []byte, request []byte) (string, int64, bool) {
	reply, signed, err := message.DeserializeSignedClientReply(replyBytes)
	if err != nil {
		return "", 0, false
	}
	if !verifyPBFTReplySignature(reply, signed) {
		return "", 0, false
	}
	if reply.Protocol != consensus.PBFTClientReplyProtocol || reply.Status != consensus.PBFTClientReplyCommitted {
		return "", 0, false
	}
	if !bytes.Equal(reply.RequestDigest, consensus.PBFTDigestRequest(request)) {
		return "", 0, false
	}
	return fmt.Sprintf("%s:%x:%s:%s", reply.Protocol, reply.RequestDigest, reply.Status, string(reply.Result)), reply.ReplicaID, true
}

func verifyPBFTReplySignature(reply message.ClientReply, signed message.MessageWithSignature) (ok bool) {
	if reply.ReplicaID < 0 || len(signed.Msg) == 0 || len(signed.Sig) == 0 {
		return false
	}
	defer func() {
		if recover() != nil {
			ok = false
		}
	}()
	return cryptolib.VerifySig(reply.ReplicaID, signed.Msg, signed.Sig)
}

func StartClientSender(cid string, loadkey bool) {

	config.LoadConfig()
	verbose = config.FetchVerbose()

	id, err = utils.StringToInt64(cid)
	if err != nil {
		log.Printf("[Client Sender Error] Client id %v is not valid. Double check the configuration file", id)
		return
	}

	cryptolib.StartCrypto(id, config.CryptoOption())

	communication.StartConnectionManager()

	connections.Init()

	clientTimer = config.FetchClientTimer()

	dialOpt = []grpc.DialOption{
		grpc.WithInsecure(),
		grpc.WithBlock(),
	}

}
