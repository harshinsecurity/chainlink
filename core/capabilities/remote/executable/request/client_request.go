package request

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	ragep2ptypes "github.com/smartcontractkit/libocr/ragep2p/types"

	"github.com/smartcontractkit/chainlink-common/pkg/beholder"
	commoncap "github.com/smartcontractkit/chainlink-common/pkg/capabilities"
	"github.com/smartcontractkit/chainlink-common/pkg/capabilities/pb"
	aptoscap "github.com/smartcontractkit/chainlink-common/pkg/capabilities/v2/chain-capabilities/aptos"
	"github.com/smartcontractkit/chainlink-common/pkg/logger"
	"github.com/smartcontractkit/chainlink-protos/workflows/go/events"

	"github.com/smartcontractkit/chainlink/v2/core/capabilities/remote"
	"github.com/smartcontractkit/chainlink/v2/core/capabilities/remote/types"
	"github.com/smartcontractkit/chainlink/v2/core/capabilities/transmission"
	"github.com/smartcontractkit/chainlink/v2/core/capabilities/validation"
	p2ptypes "github.com/smartcontractkit/chainlink/v2/core/services/p2p/types"
)

type clientResponse struct {
	Result []byte
	Err    error
}

type ClientRequest struct {
	id                string
	cancelFn          context.CancelFunc
	responseCh        chan clientResponse
	createdAt         time.Time
	responseIDCount   map[[32]byte]int
	meteringResponses map[[32]byte][]commoncap.MeteringNodeDetail
	errorCount        map[string]int
	totalErrorCount   int
	responseReceived  map[p2ptypes.PeerID]bool
	lggr              logger.Logger

	requiredIdenticalResponses int
	remoteNodeCount            int
	failedHashQuorumResponses  int
	capabilityID               string
	capabilityMethod           string

	requestTimeout time.Duration

	aptosFailedHashCount    map[string]int
	aptosFailedHashPayload  map[string][]byte
	aptosFailedHashMetering map[string][]commoncap.MeteringNodeDetail
	aptosFailedTotal        int
	aptosWriteSuccessSeen   bool

	respSent bool
	mux      sync.Mutex
	wg       *sync.WaitGroup
}

// TransmissionConfig has to be set only for V2 capabilities. V1 capabilities read transmission schedule from every request.
func NewClientExecuteRequest(ctx context.Context, lggr logger.Logger, req commoncap.CapabilityRequest,
	remoteCapabilityInfo commoncap.CapabilityInfo, localDonInfo commoncap.DON, dispatcher types.Dispatcher,
	requestTimeout time.Duration, transmissionConfig *transmission.TransmissionConfig, capMethodName string,
) (*ClientRequest, error) {
	rawRequest, err := proto.MarshalOptions{Deterministic: true}.Marshal(pb.CapabilityRequestToProto(req))
	if err != nil {
		return nil, fmt.Errorf("failed to marshal capability request: %w", err)
	}

	workflowExecutionID := req.Metadata.WorkflowExecutionID
	if err = validation.ValidateWorkflowOrExecutionID(workflowExecutionID); err != nil {
		return nil, fmt.Errorf("workflow execution ID is invalid: %w", err)
	}

	// the requestID must be delineated by the workflow execution ID and the reference ID
	// to ensure that it supports parallel step execution
	requestID := types.MethodExecute + ":" + workflowExecutionID + ":" + req.Metadata.ReferenceID

	var tc transmission.TransmissionConfig
	if transmissionConfig != nil { // global setting used by V2 Capabilities
		tc = *transmissionConfig
	} else { // per-workflow setting used by V1 Capabilities
		tc, err = transmission.ExtractTransmissionConfig(req.Config)
		if err != nil {
			return nil, fmt.Errorf("failed to extract transmission config from request: %w", err)
		}
	}

	lggr = logger.With(lggr, "requestId", requestID) // cap ID and method name included in the parent logger
	return newClientRequest(ctx, lggr, requestID, remoteCapabilityInfo, localDonInfo, dispatcher, requestTimeout, tc, types.MethodExecute, rawRequest, workflowExecutionID, req.Metadata.ReferenceID, capMethodName)
}

var defaultDelayMargin = 10 * time.Second

func newClientRequest(ctx context.Context, lggr logger.Logger, requestID string, remoteCapabilityInfo commoncap.CapabilityInfo,
	localDonInfo commoncap.DON, dispatcher types.Dispatcher, requestTimeout time.Duration,
	tc transmission.TransmissionConfig, methodType string, rawRequest []byte, workflowExecutionID string, stepRef string, capMethodName string,
) (*ClientRequest, error) {
	remoteCapabilityDonInfo := remoteCapabilityInfo.DON
	if remoteCapabilityDonInfo == nil {
		return nil, errors.New("remote capability info missing DON")
	}

	peerIDToTransmissionDelay, err := transmission.GetPeerIDToTransmissionDelaysForConfig(remoteCapabilityDonInfo.Members, requestID, tc)
	if err != nil {
		return nil, fmt.Errorf("failed to get peer ID to transmission delay: %w", err)
	}

	// send schedule through beholder for single execution performance tracking
	err = emitTransmissionScheduleEvent(ctx,
		tc.Schedule,
		workflowExecutionID,
		requestID,
		remoteCapabilityInfo.ID,
		stepRef,
		peerIDToTransmissionDelay,
	)
	if err != nil {
		lggr.Errorw("failed to emit transmission schedule event", "error", err)
	}

	responseReceived := make(map[p2ptypes.PeerID]bool)

	maxDelayDuration := time.Duration(0)
	for _, delay := range peerIDToTransmissionDelay {
		if delay > maxDelayDuration {
			maxDelayDuration = delay
		}
	}

	// Add some margin to allow the last peer to respond
	maxDelayDuration += defaultDelayMargin

	// Instantiate a new context based on the parent, but without its deadline.
	// We set a new deadline instead equal to the original timeout OR the full length
	// of the execution schedule plus some margin, whichever is greater

	// We do this to ensure that we will always execute the entire transmission schedule.
	// This ensures that all capability DON nodes will receive a quorum of requests,
	// and will execute all requests they receive from the workflow DON, preventing
	// quorum errors from lagging members of the workflow DON.
	dl, ok := ctx.Deadline()
	originalTimeout := time.Duration(0)
	if ok {
		originalTimeout = time.Until(dl)
	}
	effectiveTimeout := max(originalTimeout, maxDelayDuration)

	// Now let's create a new context based on the adjusted timeout value.
	// By calling WithoutCancel, we ensure that this context can only be cancelled in
	// one of two ways -- 1) by explicitly calling the cancelFn we create below, or 2)
	// after the adjusted timeout expires.
	ctxWithoutCancel := context.WithoutCancel(ctx)
	ctxWithCancel, cancelFn := context.WithTimeout(ctxWithoutCancel, effectiveTimeout)

	lggr.Debugw("sending request to peers", "schedule", peerIDToTransmissionDelay, "originalTimeout", originalTimeout, "effectiveTimeout", effectiveTimeout)

	var wg sync.WaitGroup
	for peerID, delay := range peerIDToTransmissionDelay {
		responseReceived[peerID] = false

		wg.Add(1)
		go func(innerCtx context.Context, peerID ragep2ptypes.PeerID, delay time.Duration) {
			defer wg.Done()
			message := &types.MessageBody{
				CapabilityId:     remoteCapabilityInfo.ID,
				CapabilityDonId:  remoteCapabilityDonInfo.ID,
				CallerDonId:      localDonInfo.ID,
				Method:           methodType,
				Payload:          rawRequest,
				MessageId:        []byte(requestID),
				CapabilityMethod: capMethodName,
			}

			select {
			case <-innerCtx.Done():
				lggr.Debugw("context done, not sending request to peer", "peerID", peerID)
				return
			case <-time.After(delay):
				lggr.Debugw("sending request to peer", "peerID", peerID)
				err := dispatcher.Send(peerID, message)
				if err != nil {
					lggr.Errorw("failed to send message", "peerID", peerID, "error", err)
				}
			}
		}(ctxWithCancel, peerID, delay)
	}

	failedHashQuorumResponses := min(len(remoteCapabilityDonInfo.Members), int(2*remoteCapabilityDonInfo.F+1))
	if failedHashQuorumResponses < 1 {
		failedHashQuorumResponses = 1
	}

	return &ClientRequest{
		id:                         requestID,
		cancelFn:                   cancelFn,
		createdAt:                  time.Now(),
		requestTimeout:             requestTimeout,
		requiredIdenticalResponses: int(remoteCapabilityDonInfo.F + 1),
		remoteNodeCount:            len(remoteCapabilityDonInfo.Members),
		failedHashQuorumResponses:  failedHashQuorumResponses,
		capabilityID:               remoteCapabilityInfo.ID,
		capabilityMethod:           capMethodName,
		responseIDCount:            make(map[[32]byte]int),
		meteringResponses:          make(map[[32]byte][]commoncap.MeteringNodeDetail),
		errorCount:                 make(map[string]int),
		responseReceived:           responseReceived,
		aptosFailedHashCount:       make(map[string]int),
		aptosFailedHashPayload:     make(map[string][]byte),
		aptosFailedHashMetering:    make(map[string][]commoncap.MeteringNodeDetail),
		responseCh:                 make(chan clientResponse, 1),
		wg:                         &wg,
		lggr:                       lggr,
	}, nil
}

func emitTransmissionScheduleEvent(ctx context.Context, scheduleType, workflowExecutionID, transmissionID, capabilityID, stepRef string, peerIDToTransmissionDelay map[p2ptypes.PeerID]time.Duration) error {
	// Create a slice of peer IDs sorted by their delay values
	type peerDelay struct {
		peerID p2ptypes.PeerID
		delay  time.Duration
	}

	peerDelays := make([]peerDelay, 0, len(peerIDToTransmissionDelay))
	for peerID, delay := range peerIDToTransmissionDelay {
		peerDelays = append(peerDelays, peerDelay{peerID, delay})
	}

	// Sort by delay value
	sort.Slice(peerDelays, func(i, j int) bool {
		return peerDelays[i].delay < peerDelays[j].delay
	})

	// Create map with sorted peers and their delays in milliseconds
	peerDelaysMap := make(map[string]int64, len(peerDelays))
	for _, pd := range peerDelays {
		peerDelaysMap[pd.peerID.String()] = pd.delay.Milliseconds()
	}

	msg := &events.TransmissionsScheduledEvent{
		Timestamp:              time.Now().Format(time.RFC3339),
		ScheduleType:           scheduleType,
		WorkflowExecutionID:    workflowExecutionID,
		TransmissionID:         transmissionID,
		CapabilityID:           capabilityID,
		StepRef:                stepRef,
		PeerTransmissionDelays: peerDelaysMap,
	}

	b, err := proto.Marshal(msg)
	if err != nil {
		return fmt.Errorf("failed to marshal TransmissionScheduleEvent: %w", err)
	}

	// emit transmission schedule event to track which nodes are successful when called to emit
	return beholder.GetEmitter().Emit(ctx, b,
		"beholder_data_schema", TransmissionEventSchema, // required
		"beholder_domain", "platform", // required
		"beholder_entity", fmt.Sprintf("%s.%s", TransmissionEventProtoPkg, TransmissionEventEntity)) // required
}

func (c *ClientRequest) ID() string {
	return c.id
}

func (c *ClientRequest) ResponseChan() <-chan clientResponse {
	return c.responseCh
}

func (c *ClientRequest) Expired() bool {
	return time.Since(c.createdAt) > c.requestTimeout
}

func (c *ClientRequest) Cancel(err error) {
	c.cancelFn()
	c.wg.Wait()
	c.mux.Lock()
	defer c.mux.Unlock()
	if !c.respSent {
		payload, ok, buildErr := c.buildDeterministicAptosFailedResponse(true)
		if buildErr != nil {
			c.lggr.Warnw("failed to build deterministic Aptos failed response", "error", buildErr)
		}
		if ok {
			c.sendResponse(clientResponse{Result: payload})
			return
		}
		c.sendResponse(clientResponse{Err: err})
	}
}

func (c *ClientRequest) OnMessage(_ context.Context, msg *types.MessageBody) error {
	c.mux.Lock()
	defer c.mux.Unlock()

	if c.respSent {
		return nil
	}

	if msg.Sender == nil {
		return errors.New("sender missing from message")
	}

	c.lggr.Debugw("OnMessage called for client request")

	sender, err := remote.ToPeerID(msg.Sender)
	if err != nil {
		return fmt.Errorf("failed to convert message sender to PeerID: %w", err)
	}

	received, expected := c.responseReceived[sender]
	if !expected {
		return fmt.Errorf("response from peer %s not expected", sender)
	}

	if received {
		return fmt.Errorf("response from peer %s already received", sender)
	}

	c.responseReceived[sender] = true

	if msg.Error == types.Error_OK {
		// metering reports per node are aggregated into a single array of values. for any single node message, the
		// metering values are extracted from the CapabilityResponse, added to an array, and the CapabilityResponse
		// is marshalled without the metering value to get the hash. each node could have a different metering value
		// which would result in different hashes. removing the metering detail allows for direct comparison of results.
		responseID, metadata, err := c.getMessageHashAndMetadata(msg)
		if err != nil {
			return fmt.Errorf("failed to get message hash: %w", err)
		}

		lggr := logger.With(c.lggr, "responseID", hex.EncodeToString(responseID[:]), "requiredCount", c.requiredIdenticalResponses, "peer", sender)

		nodeReports, exists := c.meteringResponses[responseID]
		if !exists {
			nodeReports = make([]commoncap.MeteringNodeDetail, 0)
		}

		if len(metadata.Metering) == 1 {
			rpt := metadata.Metering[0]
			rpt.Peer2PeerID = sender.String()

			nodeReports = append(nodeReports, rpt)
		} else {
			lggr.Warnw("node metering detail did not contain exactly 1 record", "records", len(metadata.Metering))
		}

		c.responseIDCount[responseID]++
		c.meteringResponses[responseID] = nodeReports

		if len(c.responseIDCount) > 1 {
			lggr.Warnw("received multiple unique responses for the same request", "count for responseID", len(c.responseIDCount))
		}

		if c.responseIDCount[responseID] == c.requiredIdenticalResponses && !c.shouldDeferIdenticalResponse(msg.Payload) {
			payload, err := c.encodePayloadWithMetadata(msg, commoncap.ResponseMetadata{Metering: nodeReports})
			if err != nil {
				return fmt.Errorf("failed to encode payload with metadata: %w", err)
			}

			c.sendResponse(clientResponse{Result: payload})
		}

		if !c.respSent {
			c.recordAptosFailedResponse(msg, metadata)
			payload, ok, buildErr := c.buildDeterministicAptosFailedResponse(c.allResponsesReceived())
			if buildErr != nil {
				return fmt.Errorf("failed to build deterministic Aptos failed response: %w", buildErr)
			}
			if ok {
				c.sendResponse(clientResponse{Result: payload})
			} else if err := c.maybeFinalizeAptosWriteAfterAllResponses(); err != nil {
				return err
			}
		}
	} else {
		c.lggr.Debugw("received error from peer", "error", msg.Error, "errorMsg", msg.ErrorMsg, "peer", sender)
		c.errorCount[msg.ErrorMsg]++
		c.totalErrorCount++

		if len(c.errorCount) > 1 {
			c.lggr.Warn("received multiple different errors for the same request, number of different errors received: %d", len(c.errorCount))
		}

		if c.isAptosWriteReportRequest() {
			if err := c.maybeFinalizeAptosWriteAfterAllResponses(); err != nil {
				return err
			}
			return nil
		}

		if c.errorCount[msg.ErrorMsg] == c.requiredIdenticalResponses {
			c.sendResponse(clientResponse{Err: fmt.Errorf("%s : %s", msg.Error, msg.ErrorMsg)})
		} else if c.totalErrorCount == c.remoteNodeCount-c.requiredIdenticalResponses+1 {
			c.sendResponse(clientResponse{Err: fmt.Errorf("received %d errors, last error %s : %s", c.totalErrorCount, msg.Error, msg.ErrorMsg)})
		}
	}
	return nil
}

func (c *ClientRequest) sendResponse(response clientResponse) {
	c.responseCh <- response
	close(c.responseCh)
	c.respSent = true
	if response.Err != nil {
		c.lggr.Warnw("received error response", "error", remote.SanitizeLogString(response.Err.Error()))
		return
	}
	c.lggr.Debugw("received OK response")
}

func (c *ClientRequest) getMessageHashAndMetadata(msg *types.MessageBody) ([32]byte, commoncap.ResponseMetadata, error) {
	var metadata commoncap.ResponseMetadata

	resp, err := pb.UnmarshalCapabilityResponse(msg.Payload)
	if err != nil {
		return [32]byte{}, metadata, err
	}

	metadata = resp.Metadata
	resp.Metadata = commoncap.ResponseMetadata{}

	payload, err := pb.MarshalCapabilityResponse(resp)
	if err != nil {
		return [32]byte{}, metadata, err
	}

	return sha256.Sum256(payload), metadata, nil
}

func (c *ClientRequest) encodePayloadWithMetadata(msg *types.MessageBody, metadata commoncap.ResponseMetadata) ([]byte, error) {
	resp, err := pb.UnmarshalCapabilityResponse(msg.Payload)
	if err != nil {
		return nil, err
	}

	resp.Metadata = metadata

	return pb.MarshalCapabilityResponse(resp)
}

func (c *ClientRequest) isAptosWriteReportRequest() bool {
	if c.capabilityMethod != "WriteReport" {
		return false
	}

	return strings.HasPrefix(c.capabilityID, "aptos:")
}

func (c *ClientRequest) shouldDeferIdenticalResponse(payload []byte) bool {
	if !c.isAptosWriteReportRequest() {
		return false
	}

	reply, ok := decodeAptosWriteReportReply(payload)
	if !ok {
		return false
	}

	return reply.GetTxStatus() == aptoscap.TxStatus_TX_STATUS_FAILED
}

func (c *ClientRequest) allResponsesReceived() bool {
	if len(c.responseReceived) == 0 {
		return false
	}

	for _, received := range c.responseReceived {
		if !received {
			return false
		}
	}

	return true
}

func (c *ClientRequest) recordAptosFailedResponse(msg *types.MessageBody, metadata commoncap.ResponseMetadata) {
	if !c.isAptosWriteReportRequest() {
		return
	}

	reply, ok := decodeAptosWriteReportReply(msg.Payload)
	if !ok {
		return
	}
	if reply.GetTxStatus() == aptoscap.TxStatus_TX_STATUS_SUCCESS {
		c.aptosWriteSuccessSeen = true
		return
	}
	if reply.GetTxStatus() != aptoscap.TxStatus_TX_STATUS_FAILED || len(reply.GetTxHash()) == 0 {
		return
	}

	normalizedHash, ok := normalizeAptosTxHash(reply.GetTxHash())
	if !ok {
		return
	}

	c.aptosFailedHashCount[normalizedHash]++
	c.aptosFailedTotal++

	if _, exists := c.aptosFailedHashPayload[normalizedHash]; !exists {
		c.aptosFailedHashPayload[normalizedHash] = append([]byte(nil), msg.Payload...)
	}

	if len(metadata.Metering) > 0 {
		c.aptosFailedHashMetering[normalizedHash] = append(c.aptosFailedHashMetering[normalizedHash], metadata.Metering...)
	}
}

func (c *ClientRequest) buildDeterministicAptosFailedResponse(allowNoQuorum bool) ([]byte, bool, error) {
	if !c.isAptosWriteReportRequest() {
		return nil, false, nil
	}
	if c.aptosWriteSuccessSeen {
		return nil, false, nil
	}

	if len(c.aptosFailedHashCount) == 0 {
		return nil, false, nil
	}
	if !allowNoQuorum && c.aptosFailedTotal < c.failedHashQuorumResponses {
		return nil, false, nil
	}

	selectedHash := ""
	for hash := range c.aptosFailedHashPayload {
		if selectedHash == "" || hash < selectedHash {
			selectedHash = hash
		}
	}

	if selectedHash == "" {
		return nil, false, nil
	}

	selectedPayload, ok := c.aptosFailedHashPayload[selectedHash]
	if !ok || len(selectedPayload) == 0 {
		return nil, false, nil
	}

	nodeReports := c.aptosFailedHashMetering[selectedHash]
	metadata := commoncap.ResponseMetadata{
		Metering: append([]commoncap.MeteringNodeDetail(nil), nodeReports...),
	}

	payload, err := buildAptosFailedWriteReportPayload(selectedPayload, selectedHash, metadata)
	if err != nil {
		return nil, false, err
	}

	return payload, true, nil
}

func decodeAptosWriteReportReply(payload []byte) (*aptoscap.WriteReportReply, bool) {
	resp, err := pb.UnmarshalCapabilityResponse(payload)
	if err != nil {
		return nil, false
	}

	reply := &aptoscap.WriteReportReply{}
	if _, err := commoncap.UnwrapResponse(resp, reply); err != nil {
		return nil, false
	}

	return reply, true
}

func buildAptosFailedWriteReportPayload(payload []byte, normalizedHash string, metadata commoncap.ResponseMetadata) ([]byte, error) {
	resp, err := pb.UnmarshalCapabilityResponse(payload)
	if err != nil {
		return nil, err
	}

	reply := &aptoscap.WriteReportReply{}
	migrated, err := commoncap.UnwrapResponse(resp, reply)
	if err != nil {
		return nil, err
	}

	reply.TxStatus = aptoscap.TxStatus_TX_STATUS_FAILED
	reply.TxHash = []byte("0x" + normalizedHash)

	if err := commoncap.SetResponse(&resp, migrated, reply); err != nil {
		return nil, err
	}

	resp.Metadata = metadata
	return pb.MarshalCapabilityResponse(resp)
}

func normalizeAptosTxHash(raw []byte) (string, bool) {
	if len(raw) == 32 {
		return hex.EncodeToString(raw), true
	}

	s := strings.TrimSpace(strings.ToLower(string(raw)))
	s = strings.TrimPrefix(s, "0x")
	if len(s) != 64 {
		return "", false
	}

	if _, err := hex.DecodeString(s); err != nil {
		return "", false
	}

	return s, true
}

func (c *ClientRequest) maybeFinalizeAptosWriteAfterAllResponses() error {
	if !c.isAptosWriteReportRequest() || c.respSent || !c.allResponsesReceived() {
		return nil
	}

	payload, ok, buildErr := c.buildDeterministicAptosFailedResponse(true)
	if buildErr != nil {
		return fmt.Errorf("failed to build deterministic Aptos failed response: %w", buildErr)
	}
	if ok {
		c.sendResponse(clientResponse{Result: payload})
		return nil
	}

	c.sendResponse(clientResponse{
		Err: fmt.Errorf(
			"received all Aptos write responses without deterministic failed hash (okResponses=%d errorResponses=%d failedHashResponses=%d)",
			len(c.responseIDCount),
			c.totalErrorCount,
			c.aptosFailedTotal,
		),
	})
	return nil
}
