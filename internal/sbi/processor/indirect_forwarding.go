package processor

import (
	"time"

	smf_context "github.com/free5gc/smf/internal/context"
)

// indirectForwardingTime is how long the indirect forwarding tunnel outlives the
// execution of a handover, for the data that the source NG-RAN still forwards.
// TS 23.502 4.9.1.3.3 step 11 asks for the timer and gives no value.
const indirectForwardingTime = 5 * time.Second

// startIndirectForwardingTimer requires SMLock.
func (p *Processor) startIndirectForwardingTimer(smContext *smf_context.SMContext) {
	var timer *time.Timer
	timer = time.AfterFunc(indirectForwardingTime, func() {
		smContext.SMLock.Lock()
		defer smContext.SMLock.Unlock()
		// A stopped timer can already be waiting for SMLock.
		if smContext.IndirectForwardingTimer != timer {
			return
		}
		smContext.IndirectForwardingTimer = nil
		p.removeIndirectForwarding(smContext)
	})
	smContext.IndirectForwardingTimer = timer
}

// removeIndirectForwarding removes the indirect forwarding tunnel at the UPF. If
// the UPF refuses, the session keeps the tunnel: the next handover, or the
// release of the session, removes it.
func (p *Processor) removeIndirectForwarding(smContext *smf_context.SMContext) {
	node := smContext.IndirectForwardingTunnel.FirstDPNode
	pdr := node.GetUpLinkPDR()
	pdr.State = smf_context.RULE_REMOVE
	pdr.FAR.State = smf_context.RULE_REMOVE

	resChan := make(chan SendPfcpResult, 1)
	p.modifyExistingPfcpSession(smContext, &PFCPState{
		upf: node.UPF, pdrList: []*smf_context.PDR{pdr}, farList: []*smf_context.FAR{pdr.FAR},
	}, resChan, "")
	if result := <-resChan; result.Err != nil {
		smContext.Log.Warnf("Remove indirect forwarding tunnel failed: %+v", result.Err)
		return
	}
	smContext.RemoveIndirectForwardingTunnel()
}
