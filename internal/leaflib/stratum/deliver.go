// Copyright and license: see repository LICENSE (MIT).
package stratum

import "context"

// Delivery says why a job is being sent to a session, which decides the
// checks DeliverJob applies.
type Delivery int

const (
	// DeliverRequested answers the miner's own login or getjob. It is
	// always sent.
	DeliverRequested Delivery = iota
	// DeliverRefresh follows a stale-job submit rejection. It is skipped
	// when the session already holds the current job.
	DeliverRefresh
	// DeliverTemplateChange is a server-initiated push for a template
	// that changed at the same height. It is skipped inside the
	// session's minimum unsolicited-push interval and when the session
	// already holds the job.
	DeliverTemplateChange
	// DeliverNewHeight is a server-initiated push for a new chain
	// height. A job at the old height is wrong rather than redundant,
	// so the push interval does not apply; a duplicate is still
	// skipped.
	DeliverNewHeight
)

// DeliverJob is the one path by which a job at the session's current
// difficulty reaches the miner. Under PushMu it applies the push-interval
// check, asks the mode for the job, drops a duplicate, sends, and records
// an unsolicited push — in that order, for every mode.
//
// Holding PushMu across the whole sequence is what keeps deliveries in
// order: a request that fetched its job outside the lock could be
// overtaken by a template-change push and then send the older job after
// the newer one.
//
// send writes the job; nil means PushJob. Login passes its own, to send
// the job inside the login reply. sent reports whether a job went out. A
// non-nil err is the mode's failure to produce a job; nothing was sent.
func (s *SessionCore[J]) DeliverJob(ctx context.Context, kind Delivery, send func(J)) (sent bool, err error) {
	s.PushMu.Lock()
	defer s.PushMu.Unlock()

	// Checked before the fetch so a session inside its window costs no
	// template work.
	if kind == DeliverTemplateChange && !s.UnsolicitedPushAllowed() {
		return false, nil
	}

	job, err := s.hooks.JobFor(ctx, s.CurrentDifficulty.Load())
	if err != nil {
		return false, err
	}
	if kind != DeliverRequested && s.AlreadyDelivered(job) {
		return false, nil
	}

	if send == nil {
		send = s.PushJob
	}
	send(job)

	// Only a push that went out uses up the session's window.
	if kind == DeliverTemplateChange || kind == DeliverNewHeight {
		s.RecordUnsolicitedPush()
	}
	return true, nil
}

// RepushKind is the Delivery for a server-initiated push.
func RepushKind(isHeightIncrease bool) Delivery {
	if isHeightIncrease {
		return DeliverNewHeight
	}
	return DeliverTemplateChange
}
