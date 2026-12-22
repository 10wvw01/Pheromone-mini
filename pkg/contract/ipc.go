package contract

func (x DispatchResult) ValidAck() bool {
	if x.Rev == 0 {
		return false
	}
	switch x.State {
	case "REJECTED":
		return !x.Accepted
	case "QUEUED", "PREPARING", "RUNNING", "SUCCEEDED", "FAILED":
		return x.Accepted
	}
	return false
}
