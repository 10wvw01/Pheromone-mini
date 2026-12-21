package taskqueue

import "context"

type Queue chan string

func (q Queue) Offer(id string) bool {
	select {
	case q <- id:
		return true
	default:
		return false
	}
}
func (q Queue) Take(ctx context.Context) (string, bool) {
	select {
	case id, ok := <-q:
		return id, ok
	case <-ctx.Done():
		return "", false
	}
}
