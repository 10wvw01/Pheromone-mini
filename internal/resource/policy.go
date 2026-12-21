package resource

import c "triggerEngine/pkg/contract"

type Policy interface {
	Available(limit, used, committed, pending c.Budget) c.Budget
}
type Default struct{ Reserve c.Budget }

func (d Default) Available(l, u, a, p c.Budget) c.Budget {
	return c.Budget{CPU: max(0, l.CPU-max(u.CPU, d.Reserve.CPU+a.CPU)-p.CPU), Memory: max(0, l.Memory-max(u.Memory, d.Reserve.Memory+a.Memory)-p.Memory), Queue: max(0, l.Queue-u.Queue-p.Queue)}
}
func Add(b *c.Budget, n c.Budget) { b.CPU += n.CPU; b.Memory += n.Memory; b.Queue += n.Queue }
func Standard() Policy            { return Default{Reserve: c.Budget{CPU: 100, Memory: 128 << 20}} }
