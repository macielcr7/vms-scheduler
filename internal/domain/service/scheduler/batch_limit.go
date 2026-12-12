package scheduler

// NormalizeBatchLimit bounds the number of candidates read in one scheduler page.
func NormalizeBatchLimit(limit uint32) uint32 {
	if limit == 0 {
		return 100
	}
	return min(limit, 1000)
}
