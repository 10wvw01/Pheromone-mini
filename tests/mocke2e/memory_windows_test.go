package mocke2e

func allocateBatch(size int) ([]byte, error) {
	return make([]byte, size), nil
}

func releaseBatch([]byte) error {
	return nil
}
