//go:build !ownedbatchdiag

package buf

func trackOwnedBatchRead(*Buffer, int, int) {}
func trackOwnedBatchRelease(*Buffer)        {}
func PrintOwnedBatchDiagnostics()           {}
