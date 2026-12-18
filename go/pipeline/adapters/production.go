// Package adapters provides production-grade implementations of the pipeline
// ports backed by Redis, Kafka, HTTP services, etc.
//
// Production wires all real adapters together into a complete pipeline runtime.

package adapters

import (
	"errors"
	"net/http"
	"strings"

	"itom/go/pipeline"
)

// Production holds all production adapters for the alert pipeline.
type Production struct {
	Producer       *KafkaProducer
	Store          *RedisStore
	TenantResolver pipeline.TenantResolver
	CIs            *CMDBCIResolver
	Topology       *TopologyService
	Maintenance    *MaintenanceChecker
	Changes        *ChangeLookup
}

// HeaderTenant resolves the tenant from an HTTP header (set by mTLS/SPIFFE proxy).
type HeaderTenant struct {
	Header string
}

func (h HeaderTenant) Resolve(r *http.Request) (string, error) {
	header := h.Header
	if header == "" {
		header = "X-Tenant-ID"
	}
	t := strings.TrimSpace(r.Header.Get(header))
	if t == "" {
		return "", errors.New("missing tenant header")
	}
	return t, nil
}

// compile-time checks
var _ pipeline.Producer = (*KafkaProducer)(nil)
var _ pipeline.DedupStore = (*RedisStore)(nil)
var _ pipeline.TenantResolver = HeaderTenant{}
var _ pipeline.CIResolver = (*CMDBCIResolver)(nil)
var _ pipeline.Topology = (*TopologyService)(nil)
var _ pipeline.MaintenanceChecker = (*MaintenanceChecker)(nil)
var _ pipeline.ChangeLookup = (*ChangeLookup)(nil)
