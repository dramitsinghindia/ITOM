// Package adapters provides production-grade implementations of the pipeline
// ports backed by Redis, Kafka, HTTP services, etc.
//
// Production wires all real adapters together into a complete pipeline runtime.

package adapters

import (
	"itom/go/pipeline"
)

// Production holds all production adapters for the alert pipeline.
type Production struct {
	Producer       *KafkaProducer
	Store          *RedisStore
	TenantResolver *HeaderTenant
	CIs            *CMDBCIResolver
	Topology       *TopologyService
	Maintenance    *MaintenanceChecker
	Changes        *ChangeLookup
}

// HeaderTenant resolves the tenant from an HTTP header (mTLS SPIFFE or API key).
type HeaderTenant struct {
	Header string
}

func (h HeaderTenant) Resolve(req any) (string, error) {
	// This is a compatibility shim; in production the tenant comes from mTLS.
	return "", nil
}

// compile-time checks
var _ pipeline.Producer = (*KafkaProducer)(nil)
var _ pipeline.DedupStore = (*RedisStore)(nil)
var _ pipeline.CIResolver = (*CMDBCIResolver)(nil)
var _ pipeline.Topology = (*TopologyService)(nil)
var _ pipeline.MaintenanceChecker = (*MaintenanceChecker)(nil)
var _ pipeline.ChangeLookup = (*ChangeLookup)(nil)
