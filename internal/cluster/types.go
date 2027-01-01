package cluster

import (
	"hydromesh/internal/partition"
	"hydromesh/internal/physics"
)

// TransportMode selects how worker nodes are executed and interconnected.
type TransportMode string

const (
	TransportSimulated TransportMode = "sim" // In-process goroutine nodes over a configurable virtual network
	TransportTCP       TransportMode = "tcp" // Real OS worker processes communicating over binary TCP sockets
)

// NetConfig controls simulated network conditions and heterogeneous compute behavior.
type NetConfig struct {
	LatencyMs       float64 `json:"latencyMs"`       // One-way base network latency per halo message (ms)
	JitterMs        float64 `json:"jitterMs"`        // +/- random jitter added to latency (ms)
	BandwidthMBps   float64 `json:"bandwidthMBps"`   // Link bandwidth cap in MB/s (0 = unlimited)
	StragglerNode   int     `json:"stragglerNode"`   // Node ID to slow down (-1 = none)
	StragglerFactor float64 `json:"stragglerFactor"` // Compute slowdown multiplier on StragglerNode (>= 1.0)
}

// DefaultNetConfig returns zero-latency, homogeneous cluster defaults.
func DefaultNetConfig() NetConfig {
	return NetConfig{
		LatencyMs:       0,
		JitterMs:        0,
		BandwidthMBps:   0,
		StragglerNode:   -1,
		StragglerFactor: 1.0,
	}
}

// ClusterConfig specifies how to initialize or reconfigure the distributed simulation cluster.
type ClusterConfig struct {
	GridW           int                `json:"gridW"`
	GridH           int                `json:"gridH"`
	NodeCount       int                `json:"nodeCount"`
	Partition       partition.Strategy `json:"partition"`
	Transport       TransportMode      `json:"transport"`
	Preset          physics.PresetName `json:"preset"`
	Precision       physics.Precision  `json:"precision"`   // "f64" (reference) | "f32" (2x lower DRAM & halo BW)
	OverlapHalo     bool               `json:"overlapHalo"` // Overlap interior physics compute with in-flight halo comm
	BatchSize       int                `json:"batchSize"`   // Autonomous steps per coordinator RPC (1 = lockstep)
	Params          physics.Params     `json:"params"`
	Net             NetConfig          `json:"net"`
	ExternalWorkers []string           `json:"externalWorkers,omitempty"` // Optional pre-started host:port TCP workers
	WorkerBinary    string             `json:"-"`                         // Binary path used to spawn local TCP workers
}

// DefaultClusterConfig returns a balanced interactive cluster configuration.
func DefaultClusterConfig() ClusterConfig {
	return ClusterConfig{
		GridW:       256,
		GridH:       256,
		NodeCount:   4,
		Partition:   partition.StrategyGrid2D,
		Transport:   TransportSimulated,
		Preset:      physics.PresetDamBreak,
		Precision:   physics.PrecisionF64,
		OverlapHalo: true,
		BatchSize:   1,
		Params:      physics.DefaultParams(),
		Net:         DefaultNetConfig(),
	}
}

// NodeStepMetrics holds fine-grained timing and workload metrics for a single worker node during one step (or batch).
type NodeStepMetrics struct {
	NodeID        int     `json:"nodeId"`
	ComputeNs     int64   `json:"computeNs"`
	CommNs        int64   `json:"commNs"`
	TotalNs       int64   `json:"totalNs"`
	HaloBytesSent int64   `json:"haloBytesSent"`
	HaloMsgsSent  int     `json:"haloMsgsSent"`
	Cells         int     `json:"cells"`
	Mass          float64 `json:"mass"`
	KineticEnergy float64 `json:"kineticEnergy"`
}

// StepTelemetry aggregates cluster-wide performance metrics normalized to a single timestep.
type StepTelemetry struct {
	Step           uint64            `json:"step"`
	WallNs         int64             `json:"wallNs"`
	AvgComputeNs   int64             `json:"avgComputeNs"`
	MaxComputeNs   int64             `json:"maxComputeNs"`
	AvgCommNs      int64             `json:"avgCommNs"`
	MaxCommNs      int64             `json:"maxCommNs"`
	SyncOverheadNs int64             `json:"syncOverheadNs"`
	TotalHaloBytes int64             `json:"totalHaloBytes"`
	TotalMass      float64           `json:"totalMass"`
	KineticEnergy  float64           `json:"kineticEnergy"`
	CellsPerSec    float64           `json:"cellsPerSec"`
	LoadImbalance  float64           `json:"loadImbalance"` // MaxCompute / AvgCompute (1.0 = perfectly balanced)
	Nodes          []NodeStepMetrics `json:"nodes"`
}
