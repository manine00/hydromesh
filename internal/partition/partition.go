package partition

import (
	"fmt"
	"math"

	"hydromesh/internal/physics"
)

// Strategy determines how the 2D global grid is split across N worker nodes.
type Strategy string

const (
	StrategyGrid2D   Strategy = "2d" // Optimal Px x Py Cartesian tiling (minimizes halo perimeter)
	StrategyStrips1D Strategy = "1d" // Horizontal 1 x N row strips (higher halo communication for comparison)
)

// Dir enumerates the 4 cardinal neighbor directions.
type Dir uint8

const (
	DirNorth Dir = 0
	DirSouth Dir = 1
	DirWest  Dir = 2
	DirEast  Dir = 3
)

func (d Dir) Opposite() Dir {
	switch d {
	case DirNorth:
		return DirSouth
	case DirSouth:
		return DirNorth
	case DirWest:
		return DirEast
	case DirEast:
		return DirWest
	default:
		return d
	}
}

func (d Dir) String() string {
	switch d {
	case DirNorth:
		return "N"
	case DirSouth:
		return "S"
	case DirWest:
		return "W"
	case DirEast:
		return "E"
	default:
		return "?"
	}
}

// Rect describes a subdomain's region in global 0-based coordinates.
type Rect struct {
	X0 int `json:"x0"`
	Y0 int `json:"y0"`
	W  int `json:"w"`
	H  int `json:"h"`
}

// Subdomain describes one node's owned region and neighbor topology.
type Subdomain struct {
	ID        int               `json:"id"`
	GridX     int               `json:"gridX"`
	GridY     int               `json:"gridY"`
	Rect      Rect              `json:"rect"`
	Neighbors [4]int            `json:"neighbors"` // Neighbor node IDs indexed by Dir, -1 if global edge
	Edges     physics.EdgeFlags `json:"edges"`
}

// Plan holds the complete domain decomposition of a global W x H grid across N nodes.
type Plan struct {
	GlobalW   int         `json:"globalW"`
	GlobalH   int         `json:"globalH"`
	NodeCount int         `json:"nodeCount"`
	Px        int         `json:"px"`
	Py        int         `json:"py"`
	Strategy  Strategy    `json:"strategy"`
	Domains   []Subdomain `json:"domains"`
}

// Build computes a domain decomposition plan for the requested grid dimensions, node count, and strategy.
func Build(globalW, globalH, nodeCount int, strategy Strategy) (*Plan, error) {
	if globalW < 4 || globalH < 4 {
		return nil, fmt.Errorf("grid too small: %dx%d (minimum 4x4)", globalW, globalH)
	}
	if nodeCount < 1 {
		return nil, fmt.Errorf("nodeCount must be >= 1, got %d", nodeCount)
	}

	px, py := chooseTopology(globalW, globalH, nodeCount, strategy)
	if px > globalW || py > globalH {
		return nil, fmt.Errorf("cannot partition %dx%d grid into %dx%d subdomains (each subdomain needs >=1 cell)", globalW, globalH, px, py)
	}

	xOffsets, xWidths := splitAxis(globalW, px)
	yOffsets, yWidths := splitAxis(globalH, py)

	domains := make([]Subdomain, 0, nodeCount)
	for gy := 0; gy < py; gy++ {
		for gx := 0; gx < px; gx++ {
			id := gy*px + gx
			neighbors := [4]int{-1, -1, -1, -1}
			if gy > 0 {
				neighbors[DirNorth] = (gy-1)*px + gx
			}
			if gy < py-1 {
				neighbors[DirSouth] = (gy+1)*px + gx
			}
			if gx > 0 {
				neighbors[DirWest] = gy*px + (gx - 1)
			}
			if gx < px-1 {
				neighbors[DirEast] = gy*px + (gx + 1)
			}

			domains = append(domains, Subdomain{
				ID:        id,
				GridX:     gx,
				GridY:     gy,
				Rect:      Rect{X0: xOffsets[gx], Y0: yOffsets[gy], W: xWidths[gx], H: yWidths[gy]},
				Neighbors: neighbors,
				Edges: physics.EdgeFlags{
					North: gy == 0,
					South: gy == py-1,
					West:  gx == 0,
					East:  gx == px-1,
				},
			})
		}
	}

	return &Plan{
		GlobalW:   globalW,
		GlobalH:   globalH,
		NodeCount: nodeCount,
		Px:        px,
		Py:        py,
		Strategy:  strategy,
		Domains:   domains,
	}, nil
}

// chooseTopology picks (Px, Py) with Px*Py == n.
// For 2D Grid it minimizes the total shared interior halo boundary length.
// For 1D Strips it uses horizontal row strips (1 x n), falling back to (n x 1) if globalH < n.
func chooseTopology(w, h, n int, strategy Strategy) (int, int) {
	if n == 1 {
		return 1, 1
	}
	if strategy == StrategyStrips1D {
		if h >= n {
			return 1, n
		}
		return n, 1
	}

	bestPx, bestPy := 1, n
	bestCost := math.MaxInt
	limit := int(math.Sqrt(float64(n)))
	for d := 1; d <= limit; d++ {
		if n%d != 0 {
			continue
		}
		candidates := [][2]int{{d, n / d}, {n / d, d}}
		for _, c := range candidates {
			px, py := c[0], c[1]
			if px > w || py > h {
				continue
			}
			// Total directional boundary cells exchanged per full halo sweep
			cost := (px-1)*h + (py-1)*w
			if cost < bestCost {
				bestCost = cost
				bestPx, bestPy = px, py
			}
		}
	}
	return bestPx, bestPy
}

func splitAxis(total, parts int) (offsets, sizes []int) {
	offsets = make([]int, parts)
	sizes = make([]int, parts)
	base := total / parts
	rem := total % parts
	cur := 0
	for i := 0; i < parts; i++ {
		sz := base
		if i < rem {
			sz++
		}
		offsets[i] = cur
		sizes[i] = sz
		cur += sz
	}
	return offsets, sizes
}

// HaloEdgeCells returns the total number of directional cell entries sent across all internal boundaries per single halo pass.
func (p *Plan) HaloEdgeCells() int {
	return 2 * ((p.Px-1)*p.GlobalH + (p.Py-1)*p.GlobalW)
}

// HaloEdgeLen returns the length (in cells) of a subdomain's edge in direction dir.
func (d Subdomain) HaloEdgeLen(dir Dir) int {
	if dir == DirNorth || dir == DirSouth {
		return d.Rect.W
	}
	return d.Rect.H
}

// NodeAt returns the node ID and 1-based local coordinates (lx, ly) for a global 0-based coordinate (gx, gy).
func (p *Plan) NodeAt(gx, gy int) (nodeID, lx, ly int, ok bool) {
	if gx < 0 || gx >= p.GlobalW || gy < 0 || gy >= p.GlobalH {
		return -1, 0, 0, false
	}
	for _, dom := range p.Domains {
		r := dom.Rect
		if gx >= r.X0 && gx < r.X0+r.W && gy >= r.Y0 && gy < r.Y0+r.H {
			return dom.ID, (gx - r.X0) + 1, (gy - r.Y0) + 1, true
		}
	}
	return -1, 0, 0, false
}

// Scatter slices a GlobalState into per-node float64 SubGrids matching this partition plan.
func (p *Plan) Scatter(st *physics.GlobalState) []*physics.SubGrid {
	return p.ScatterWithPrecision(st, physics.PrecisionF64)
}

// ScatterWithPrecision slices a GlobalState into per-node SubGrids in the requested precision.
func (p *Plan) ScatterWithPrecision(st *physics.GlobalState, prec physics.Precision) []*physics.SubGrid {
	prec = physics.NormalizePrecision(prec)
	grids := make([]*physics.SubGrid, len(p.Domains))
	for i, dom := range p.Domains {
		r := dom.Rect
		sg := physics.NewSubGridWithPrecision(r.W, r.H, dom.Edges, prec)
		for ly := 0; ly < r.H; ly++ {
			gy := r.Y0 + ly
			gRow := gy * st.W
			sRow := (ly + 1) * sg.Stride
			for lx := 0; lx < r.W; lx++ {
				gx := r.X0 + lx
				gIdx := gRow + gx
				sIdx := sRow + (lx + 1)
				sg.SetCell(sIdx, st.HData[gIdx], st.UData[gIdx], st.VData[gIdx], st.BData[gIdx], st.Solid[gIdx])
			}
		}
		sg.ApplyGlobalBoundaryStatic()
		sg.ApplyGlobalBoundaryH()
		sg.ApplyGlobalBoundaryUV()
		grids[i] = sg
	}
	return grids
}

// Gather reassembles per-node SubGrids (float64 or float32) back into a full GlobalState.
func (p *Plan) Gather(grids []*physics.SubGrid) *physics.GlobalState {
	st := physics.NewGlobalState(p.GlobalW, p.GlobalH)
	for i, dom := range p.Domains {
		sg := grids[i]
		r := dom.Rect
		for ly := 0; ly < r.H; ly++ {
			gy := r.Y0 + ly
			gRow := gy * st.W
			sRow := (ly + 1) * sg.Stride
			for lx := 0; lx < r.W; lx++ {
				gx := r.X0 + lx
				gIdx := gRow + gx
				sIdx := sRow + (lx + 1)
				st.HData[gIdx], st.UData[gIdx], st.VData[gIdx], st.BData[gIdx], st.Solid[gIdx] = sg.GetCell(sIdx)
			}
		}
	}
	return st
}
