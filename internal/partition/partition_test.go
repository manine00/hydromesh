package partition

import (
	"testing"

	"hydromesh/internal/physics"
)

func TestPartitionCoverageAndSymmetry(t *testing.T) {
	strategies := []Strategy{StrategyGrid2D, StrategyStrips1D}
	nodeCounts := []int{1, 2, 3, 4, 5, 6, 8, 9, 12, 16}

	for _, strat := range strategies {
		for _, n := range nodeCounts {
			plan, err := Build(128, 96, n, strat)
			if err != nil {
				t.Fatalf("Build(128,96,%d,%s) failed: %v", n, strat, err)
			}
			if len(plan.Domains) != n {
				t.Fatalf("expected %d domains, got %d", n, len(plan.Domains))
			}

			// Verify every global cell is owned by exactly one node
			seen := make([]int, 128*96)
			for _, dom := range plan.Domains {
				for y := dom.Rect.Y0; y < dom.Rect.Y0+dom.Rect.H; y++ {
					for x := dom.Rect.X0; x < dom.Rect.X0+dom.Rect.W; x++ {
						seen[y*128+x]++
					}
				}
				// Verify symmetric neighbor relationships
				for dir := Dir(0); dir < 4; dir++ {
					nb := dom.Neighbors[dir]
					if nb == -1 {
						continue
					}
					if plan.Domains[nb].Neighbors[dir.Opposite()] != dom.ID {
						t.Fatalf("asymmetric neighbor: node %d -> %s=%d, reverse=%d",
							dom.ID, dir, nb, plan.Domains[nb].Neighbors[dir.Opposite()])
					}
					if dom.HaloEdgeLen(dir) != plan.Domains[nb].HaloEdgeLen(dir.Opposite()) {
						t.Fatalf("mismatched halo edge length between node %d and %d", dom.ID, nb)
					}
				}
			}

			for i, count := range seen {
				if count != 1 {
					t.Fatalf("cell %d covered %d times for n=%d strat=%s", i, count, n, strat)
				}
			}
		}
	}
}

func Test2DHasLessHaloThan1D(t *testing.T) {
	p2d, err := Build(256, 256, 16, StrategyGrid2D)
	if err != nil {
		t.Fatal(err)
	}
	p1d, err := Build(256, 256, 16, StrategyStrips1D)
	if err != nil {
		t.Fatal(err)
	}
	if p2d.Px != 4 || p2d.Py != 4 {
		t.Fatalf("expected 4x4 grid for 16 nodes on square domain, got %dx%d", p2d.Px, p2d.Py)
	}
	if p2d.HaloEdgeCells() >= p1d.HaloEdgeCells() {
		t.Fatalf("expected 2D halo cells (%d) < 1D halo cells (%d)", p2d.HaloEdgeCells(), p1d.HaloEdgeCells())
	}
}

func TestScatterGatherRoundTrip(t *testing.T) {
	st := physics.BuildPreset(physics.PresetDamBreak, 73, 59)
	plan, err := Build(73, 59, 6, StrategyGrid2D)
	if err != nil {
		t.Fatal(err)
	}
	grids := plan.Scatter(st)
	rebuilt := plan.Gather(grids)
	for i := range st.HData {
		if st.HData[i] != rebuilt.HData[i] || st.Solid[i] != rebuilt.Solid[i] {
			t.Fatalf("mismatch at index %d after scatter/gather", i)
		}
	}
}
