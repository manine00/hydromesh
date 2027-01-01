package physics

import (
	"math"
	"testing"
)

func TestSingleGridMassConservation(t *testing.T) {
	w, h := 64, 64
	st := BuildPreset(PresetDamBreak, w, h)
	sg := NewSubGrid(w, h, EdgeFlags{North: true, South: true, West: true, East: true})

	for y := 0; y < h; y++ {
		for x := 0; x < w; x++ {
			idx := sg.Idx(x+1, y+1)
			gIdx := y*w + x
			sg.HField[idx] = st.HData[gIdx]
			sg.U[idx] = st.UData[gIdx]
			sg.V[idx] = st.VData[gIdx]
			sg.B[idx] = st.BData[gIdx]
			sg.Solid[idx] = st.Solid[gIdx]
		}
	}

	sg.ApplyGlobalBoundaryStatic()
	sg.ApplyGlobalBoundaryH()
	sg.ApplyGlobalBoundaryUV()

	params := DefaultParams()
	initialMass := sg.TotalMass()
	if initialMass <= 0 {
		t.Fatalf("expected positive initial mass, got %v", initialMass)
	}

	for step := 0; step < 50; step++ {
		sg.ApplyGlobalBoundaryUV()
		sg.StepHeight(params)
		sg.ApplyGlobalBoundaryH()
		sg.StepVelocity(params)
	}

	finalMass := sg.TotalMass()
	relErr := math.Abs(finalMass-initialMass) / initialMass
	if relErr > 1e-11 {
		t.Fatalf("mass not conserved: initial=%.12f final=%.12f relErr=%.3e", initialMass, finalMass, relErr)
	}

	// Verify no NaNs or negative depths
	for y := 1; y <= h; y++ {
		for x := 1; x <= w; x++ {
			idx := sg.Idx(x, y)
			if math.IsNaN(sg.HField[idx]) || math.IsInf(sg.HField[idx], 0) {
				t.Fatalf("invalid H at (%d,%d): %v", x, y, sg.HField[idx])
			}
			if sg.Solid[idx] == 0 && sg.HField[idx] < params.MinDepth {
				t.Fatalf("depth below min at (%d,%d): %v", x, y, sg.HField[idx])
			}
		}
	}
}

func TestSymmetryOfCentralRipple(t *testing.T) {
	w, h := 33, 33
	st := BuildPreset(PresetRipple, w, h)
	sg := NewSubGrid(w, h, EdgeFlags{North: true, South: true, West: true, East: true})

	for y := 0; y < h; y++ {
		for x := 0; x < w; x++ {
			idx := sg.Idx(x+1, y+1)
			sg.HField[idx] = st.HData[y*w+x]
		}
	}
	sg.ApplyGlobalBoundaryStatic()
	sg.ApplyGlobalBoundaryH()
	sg.ApplyGlobalBoundaryUV()

	params := DefaultParams()
	for step := 0; step < 25; step++ {
		sg.ApplyGlobalBoundaryUV()
		sg.StepHeight(params)
		sg.ApplyGlobalBoundaryH()
		sg.StepVelocity(params)
	}

	// Check symmetry between mirrored points around center (17,17)
	hA := sg.HField[sg.Idx(10, 17)]
	hB := sg.HField[sg.Idx(24, 17)]
	hC := sg.HField[sg.Idx(17, 10)]
	hD := sg.HField[sg.Idx(17, 24)]
	if math.Abs(hA-hB) > 1e-10 || math.Abs(hA-hC) > 1e-10 || math.Abs(hA-hD) > 1e-10 {
		t.Fatalf("ripple symmetry broken: A=%.12f B=%.12f C=%.12f D=%.12f", hA, hB, hC, hD)
	}
}

func TestFloat32MassConservationAndSmallGridSplit(t *testing.T) {
	// 1. Verify float32 mass conservation & closeness to float64
	w, h := 64, 64
	st := BuildPreset(PresetDamBreak, w, h)
	edges := EdgeFlags{North: true, South: true, West: true, East: true}
	sg64 := NewSubGridWithPrecision(w, h, edges, PrecisionF64)
	sg32 := NewSubGridWithPrecision(w, h, edges, PrecisionF32)

	for y := 0; y < h; y++ {
		for x := 0; x < w; x++ {
			idx := sg64.Idx(x+1, y+1)
			gIdx := y*w + x
			sg64.SetCell(idx, st.HData[gIdx], st.UData[gIdx], st.VData[gIdx], st.BData[gIdx], st.Solid[gIdx])
			sg32.SetCell(idx, st.HData[gIdx], st.UData[gIdx], st.VData[gIdx], st.BData[gIdx], st.Solid[gIdx])
		}
	}
	sg64.ApplyGlobalBoundaryStatic()
	sg64.ApplyGlobalBoundaryH()
	sg64.ApplyGlobalBoundaryUV()
	sg32.ApplyGlobalBoundaryStatic()
	sg32.ApplyGlobalBoundaryH()
	sg32.ApplyGlobalBoundaryUV()

	params := DefaultParams()
	initMass32 := sg32.TotalMass()
	for step := 0; step < 30; step++ {
		sg64.ApplyGlobalBoundaryUV()
		sg64.StepHeight(params)
		sg64.ApplyGlobalBoundaryH()
		sg64.StepVelocity(params)

		sg32.ApplyGlobalBoundaryUV()
		sg32.StepHeight(params)
		sg32.ApplyGlobalBoundaryH()
		sg32.StepVelocity(params)
	}

	relMassErr := math.Abs(sg32.TotalMass()-initMass32) / initMass32
	if relMassErr > 1e-5 {
		t.Fatalf("float32 mass drift too high: relErr=%.3e", relMassErr)
	}

	var maxDiff float64
	for y := 1; y <= h; y++ {
		for x := 1; x <= w; x++ {
			idx := sg64.Idx(x, y)
			h64, _, _, _, _ := sg64.GetCell(idx)
			h32, _, _, _, _ := sg32.GetCell(idx)
			if d := math.Abs(h64 - h32); d > maxDiff {
				maxDiff = d
			}
		}
	}
	if maxDiff > 1e-4 {
		t.Fatalf("float32 vs float64 divergence too large: maxDiff=%.3e", maxDiff)
	}

	// 2. Verify tiny grid dimensions (1x1, 2x2, 3x3, 1x5, 5x1) don't double-compute border cells
	for _, dim := range [][2]int{{1, 1}, {2, 2}, {3, 3}, {1, 5}, {5, 1}} {
		sg := NewSubGrid(dim[0], dim[1], edges)
		for y := 1; y <= dim[1]; y++ {
			for x := 1; x <= dim[0]; x++ {
				sg.SetCell(sg.Idx(x, y), 1.0+0.2*float64(x), 0.1, -0.05, 0, 0)
			}
		}
		sg.ApplyGlobalBoundaryStatic()
		sg.ApplyGlobalBoundaryH()
		sg.ApplyGlobalBoundaryUV()
		m0 := sg.TotalMass()
		for s := 0; s < 5; s++ {
			sg.ApplyGlobalBoundaryUV()
			sg.StepHeight(params)
			sg.ApplyGlobalBoundaryH()
			sg.StepVelocity(params)
		}
		if err := math.Abs(sg.TotalMass()-m0) / m0; err > 1e-11 {
			t.Fatalf("tiny grid %dx%d mass mismatch: %.3e", dim[0], dim[1], err)
		}
	}
}
