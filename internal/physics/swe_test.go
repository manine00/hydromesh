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
