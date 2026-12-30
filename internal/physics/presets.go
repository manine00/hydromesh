package physics

import "math"

// PresetName identifies built-in initial water & obstacle configurations.
type PresetName string

const (
	PresetDamBreak    PresetName = "dambreak"
	PresetRipple      PresetName = "ripple"
	PresetDoubleSlit  PresetName = "doubleslit"
	PresetTwinDrop    PresetName = "twindrop"
	PresetCoastalWave PresetName = "coastal"
)

// GlobalState holds the full unpartitioned 2D domain state (row-major W*H).
type GlobalState struct {
	W, H  int
	HData []float64
	UData []float64
	VData []float64
	BData []float64
	Solid []uint8
}

// NewGlobalState allocates a flat calm-water state of size W x H.
func NewGlobalState(w, h int) *GlobalState {
	n := w * h
	st := &GlobalState{
		W:     w,
		H:     h,
		HData: make([]float64, n),
		UData: make([]float64, n),
		VData: make([]float64, n),
		BData: make([]float64, n),
		Solid: make([]uint8, n),
	}
	for i := range st.HData {
		st.HData[i] = 1.0
	}
	return st
}

// BuildPreset constructs an initial GlobalState for the named scenario.
func BuildPreset(name PresetName, w, h int) *GlobalState {
	st := NewGlobalState(w, h)
	fw, fh := float64(w), float64(h)

	switch name {
	case PresetDamBreak:
		// Raised column of water in the upper-left corner with a central pillar obstacle.
		for y := 0; y < h; y++ {
			for x := 0; x < w; x++ {
				idx := y*w + x
				if float64(x) < fw*0.28 && float64(y) < fh*0.48 {
					st.HData[idx] = 2.6
				} else {
					st.HData[idx] = 1.0
				}
				// Cylindrical island in the flow path
				dx := float64(x) - fw*0.58
				dy := float64(y) - fh*0.48
				r := math.Min(fw, fh) * 0.08
				if dx*dx+dy*dy <= r*r {
					st.Solid[idx] = 1
					st.HData[idx] = 0
				}
			}
		}

	case PresetDoubleSlit:
		// Barrier wall across x = 0.42*W with two narrow slits; wave pulse from the left.
		wallX := int(fw * 0.42)
		wallThick := max(2, w/64)
		slit1Y := int(fh * 0.36)
		slit2Y := int(fh * 0.64)
		slitHalf := max(3, h/24)

		for y := 0; y < h; y++ {
			for x := 0; x < w; x++ {
				idx := y*w + x
				if x >= wallX && x < wallX+wallThick {
					inSlit1 := y >= slit1Y-slitHalf && y <= slit1Y+slitHalf
					inSlit2 := y >= slit2Y-slitHalf && y <= slit2Y+slitHalf
					if !inSlit1 && !inSlit2 {
						st.Solid[idx] = 1
						st.HData[idx] = 0
						continue
					}
				}
				// Plane-wave ridge on the left side
				dx := float64(x) - fw*0.16
				sigma := fw * 0.035
				st.HData[idx] = 1.0 + 1.4*math.Exp(-(dx*dx)/(2*sigma*sigma))
			}
		}

	case PresetTwinDrop:
		// Two asymmetric drops producing rich constructive/destructive wave interference.
		c1x, c1y := fw*0.33, fh*0.45
		c2x, c2y := fw*0.67, fh*0.55
		sigma := math.Min(fw, fh) * 0.045
		inv2s2 := 1.0 / (2 * sigma * sigma)
		for y := 0; y < h; y++ {
			for x := 0; x < w; x++ {
				idx := y*w + x
				d1 := (float64(x)-c1x)*(float64(x)-c1x) + (float64(y)-c1y)*(float64(y)-c1y)
				d2 := (float64(x)-c2x)*(float64(x)-c2x) + (float64(y)-c2y)*(float64(y)-c2y)
				st.HData[idx] = 1.0 + 1.6*math.Exp(-d1*inv2s2) + 1.3*math.Exp(-d2*inv2s2)
			}
		}

	case PresetCoastalWave:
		// Sloping seabed rising toward the right shore + incoming tsunami pulse from the left.
		for y := 0; y < h; y++ {
			for x := 0; x < w; x++ {
				idx := y*w + x
				fx := float64(x) / fw
				// Gentle continental shelf slope
				bed := 0.0
				if fx > 0.55 {
					bed = 0.65 * ((fx - 0.55) / 0.45)
				}
				st.BData[idx] = bed
				baseSurface := 1.0
				depth := math.Max(0.15, baseSurface-bed)
				// Incoming Gaussian wave on the left
				dx := float64(x) - fw*0.18
				sigma := fw * 0.045
				wave := 0.9 * math.Exp(-(dx*dx)/(2*sigma*sigma))
				st.HData[idx] = depth + wave
			}
		}

	default: // PresetRipple
		cx, cy := (fw-1)*0.5, (fh-1)*0.5
		sigma := math.Min(fw, fh) * 0.05
		inv2s2 := 1.0 / (2 * sigma * sigma)
		for y := 0; y < h; y++ {
			for x := 0; x < w; x++ {
				idx := y*w + x
				dx := float64(x) - cx
				dy := float64(y) - cy
				st.HData[idx] = 1.0 + 1.8*math.Exp(-(dx*dx+dy*dy)*inv2s2)
			}
		}
	}

	return st
}
