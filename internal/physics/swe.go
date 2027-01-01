package physics

import (
	"encoding/binary"
	"fmt"
	"math"
)

// Precision selects the floating-point representation used inside worker SubGrids and halo packets.
type Precision string

const (
	PrecisionF64 Precision = "f64" // 64-bit IEEE-754 double precision (reference exactness)
	PrecisionF32 Precision = "f32" // 32-bit IEEE-754 single precision (2x lower DRAM & halo bandwidth)
)

// NormalizePrecision returns a valid Precision value, defaulting to PrecisionF64.
func NormalizePrecision(p Precision) Precision {
	if p == PrecisionF32 {
		return PrecisionF32
	}
	return PrecisionF64
}

// Params controls the 2D Shallow Water Equations (SWE) physics solver.
type Params struct {
	Gravity   float64 `json:"gravity"`   // Gravitational acceleration (m/s^2)
	Dx        float64 `json:"dx"`        // Cell spacing (m)
	Dt        float64 `json:"dt"`        // Time step (s)
	Viscosity float64 `json:"viscosity"` // Kinematic viscosity (m^2/s)
	Drag      float64 `json:"drag"`      // Linear bottom friction / damping (1/s)
	MinDepth  float64 `json:"minDepth"`  // Minimum water height for numerical stability
}

// DefaultParams returns physically lively, CFL-stable defaults for a unit-spaced grid.
func DefaultParams() Params {
	return Params{
		Gravity:   9.81,
		Dx:        1.0,
		Dt:        0.06,
		Viscosity: 0.015,
		Drag:      0.008,
		MinDepth:  0.001,
	}
}

// EdgeFlags indicates whether each side of a subdomain lies on the global domain boundary.
type EdgeFlags struct {
	North bool
	South bool
	West  bool
	East  bool
}

// Cache-blocking tile dimensions tuned to keep 3 stencil rows across active arrays hot in L1/L2.
const (
	tileX = 128
	tileY = 32
)

// floatScalar constrains the generic SWE kernels so Go compiles distinct zero-overhead native code
// for float32 and float64.
type floatScalar interface {
	~float32 | ~float64
}

// SubGrid stores a 2D subdomain of an Arakawa C-grid Shallow Water solver
// with a 1-cell halo (ghost border) on all 4 sides.
//
// Interior cells occupy indices x in [1..W], y in [1..H].
// Ghost cells occupy x=0 (West), x=W+1 (East), y=0 (North), y=H+1 (South).
//
// Depending on Precision, either the float64 slices (HField..B) or the float32
// slices (HField32..B32) are allocated, halving memory traffic in float32 mode.
type SubGrid struct {
	W, H      int // Interior dimensions
	Stride    int // W + 2
	Edges     EdgeFlags
	Precision Precision

	HField []float64
	HNext  []float64
	U      []float64
	UNext  []float64
	V      []float64
	VNext  []float64
	B      []float64

	HField32 []float32
	HNext32  []float32
	U32      []float32
	UNext32  []float32
	V32      []float32
	VNext32  []float32
	B32      []float32

	Solid []uint8
}

// NewSubGrid allocates a float64 subdomain grid with 1-cell ghost borders on all 4 sides.
func NewSubGrid(w, h int, edges EdgeFlags) *SubGrid {
	return NewSubGridWithPrecision(w, h, edges, PrecisionF64)
}

// NewSubGridWithPrecision allocates a subdomain grid in either float64 or float32 precision.
func NewSubGridWithPrecision(w, h int, edges EdgeFlags, prec Precision) *SubGrid {
	prec = NormalizePrecision(prec)
	stride := w + 2
	total := stride * (h + 2)
	sg := &SubGrid{
		W:         w,
		H:         h,
		Stride:    stride,
		Edges:     edges,
		Precision: prec,
		Solid:     make([]uint8, total),
	}
	if prec == PrecisionF32 {
		sg.HField32 = make([]float32, total)
		sg.HNext32 = make([]float32, total)
		sg.U32 = make([]float32, total)
		sg.UNext32 = make([]float32, total)
		sg.V32 = make([]float32, total)
		sg.VNext32 = make([]float32, total)
		sg.B32 = make([]float32, total)
	} else {
		sg.HField = make([]float64, total)
		sg.HNext = make([]float64, total)
		sg.U = make([]float64, total)
		sg.UNext = make([]float64, total)
		sg.V = make([]float64, total)
		sg.VNext = make([]float64, total)
		sg.B = make([]float64, total)
	}
	return sg
}

// IsFloat32 reports whether this SubGrid stores and computes fields in float32.
func (g *SubGrid) IsFloat32() bool {
	return g.Precision == PrecisionF32
}

// Idx converts 1-based interior coordinates (x in [0..W+1], y in [0..H+1]) to a flat slice index.
func (g *SubGrid) Idx(x, y int) int {
	return y*g.Stride + x
}

// SetCell sets H, U, V, B, Solid at 1-based index sIdx, converting to the grid's active precision.
func (g *SubGrid) SetCell(sIdx int, hVal, uVal, vVal, bVal float64, solidVal uint8) {
	if g.Precision == PrecisionF32 {
		g.HField32[sIdx] = float32(hVal)
		g.U32[sIdx] = float32(uVal)
		g.V32[sIdx] = float32(vVal)
		g.B32[sIdx] = float32(bVal)
	} else {
		g.HField[sIdx] = hVal
		g.U[sIdx] = uVal
		g.V[sIdx] = vVal
		g.B[sIdx] = bVal
	}
	g.Solid[sIdx] = solidVal
}

// GetCell reads H, U, V, B, Solid at 1-based index sIdx as float64.
func (g *SubGrid) GetCell(sIdx int) (hVal, uVal, vVal, bVal float64, solidVal uint8) {
	if g.Precision == PrecisionF32 {
		return float64(g.HField32[sIdx]), float64(g.U32[sIdx]), float64(g.V32[sIdx]), float64(g.B32[sIdx]), g.Solid[sIdx]
	}
	return g.HField[sIdx], g.U[sIdx], g.V[sIdx], g.B[sIdx], g.Solid[sIdx]
}

// ApplyGlobalBoundaryStatic populates ghost cells for B and Solid along global boundaries.
func (g *SubGrid) ApplyGlobalBoundaryStatic() {
	if g.Precision == PrecisionF32 {
		applyGlobalBoundaryStatic(g.W, g.H, g.Stride, g.Edges, g.B32, g.Solid)
	} else {
		applyGlobalBoundaryStatic(g.W, g.H, g.Stride, g.Edges, g.B, g.Solid)
	}
}

func applyGlobalBoundaryStatic[T floatScalar](w, h, s int, edges EdgeFlags, b []T, solid []uint8) {
	if edges.West {
		for y := 1; y <= h; y++ {
			b[y*s] = b[y*s+1]
			solid[y*s] = 1
		}
	}
	if edges.East {
		for y := 1; y <= h; y++ {
			b[y*s+w+1] = b[y*s+w]
			solid[y*s+w+1] = 1
		}
	}
	if edges.North {
		for x := 1; x <= w; x++ {
			b[x] = b[s+x]
			solid[x] = 1
		}
	}
	if edges.South {
		base := (h + 1) * s
		prev := h * s
		for x := 1; x <= w; x++ {
			b[base+x] = b[prev+x]
			solid[base+x] = 1
		}
	}
}

// ApplyGlobalBoundaryH applies reflective boundary conditions for water depth H on global walls.
func (g *SubGrid) ApplyGlobalBoundaryH() {
	if g.Precision == PrecisionF32 {
		applyGlobalBoundaryH(g.W, g.H, g.Stride, g.Edges, g.HField32)
	} else {
		applyGlobalBoundaryH(g.W, g.H, g.Stride, g.Edges, g.HField)
	}
}

func applyGlobalBoundaryH[T floatScalar](w, h, s int, edges EdgeFlags, hField []T) {
	if edges.West {
		for y := 1; y <= h; y++ {
			hField[y*s] = hField[y*s+1]
		}
	}
	if edges.East {
		for y := 1; y <= h; y++ {
			hField[y*s+w+1] = hField[y*s+w]
		}
	}
	if edges.North {
		for x := 1; x <= w; x++ {
			hField[x] = hField[s+x]
		}
	}
	if edges.South {
		base := (h + 1) * s
		prev := h * s
		for x := 1; x <= w; x++ {
			hField[base+x] = hField[prev+x]
		}
	}
}

// ApplyGlobalBoundaryUV applies no-penetration (reflective) boundary conditions for U and V on global walls.
func (g *SubGrid) ApplyGlobalBoundaryUV() {
	if g.Precision == PrecisionF32 {
		applyGlobalBoundaryUV(g.W, g.H, g.Stride, g.Edges, g.U32, g.V32)
	} else {
		applyGlobalBoundaryUV(g.W, g.H, g.Stride, g.Edges, g.U, g.V)
	}
}

func applyGlobalBoundaryUV[T floatScalar](w, h, s int, edges EdgeFlags, u, v []T) {
	if edges.West {
		for y := 1; y <= h; y++ {
			u[y*s] = 0
			v[y*s] = v[y*s+1]
		}
	}
	if edges.East {
		for y := 1; y <= h; y++ {
			u[y*s+w] = 0
			u[y*s+w+1] = 0
			v[y*s+w+1] = v[y*s+w]
		}
	}
	if edges.North {
		for x := 1; x <= w; x++ {
			v[x] = 0
			u[x] = u[s+x]
		}
	}
	if edges.South {
		base := (h + 1) * s
		prev := h * s
		for x := 1; x <= w; x++ {
			v[prev+x] = 0
			v[base+x] = 0
			u[base+x] = u[prev+x]
		}
	}
}

// StepHeightInterior computes the interior cells x in [2..W-1], y in [2..H-1] into HNext
// without touching any ghost cells. Safe to run concurrently while UV halos are in flight.
func (g *SubGrid) StepHeightInterior(p Params) {
	if g.W < 3 || g.H < 3 {
		return
	}
	if g.Precision == PrecisionF32 {
		stepHeightTiled(g.Stride, 2, g.W-1, 2, g.H-1, g.HField32, g.HNext32, g.U32, g.V32, g.Solid, float32(p.Dt/p.Dx), float32(p.MinDepth))
	} else {
		stepHeightTiled(g.Stride, 2, g.W-1, 2, g.H-1, g.HField, g.HNext, g.U, g.V, g.Solid, p.Dt/p.Dx, p.MinDepth)
	}
}

// StepHeightBorder computes the 1-cell owned perimeter into HNext and swaps HField/HNext.
// Prerequisite: UV halos (and global UV boundaries) are up to date, and StepHeightInterior has run.
func (g *SubGrid) StepHeightBorder(p Params) {
	if g.Precision == PrecisionF32 {
		stepHeightBorder(g.W, g.H, g.Stride, g.HField32, g.HNext32, g.U32, g.V32, g.Solid, float32(p.Dt/p.Dx), float32(p.MinDepth))
		g.HField32, g.HNext32 = g.HNext32, g.HField32
	} else {
		stepHeightBorder(g.W, g.H, g.Stride, g.HField, g.HNext, g.U, g.V, g.Solid, p.Dt/p.Dx, p.MinDepth)
		g.HField, g.HNext = g.HNext, g.HField
	}
}

// StepHeight advances water depth H across the entire subdomain (interior + border + swap).
func (g *SubGrid) StepHeight(p Params) {
	g.StepHeightInterior(p)
	g.StepHeightBorder(p)
}

func stepHeightTiled[T floatScalar](s, x0, x1, y0, y1 int, hField, hNext, u, v []T, solid []uint8, dtOverDx, minDepth T) {
	for ty := y0; ty <= y1; ty += tileY {
		ye := ty + tileY - 1
		if ye > y1 {
			ye = y1
		}
		for tx := x0; tx <= x1; tx += tileX {
			xe := tx + tileX - 1
			if xe > x1 {
				xe = x1
			}
			stepHeightRect(s, tx, xe, ty, ye, hField, hNext, u, v, solid, dtOverDx, minDepth)
		}
	}
}

func stepHeightBorder[T floatScalar](w, h, s int, hField, hNext, u, v []T, solid []uint8, dtOverDx, minDepth T) {
	// Top row (y = 1)
	stepHeightRect(s, 1, w, 1, 1, hField, hNext, u, v, solid, dtOverDx, minDepth)
	// Bottom row (y = h)
	if h > 1 {
		stepHeightRect(s, 1, w, h, h, hField, hNext, u, v, solid, dtOverDx, minDepth)
	}
	// Left & right columns for interior rows y in [2..h-1]
	if h > 2 {
		stepHeightRect(s, 1, 1, 2, h-1, hField, hNext, u, v, solid, dtOverDx, minDepth)
		if w > 1 {
			stepHeightRect(s, w, w, 2, h-1, hField, hNext, u, v, solid, dtOverDx, minDepth)
		}
	}
}

func stepHeightRect[T floatScalar](s, x0, x1, y0, y1 int, hField, hNext, u, v []T, solid []uint8, dtOverDx, minDepth T) {
	if x0 > x1 || y0 > y1 {
		return
	}
	// Bounds-check elimination hints for the entire rectangle
	maxIdx := (y1+1)*s + x1 + 1
	_ = hField[maxIdx]
	_ = hNext[y1*s+x1]
	_ = u[y1*s+x1]
	_ = v[y1*s+x1]
	_ = solid[y1*s+x1]

	wUp := T(0.75)
	wDn := T(0.25)

	for y := y0; y <= y1; y++ {
		row := y * s
		rowUp := (y - 1) * s
		rowDn := (y + 1) * s
		for x := x0; x <= x1; x++ {
			idx := row + x
			if solid[idx] != 0 {
				hNext[idx] = 0
				continue
			}

			hc := hField[idx]

			// East face flux: face (x+1/2, y)
			uE := u[idx]
			hEast := hField[idx+1]
			var hE T
			if uE >= 0 {
				hE = wUp*hc + wDn*hEast
			} else {
				hE = wUp*hEast + wDn*hc
			}
			fE := uE * hE

			// West face flux: face (x-1/2, y)
			uW := u[idx-1]
			hWest := hField[idx-1]
			var hW T
			if uW >= 0 {
				hW = wUp*hWest + wDn*hc
			} else {
				hW = wUp*hc + wDn*hWest
			}
			fW := uW * hW

			// South face flux: face (x, y+1/2)
			vS := v[idx]
			hSouth := hField[rowDn+x]
			var hS T
			if vS >= 0 {
				hS = wUp*hc + wDn*hSouth
			} else {
				hS = wUp*hSouth + wDn*hc
			}
			fS := vS * hS

			// North face flux: face (x, y-1/2)
			vN := v[rowUp+x]
			hNorth := hField[rowUp+x]
			var hN T
			if vN >= 0 {
				hN = wUp*hNorth + wDn*hc
			} else {
				hN = wUp*hc + wDn*hNorth
			}
			fN := vN * hN

			nh := hc - dtOverDx*((fE-fW)+(fS-fN))
			if nh < minDepth {
				nh = minDepth
			}
			hNext[idx] = nh
		}
	}
}

// StepVelocityInterior computes the interior cells x in [2..W-1], y in [2..H-1] into UNext, VNext
// without touching any ghost cells. Safe to run concurrently while H halos are in flight.
func (g *SubGrid) StepVelocityInterior(p Params) {
	if g.W < 3 || g.H < 3 {
		return
	}
	invDx := 1.0 / p.Dx
	invDx2 := invDx * invDx
	vMax := 0.42 * p.Dx / p.Dt
	if g.Precision == PrecisionF32 {
		stepVelocityTiled(g.W, g.H, g.Stride, 2, g.W-1, 2, g.H-1,
			g.HField32, g.B32, g.U32, g.UNext32, g.V32, g.VNext32, g.Solid,
			g.Edges.East, g.Edges.South,
			float32(p.Dt), float32(invDx), float32(invDx2), float32(p.Gravity), float32(p.Viscosity), float32(p.Drag), float32(vMax))
	} else {
		stepVelocityTiled(g.W, g.H, g.Stride, 2, g.W-1, 2, g.H-1,
			g.HField, g.B, g.U, g.UNext, g.V, g.VNext, g.Solid,
			g.Edges.East, g.Edges.South,
			p.Dt, invDx, invDx2, p.Gravity, p.Viscosity, p.Drag, vMax)
	}
}

// StepVelocityBorder computes the 1-cell owned perimeter into UNext, VNext and swaps U/UNext, V/VNext.
// Prerequisite: H halos (and global H boundaries) are up to date, and StepVelocityInterior has run.
func (g *SubGrid) StepVelocityBorder(p Params) {
	invDx := 1.0 / p.Dx
	invDx2 := invDx * invDx
	vMax := 0.42 * p.Dx / p.Dt
	if g.Precision == PrecisionF32 {
		stepVelocityBorder(g.W, g.H, g.Stride,
			g.HField32, g.B32, g.U32, g.UNext32, g.V32, g.VNext32, g.Solid,
			g.Edges.East, g.Edges.South,
			float32(p.Dt), float32(invDx), float32(invDx2), float32(p.Gravity), float32(p.Viscosity), float32(p.Drag), float32(vMax))
		g.U32, g.UNext32 = g.UNext32, g.U32
		g.V32, g.VNext32 = g.VNext32, g.V32
	} else {
		stepVelocityBorder(g.W, g.H, g.Stride,
			g.HField, g.B, g.U, g.UNext, g.V, g.VNext, g.Solid,
			g.Edges.East, g.Edges.South,
			p.Dt, invDx, invDx2, p.Gravity, p.Viscosity, p.Drag, vMax)
		g.U, g.UNext = g.UNext, g.U
		g.V, g.VNext = g.VNext, g.V
	}
}

// StepVelocity advances staggered face velocities U and V across the entire subdomain.
func (g *SubGrid) StepVelocity(p Params) {
	g.StepVelocityInterior(p)
	g.StepVelocityBorder(p)
}

func stepVelocityTiled[T floatScalar](w, h, s, x0, x1, y0, y1 int, hField, bField, u, uNext, v, vNext []T, solid []uint8, eastGlobal, southGlobal bool, dt, invDx, invDx2, grav, nu, drag, vMax T) {
	for ty := y0; ty <= y1; ty += tileY {
		ye := ty + tileY - 1
		if ye > y1 {
			ye = y1
		}
		for tx := x0; tx <= x1; tx += tileX {
			xe := tx + tileX - 1
			if xe > x1 {
				xe = x1
			}
			stepVelocityRect(w, h, s, tx, xe, ty, ye, hField, bField, u, uNext, v, vNext, solid, eastGlobal, southGlobal, dt, invDx, invDx2, grav, nu, drag, vMax)
		}
	}
}

func stepVelocityBorder[T floatScalar](w, h, s int, hField, bField, u, uNext, v, vNext []T, solid []uint8, eastGlobal, southGlobal bool, dt, invDx, invDx2, grav, nu, drag, vMax T) {
	stepVelocityRect(w, h, s, 1, w, 1, 1, hField, bField, u, uNext, v, vNext, solid, eastGlobal, southGlobal, dt, invDx, invDx2, grav, nu, drag, vMax)
	if h > 1 {
		stepVelocityRect(w, h, s, 1, w, h, h, hField, bField, u, uNext, v, vNext, solid, eastGlobal, southGlobal, dt, invDx, invDx2, grav, nu, drag, vMax)
	}
	if h > 2 {
		stepVelocityRect(w, h, s, 1, 1, 2, h-1, hField, bField, u, uNext, v, vNext, solid, eastGlobal, southGlobal, dt, invDx, invDx2, grav, nu, drag, vMax)
		if w > 1 {
			stepVelocityRect(w, h, s, w, w, 2, h-1, hField, bField, u, uNext, v, vNext, solid, eastGlobal, southGlobal, dt, invDx, invDx2, grav, nu, drag, vMax)
		}
	}
}

func stepVelocityRect[T floatScalar](w, h, s, x0, x1, y0, y1 int, hField, bField, u, uNext, v, vNext []T, solid []uint8, eastGlobal, southGlobal bool, dt, invDx, invDx2, grav, nu, drag, vMax T) {
	if x0 > x1 || y0 > y1 {
		return
	}
	maxIdx := (y1+1)*s + x1 + 1
	_ = hField[maxIdx]
	_ = bField[maxIdx]
	_ = u[maxIdx]
	_ = uNext[y1*s+x1]
	_ = v[maxIdx]
	_ = vNext[y1*s+x1]
	_ = solid[maxIdx]

	four := T(4.0)

	for y := y0; y <= y1; y++ {
		row := y * s
		rowUp := (y - 1) * s
		rowDn := (y + 1) * s
		isLastRow := southGlobal && (y == h)

		for x := x0; x <= x1; x++ {
			idx := row + x
			solC := solid[idx]

			// Update U at East face (between (x,y) and (x+1,y))
			if (eastGlobal && x == w) || solC != 0 || solid[idx+1] != 0 {
				uNext[idx] = 0
			} else {
				uc := u[idx]
				etaC := hField[idx] + bField[idx]
				etaE := hField[idx+1] + bField[idx+1]
				dEtaDx := (etaE - etaC) * invDx

				var duDx T
				if uc >= 0 {
					duDx = (uc - u[idx-1]) * invDx
				} else {
					duDx = (u[idx+1] - uc) * invDx
				}

				lapU := (u[idx-1] + u[idx+1] + u[rowUp+x] + u[rowDn+x] - four*uc) * invDx2
				un := uc + dt*(-grav*dEtaDx-uc*duDx+nu*lapU-drag*uc)
				if un > vMax {
					un = vMax
				} else if un < -vMax {
					un = -vMax
				}
				uNext[idx] = un
			}

			// Update V at South face (between (x,y) and (x,y+1))
			if isLastRow || solC != 0 || solid[rowDn+x] != 0 {
				vNext[idx] = 0
			} else {
				vc := v[idx]
				etaC := hField[idx] + bField[idx]
				etaS := hField[rowDn+x] + bField[rowDn+x]
				dEtaDy := (etaS - etaC) * invDx

				var dvDy T
				if vc >= 0 {
					dvDy = (vc - v[rowUp+x]) * invDx
				} else {
					dvDy = (v[rowDn+x] - vc) * invDx
				}

				lapV := (v[idx-1] + v[idx+1] + v[rowUp+x] + v[rowDn+x] - four*vc) * invDx2
				vn := vc + dt*(-grav*dEtaDy-vc*dvDy+nu*lapV-drag*vc)
				if vn > vMax {
					vn = vMax
				} else if vn < -vMax {
					vn = -vMax
				}
				vNext[idx] = vn
			}
		}
	}
}

// TotalMass returns the sum of water depth across all interior fluid cells.
func (g *SubGrid) TotalMass() float64 {
	var sum float64
	if g.Precision == PrecisionF32 {
		for y := 1; y <= g.H; y++ {
			row := y * g.Stride
			for x := 1; x <= g.W; x++ {
				if g.Solid[row+x] == 0 {
					sum += float64(g.HField32[row+x])
				}
			}
		}
		return sum
	}
	for y := 1; y <= g.H; y++ {
		row := y * g.Stride
		for x := 1; x <= g.W; x++ {
			if g.Solid[row+x] == 0 {
				sum += g.HField[row+x]
			}
		}
	}
	return sum
}

// KineticEnergy returns an estimate of kinetic energy across interior cells.
func (g *SubGrid) KineticEnergy() float64 {
	var ke float64
	if g.Precision == PrecisionF32 {
		for y := 1; y <= g.H; y++ {
			row := y * g.Stride
			for x := 1; x <= g.W; x++ {
				idx := row + x
				if g.Solid[idx] == 0 {
					u := float64(g.U32[idx])
					v := float64(g.V32[idx])
					ke += 0.5 * float64(g.HField32[idx]) * (u*u + v*v)
				}
			}
		}
		return ke
	}
	for y := 1; y <= g.H; y++ {
		row := y * g.Stride
		for x := 1; x <= g.W; x++ {
			idx := row + x
			if g.Solid[idx] == 0 {
				u := g.U[idx]
				v := g.V[idx]
				ke += 0.5 * g.HField[idx] * (u*u + v*v)
			}
		}
	}
	return ke
}

// ApplySplash adds a smooth Gaussian water height perturbation centered at local coordinates (cx, cy).
func (g *SubGrid) ApplySplash(cx, cy, radius, amplitude float64) {
	if radius <= 0 {
		return
	}
	inv2R2 := 1.0 / (2.0 * radius * radius)
	rCeil := int(math.Ceil(radius * 3.0))
	xMin := max(1, int(math.Floor(cx))-rCeil)
	xMax := min(g.W, int(math.Ceil(cx))+rCeil)
	yMin := max(1, int(math.Floor(cy))-rCeil)
	yMax := min(g.H, int(math.Ceil(cy))+rCeil)

	for y := yMin; y <= yMax; y++ {
		dy := float64(y) - cy
		row := y * g.Stride
		for x := xMin; x <= xMax; x++ {
			idx := row + x
			if g.Solid[idx] != 0 {
				continue
			}
			dx := float64(x) - cx
			d2 := dx*dx + dy*dy
			delta := amplitude * math.Exp(-d2*inv2R2)
			if g.Precision == PrecisionF32 {
				nv := g.HField32[idx] + float32(delta)
				if nv < 0.001 {
					nv = 0.001
				}
				g.HField32[idx] = nv
			} else {
				g.HField[idx] += delta
				if g.HField[idx] < 0.001 {
					g.HField[idx] = 0.001
				}
			}
		}
	}
}

// PaintObstacle sets or clears a circular solid obstacle centered at local coordinates (cx, cy).
func (g *SubGrid) PaintObstacle(cx, cy, radius float64, solidVal uint8) {
	if radius <= 0 {
		return
	}
	r2 := radius * radius
	rCeil := int(math.Ceil(radius))
	xMin := max(1, int(math.Floor(cx))-rCeil)
	xMax := min(g.W, int(math.Ceil(cx))+rCeil)
	yMin := max(1, int(math.Floor(cy))-rCeil)
	yMax := min(g.H, int(math.Ceil(cy))+rCeil)

	for y := yMin; y <= yMax; y++ {
		dy := float64(y) - cy
		row := y * g.Stride
		for x := xMin; x <= xMax; x++ {
			dx := float64(x) - cx
			if dx*dx+dy*dy <= r2 {
				idx := row + x
				g.Solid[idx] = solidVal
				if g.Precision == PrecisionF32 {
					if solidVal != 0 {
						g.HField32[idx] = 0
						g.U32[idx] = 0
						g.V32[idx] = 0
					} else if g.HField32[idx] < 1.0 {
						g.HField32[idx] = 1.0
					}
				} else {
					if solidVal != 0 {
						g.HField[idx] = 0
						g.U[idx] = 0
						g.V[idx] = 0
					} else if g.HField[idx] < 1.0 {
						g.HField[idx] = 1.0
					}
				}
			}
		}
	}
}

// PackBinary serializes interior (H, U, V, B + Solid) compactly in the grid's active precision.
func (g *SubGrid) PackBinary() []byte {
	n := g.W * g.H
	if g.Precision == PrecisionF32 {
		buf := make([]byte, n*4*4+n)
		offH := 0
		offU := n * 4
		offV := n * 8
		offB := n * 12
		offS := n * 16
		idxOut := 0
		for y := 1; y <= g.H; y++ {
			row := y * g.Stride
			for x := 1; x <= g.W; x++ {
				idx := row + x
				binary.LittleEndian.PutUint32(buf[offH+idxOut*4:], math.Float32bits(g.HField32[idx]))
				binary.LittleEndian.PutUint32(buf[offU+idxOut*4:], math.Float32bits(g.U32[idx]))
				binary.LittleEndian.PutUint32(buf[offV+idxOut*4:], math.Float32bits(g.V32[idx]))
				binary.LittleEndian.PutUint32(buf[offB+idxOut*4:], math.Float32bits(g.B32[idx]))
				buf[offS+idxOut] = g.Solid[idx]
				idxOut++
			}
		}
		return buf
	}

	buf := make([]byte, n*4*8+n)
	offH := 0
	offU := n * 8
	offV := n * 16
	offB := n * 24
	offS := n * 32
	idxOut := 0
	for y := 1; y <= g.H; y++ {
		row := y * g.Stride
		for x := 1; x <= g.W; x++ {
			idx := row + x
			binary.LittleEndian.PutUint64(buf[offH+idxOut*8:], math.Float64bits(g.HField[idx]))
			binary.LittleEndian.PutUint64(buf[offU+idxOut*8:], math.Float64bits(g.U[idx]))
			binary.LittleEndian.PutUint64(buf[offV+idxOut*8:], math.Float64bits(g.V[idx]))
			binary.LittleEndian.PutUint64(buf[offB+idxOut*8:], math.Float64bits(g.B[idx]))
			buf[offS+idxOut] = g.Solid[idx]
			idxOut++
		}
	}
	return buf
}

// UnpackSubGridBinary deserializes a SubGrid packed with PackBinary.
func UnpackSubGridBinary(w, h int, edges EdgeFlags, prec Precision, buf []byte) (*SubGrid, error) {
	prec = NormalizePrecision(prec)
	n := w * h
	sg := NewSubGridWithPrecision(w, h, edges, prec)

	if prec == PrecisionF32 {
		expected := n*4*4 + n
		if len(buf) != expected {
			return nil, fmt.Errorf("subgrid f32 binary mismatch: got %d, want %d", len(buf), expected)
		}
		offH := 0
		offU := n * 4
		offV := n * 8
		offB := n * 12
		offS := n * 16
		idxIn := 0
		for y := 1; y <= h; y++ {
			row := y * sg.Stride
			for x := 1; x <= w; x++ {
				idx := row + x
				sg.HField32[idx] = math.Float32frombits(binary.LittleEndian.Uint32(buf[offH+idxIn*4:]))
				sg.U32[idx] = math.Float32frombits(binary.LittleEndian.Uint32(buf[offU+idxIn*4:]))
				sg.V32[idx] = math.Float32frombits(binary.LittleEndian.Uint32(buf[offV+idxIn*4:]))
				sg.B32[idx] = math.Float32frombits(binary.LittleEndian.Uint32(buf[offB+idxIn*4:]))
				sg.Solid[idx] = buf[offS+idxIn]
				idxIn++
			}
		}
	} else {
		expected := n*4*8 + n
		if len(buf) != expected {
			return nil, fmt.Errorf("subgrid f64 binary mismatch: got %d, want %d", len(buf), expected)
		}
		offH := 0
		offU := n * 8
		offV := n * 16
		offB := n * 24
		offS := n * 32
		idxIn := 0
		for y := 1; y <= h; y++ {
			row := y * sg.Stride
			for x := 1; x <= w; x++ {
				idx := row + x
				sg.HField[idx] = math.Float64frombits(binary.LittleEndian.Uint64(buf[offH+idxIn*8:]))
				sg.U[idx] = math.Float64frombits(binary.LittleEndian.Uint64(buf[offU+idxIn*8:]))
				sg.V[idx] = math.Float64frombits(binary.LittleEndian.Uint64(buf[offV+idxIn*8:]))
				sg.B[idx] = math.Float64frombits(binary.LittleEndian.Uint64(buf[offB+idxIn*8:]))
				sg.Solid[idx] = buf[offS+idxIn]
				idxIn++
			}
		}
	}

	sg.ApplyGlobalBoundaryStatic()
	sg.ApplyGlobalBoundaryH()
	sg.ApplyGlobalBoundaryUV()
	return sg, nil
}
