package physics

import "math"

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

// SubGrid stores a 2D subdomain of an Arakawa C-grid Shallow Water solver
// with a 1-cell halo (ghost border) on all 4 sides.
//
// Interior cells occupy indices x in [1..W], y in [1..H].
// Ghost cells occupy x=0 (West), x=W+1 (East), y=0 (North), y=H+1 (South).
//
// Staggered variable placement:
//   - H[idx(x,y)]: water depth at cell center (x, y)
//   - B[idx(x,y)]: bed elevation / bathymetry at cell center (x, y)
//   - Solid[idx(x,y)]: 1 if cell is a solid obstacle, 0 if fluid
//   - U[idx(x,y)]: x-velocity at the EAST face between (x, y) and (x+1, y)
//   - V[idx(x,y)]: y-velocity at the SOUTH face between (x, y) and (x, y+1)
type SubGrid struct {
	W, H   int // Interior dimensions
	Stride int // W + 2
	Edges  EdgeFlags

	HField []float64
	HNext  []float64
	U      []float64
	UNext  []float64
	V      []float64
	VNext  []float64
	B      []float64
	Solid  []uint8
}

// NewSubGrid allocates a subdomain grid with 1-cell ghost borders on all 4 sides.
func NewSubGrid(w, h int, edges EdgeFlags) *SubGrid {
	stride := w + 2
	total := stride * (h + 2)
	return &SubGrid{
		W:      w,
		H:      h,
		Stride: stride,
		Edges:  edges,
		HField: make([]float64, total),
		HNext:  make([]float64, total),
		U:      make([]float64, total),
		UNext:  make([]float64, total),
		V:      make([]float64, total),
		VNext:  make([]float64, total),
		B:      make([]float64, total),
		Solid:  make([]uint8, total),
	}
}

// Idx converts 1-based interior coordinates (x in [0..W+1], y in [0..H+1]) to a flat slice index.
func (g *SubGrid) Idx(x, y int) int {
	return y*g.Stride + x
}

// ApplyGlobalBoundaryStatic populates ghost cells for B and Solid along global boundaries.
func (g *SubGrid) ApplyGlobalBoundaryStatic() {
	w, h, s := g.W, g.H, g.Stride
	if g.Edges.West {
		for y := 1; y <= h; y++ {
			g.B[y*s] = g.B[y*s+1]
			g.Solid[y*s] = 1
		}
	}
	if g.Edges.East {
		for y := 1; y <= h; y++ {
			g.B[y*s+w+1] = g.B[y*s+w]
			g.Solid[y*s+w+1] = 1
		}
	}
	if g.Edges.North {
		for x := 1; x <= w; x++ {
			g.B[x] = g.B[s+x]
			g.Solid[x] = 1
		}
	}
	if g.Edges.South {
		base := (h + 1) * s
		prev := h * s
		for x := 1; x <= w; x++ {
			g.B[base+x] = g.B[prev+x]
			g.Solid[base+x] = 1
		}
	}
}

// ApplyGlobalBoundaryH applies reflective boundary conditions for water depth H on global walls.
func (g *SubGrid) ApplyGlobalBoundaryH() {
	w, h, s := g.W, g.H, g.Stride
	if g.Edges.West {
		for y := 1; y <= h; y++ {
			g.HField[y*s] = g.HField[y*s+1]
		}
	}
	if g.Edges.East {
		for y := 1; y <= h; y++ {
			g.HField[y*s+w+1] = g.HField[y*s+w]
		}
	}
	if g.Edges.North {
		for x := 1; x <= w; x++ {
			g.HField[x] = g.HField[s+x]
		}
	}
	if g.Edges.South {
		base := (h + 1) * s
		prev := h * s
		for x := 1; x <= w; x++ {
			g.HField[base+x] = g.HField[prev+x]
		}
	}
}

// ApplyGlobalBoundaryUV applies no-penetration (reflective) boundary conditions for U and V on global walls.
func (g *SubGrid) ApplyGlobalBoundaryUV() {
	w, h, s := g.W, g.H, g.Stride
	if g.Edges.West {
		for y := 1; y <= h; y++ {
			g.U[y*s] = 0
			g.V[y*s] = g.V[y*s+1]
		}
	}
	if g.Edges.East {
		for y := 1; y <= h; y++ {
			g.U[y*s+w] = 0
			g.U[y*s+w+1] = 0
			g.V[y*s+w+1] = g.V[y*s+w]
		}
	}
	if g.Edges.North {
		for x := 1; x <= w; x++ {
			g.V[x] = 0
			g.U[x] = g.U[s+x]
		}
	}
	if g.Edges.South {
		base := (h + 1) * s
		prev := h * s
		for x := 1; x <= w; x++ {
			g.V[prev+x] = 0
			g.V[base+x] = 0
			g.U[base+x] = g.U[prev+x]
		}
	}
}

// StepHeight advances water depth H using exact conservative finite-volume fluxes.
// Prerequisite: 1-cell halos of H, U, and V are up to date.
func (g *SubGrid) StepHeight(p Params) {
	w, h, s := g.W, g.H, g.Stride
	dtOverDx := p.Dt / p.Dx
	minDepth := p.MinDepth
	hField := g.HField
	hNext := g.HNext
	u := g.U
	v := g.V
	solid := g.Solid

	for y := 1; y <= h; y++ {
		row := y * s
		rowUp := (y - 1) * s
		rowDn := (y + 1) * s
		for x := 1; x <= w; x++ {
			idx := row + x
			if solid[idx] != 0 {
				hNext[idx] = 0
				continue
			}

			hc := hField[idx]

			// East face flux: face (x+1/2, y)
			uE := u[idx]
			var hE float64
			if uE >= 0 {
				hE = 0.75*hc + 0.25*hField[idx+1]
			} else {
				hE = 0.75*hField[idx+1] + 0.25*hc
			}
			fE := uE * hE

			// West face flux: face (x-1/2, y)
			uW := u[idx-1]
			var hW float64
			if uW >= 0 {
				hW = 0.75*hField[idx-1] + 0.25*hc
			} else {
				hW = 0.75*hc + 0.25*hField[idx-1]
			}
			fW := uW * hW

			// South face flux: face (x, y+1/2)
			vS := v[idx]
			var hS float64
			if vS >= 0 {
				hS = 0.75*hc + 0.25*hField[rowDn+x]
			} else {
				hS = 0.75*hField[rowDn+x] + 0.25*hc
			}
			fS := vS * hS

			// North face flux: face (x, y-1/2)
			vN := v[rowUp+x]
			var hN float64
			if vN >= 0 {
				hN = 0.75*hField[rowUp+x] + 0.25*hc
			} else {
				hN = 0.75*hc + 0.25*hField[rowUp+x]
			}
			fN := vN * hN

			nh := hc - dtOverDx*((fE-fW)+(fS-fN))
			if nh < minDepth {
				nh = minDepth
			}
			hNext[idx] = nh
		}
	}

	g.HField, g.HNext = g.HNext, g.HField
}

// StepVelocity advances staggered face velocities U and V from surface elevation gradients,
// upwind self-advection, Laplacian viscosity, and linear bottom drag.
// Prerequisite: 1-cell halos of updated H, plus U, V, B, and Solid are up to date.
func (g *SubGrid) StepVelocity(p Params) {
	w, h, s := g.W, g.H, g.Stride
	dt := p.Dt
	invDx := 1.0 / p.Dx
	invDx2 := invDx * invDx
	grav := p.Gravity
	nu := p.Viscosity
	drag := p.Drag
	vMax := 0.42 * p.Dx / dt

	hField := g.HField
	bField := g.B
	u := g.U
	uNext := g.UNext
	v := g.V
	vNext := g.VNext
	solid := g.Solid
	eastGlobal := g.Edges.East
	southGlobal := g.Edges.South

	for y := 1; y <= h; y++ {
		row := y * s
		rowUp := (y - 1) * s
		rowDn := (y + 1) * s
		isLastRow := southGlobal && (y == h)

		for x := 1; x <= w; x++ {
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

				var duDx float64
				if uc >= 0 {
					duDx = (uc - u[idx-1]) * invDx
				} else {
					duDx = (u[idx+1] - uc) * invDx
				}

				lapU := (u[idx-1] + u[idx+1] + u[rowUp+x] + u[rowDn+x] - 4.0*uc) * invDx2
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

				var dvDy float64
				if vc >= 0 {
					dvDy = (vc - v[rowUp+x]) * invDx
				} else {
					dvDy = (v[rowDn+x] - vc) * invDx
				}

				lapV := (v[idx-1] + v[idx+1] + v[rowUp+x] + v[rowDn+x] - 4.0*vc) * invDx2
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

	g.U, g.UNext = g.UNext, g.U
	g.V, g.VNext = g.VNext, g.V
}

// TotalMass returns the sum of water depth across all interior fluid cells.
func (g *SubGrid) TotalMass() float64 {
	var sum float64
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
			g.HField[idx] += amplitude * math.Exp(-d2*inv2R2)
			if g.HField[idx] < 0.001 {
				g.HField[idx] = 0.001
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
