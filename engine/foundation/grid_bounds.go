package foundation

import "math"

// GridBounds returns the closed box of finite positions assigned to coord by
// LocateGrid. An unsupported coordinate or a bucket with no representable
// position returns ErrCoordinate.
func GridBounds(coord GridCoord, size float64) (Bounds, error) {
	if !coord.Valid() || !ValidGridSize(size) {
		return Bounds{}, ErrCoordinate
	}
	x0, x1 := gridAxisBounds(coord.X, size)
	y0, y1 := gridAxisBounds(coord.Y, size)
	box := Bounds{Min: Vec2{X: x0, Y: y0}, Max: Vec2{X: x1, Y: y1}}
	if !box.Valid() {
		return Bounds{}, ErrCoordinate
	}
	return box, nil
}

func gridAxisBounds(index int64, size float64) (float64, float64) {
	lo := gridBoundary(index, size)
	hi := gridBoundary(index+1, size)
	return lo, math.Nextafter(hi, math.Inf(-1))
}

// gridBoundary returns the first finite float at or above the exact edge, or
// positive infinity if the edge is above MaxFloat64.
func gridBoundary(index int64, size float64) float64 {
	edge := float64(index) * size
	if math.IsInf(edge, -1) {
		return -math.MaxFloat64
	}
	if !math.IsInf(edge, 1) && math.FMA(-float64(index), size, edge) < 0 {
		return math.Nextafter(edge, math.Inf(1))
	}
	return edge
}
