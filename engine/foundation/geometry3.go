package foundation

// Vec3 is a three-dimensional coordinate for optional spatial extensions.
type Vec3 struct {
	X, Y, Z float64
}

func (v Vec3) Valid() bool {
	return finite(v.X) && finite(v.Y) && finite(v.Z)
}

// Bounds3 is a finite closed query box. Equal endpoints are valid.
type Bounds3 struct {
	Min, Max Vec3
}

func (b Bounds3) Valid() bool {
	return b.Min.Valid() && b.Max.Valid() &&
		b.Min.X <= b.Max.X && b.Min.Y <= b.Max.Y && b.Min.Z <= b.Max.Z
}

func (b Bounds3) Contains(p Vec3) bool {
	return b.Valid() &&
		p.X >= b.Min.X && p.X <= b.Max.X &&
		p.Y >= b.Min.Y && p.Y <= b.Max.Y &&
		p.Z >= b.Min.Z && p.Z <= b.Max.Z
}
