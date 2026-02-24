package store

import "strconv"

func ftoaStrconv(f float64) string {
	return strconv.FormatFloat(f, 'f', -1, 64)
}
