module github.com/vcaesar/ice

go 1.26.0

require (
	github.com/RoaringBitmap/roaring/v2 v2.32.1
	github.com/blevesearch/vellum v1.2.1
	github.com/klauspost/compress v1.20.5
	github.com/minio/minlz v1.3.1
	github.com/pierrec/lz4/v4 v4.1.35
	github.com/spf13/cobra v1.10.2
	github.com/vcaesar/bluge_segment_api v1.2.3
	github.com/zedsearch/mmap-go v1.3.0
)

require (
	github.com/bits-and-blooms/bitset v1.30.0 // indirect
	github.com/inconshreveable/mousetrap v1.1.0 // indirect
	github.com/klauspost/cpuid/v2 v2.4.2 // indirect
	github.com/mschoch/smat v0.2.0 // indirect
	github.com/spf13/pflag v1.1.0 // indirect
	github.com/zeebo/xxh3 v1.1.1-0.20261118193009-e05079abbd7d // indirect
	golang.org/x/sys v0.50.0 // indirect
)

replace github.com/blevesearch/vellum => github.com/zedsearch/vellum v1.2.3
